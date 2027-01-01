package prewarm

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
	"opl-mirror/internal/telemetry"
)

const (
	DefaultInterval       = 15 * time.Minute
	DefaultLead           = 24 * time.Hour
	DefaultDebounce       = 8 * time.Second
	DefaultWorkers        = 4
	DefaultMaxRetries     = 2
	DefaultRetryBaseDelay = 500 * time.Millisecond
	maxPrewarmErrBufBytes = 512
)

type Options struct {
	Enabled        bool
	Interval       time.Duration
	Lead           time.Duration
	Debounce       time.Duration
	Token          string
	Workers        int
	MaxRetries     int
	RetryBaseDelay time.Duration
	UpstreamClient *http.Client
}

type cycleStats struct {
	checkedTargets int
	warmedFiles    int
	renewedFiles   int
	freshFiles     int
	skippedFiles   int
	failedTargets  int
	bytesFetched   int64
	firstErr       string
}

type Coordinator struct {
	store  *cache.Store
	router *router.Router
	opts   Options

	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup

	asyncTriggers atomic.Int64

	mu                sync.Mutex
	active            bool
	queued            bool
	rerunPending      bool
	rerunSource       string
	queuedSource      string
	debounceTimer     *time.Timer
	idleCond          *sync.Cond
	runsTotal         int64
	lastTriggerSource string
	lastRunAt         string
	lastDurationMs    int64
	lastStats         cycleStats
}

func NewCoordinator(store *cache.Store, rt *router.Router, opts Options) *Coordinator {
	if opts.Interval <= 0 {
		opts.Interval = DefaultInterval
	}
	if opts.Lead <= 0 {
		opts.Lead = DefaultLead
	}
	if opts.Debounce <= 0 {
		opts.Debounce = DefaultDebounce
	}
	if opts.Workers <= 0 {
		opts.Workers = DefaultWorkers
	}
	if opts.MaxRetries < 0 {
		opts.MaxRetries = 0
	} else if opts.MaxRetries == 0 {
		opts.MaxRetries = DefaultMaxRetries
	}
	if opts.RetryBaseDelay <= 0 {
		opts.RetryBaseDelay = DefaultRetryBaseDelay
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	c := &Coordinator{
		store:    store,
		router:   rt,
		opts:     opts,
		bgCtx:    bgCtx,
		bgCancel: bgCancel,
	}
	c.idleCond = sync.NewCond(&c.mu)
	return c
}

func (c *Coordinator) Start() {
	if !c.opts.Enabled {
		return
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		startupTimer := time.NewTimer(250 * time.Millisecond)
		defer startupTimer.Stop()
		select {
		case <-c.bgCtx.Done():
			return
		case <-startupTimer.C:
			_ = c.triggerSyncOrQueue("startup", false)
		}

		ticker := time.NewTicker(c.opts.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-c.bgCtx.Done():
				return
			case <-ticker.C:
				_ = c.triggerSyncOrQueue("periodic", false)
			}
		}
	}()
}

func (c *Coordinator) Stop() {
	c.mu.Lock()
	if c.debounceTimer != nil {
		c.debounceTimer.Stop()
		c.debounceTimer = nil
	}
	c.queued = false
	c.rerunPending = false
	c.idleCond.Broadcast()
	c.mu.Unlock()

	if c.bgCancel != nil {
		c.bgCancel()
	}
	c.mu.Lock()
	c.idleCond.Broadcast()
	c.mu.Unlock()
	c.wg.Wait()
}

func (c *Coordinator) WaitIdle(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.idleCond.Broadcast()
		c.mu.Unlock()
	})
	defer stop()

	c.mu.Lock()
	defer c.mu.Unlock()
	for (c.active || c.queued || c.rerunPending) && ctx.Err() == nil {
		c.idleCond.Wait()
	}
	return ctx.Err()
}

func (c *Coordinator) effectiveWorkers(cc *config.CompiledConfig) int {
	if cc != nil && cc.PrewarmWorkers > 0 {
		return cc.PrewarmWorkers
	}
	if c.opts.Workers > 0 {
		return c.opts.Workers
	}
	return DefaultWorkers
}

func (c *Coordinator) EnqueueAsync(source string) (queued bool, active bool, runsTotal int64) {
	if strings.TrimSpace(source) == "" {
		source = "webhook"
	}
	c.asyncTriggers.Add(1)

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.bgCtx.Err() != nil {
		return false, c.active, c.runsTotal
	}

	if c.active {
		c.rerunPending = true
		c.rerunSource = source
		return true, true, c.runsTotal
	}

	c.queued = true
	c.queuedSource = source
	if c.debounceTimer != nil {
		c.debounceTimer.Stop()
	}
	c.debounceTimer = time.AfterFunc(c.opts.Debounce, func() {
		c.mu.Lock()
		if !c.queued || c.bgCtx.Err() != nil {
			c.queued = false
			c.idleCond.Broadcast()
			c.mu.Unlock()
			return
		}
		src := c.queuedSource
		c.queued = false
		c.debounceTimer = nil
		if c.active {
			c.rerunPending = true
			c.rerunSource = src
			c.mu.Unlock()
			return
		}
		c.active = true
		c.mu.Unlock()

		_ = c.drainActiveCycles(src, true)
	})
	return true, false, c.runsTotal
}

func (c *Coordinator) drainActiveCycles(initialSource string, initialForce bool) error {
	curSource := initialSource
	curForce := initialForce
	var lastErr error

	for {
		lastErr = c.executeCycle(c.bgCtx, curSource, curForce)

		c.mu.Lock()
		if c.rerunPending && c.bgCtx.Err() == nil {
			curSource = c.rerunSource
			if curSource == "" {
				curSource = "webhook-rerun"
			}
			curForce = true
			c.rerunPending = false
			c.rerunSource = ""
			c.mu.Unlock()
			continue
		}
		c.active = false
		c.idleCond.Broadcast()
		c.mu.Unlock()
		return lastErr
	}
}

func (c *Coordinator) triggerSyncOrQueue(source string, forceMutable bool) error {
	c.mu.Lock()
	if c.bgCtx.Err() != nil {
		c.mu.Unlock()
		return c.bgCtx.Err()
	}
	if c.active {
		if forceMutable {
			c.rerunPending = true
			c.rerunSource = source
		}
		c.mu.Unlock()
		return nil
	}
	c.active = true
	c.mu.Unlock()

	return c.drainActiveCycles(source, forceMutable)
}

func (c *Coordinator) RunOnce(ctx context.Context, source string, forceMutable bool) error {
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.idleCond.Broadcast()
		c.mu.Unlock()
	})
	defer stop()

	c.mu.Lock()
	for c.active && ctx.Err() == nil {
		c.idleCond.Wait()
	}
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.active = true
	c.mu.Unlock()

	err := c.executeCycle(ctx, source, forceMutable)

	c.mu.Lock()
	if c.rerunPending && c.bgCtx.Err() == nil {
		nextSource := c.rerunSource
		if nextSource == "" {
			nextSource = "webhook-rerun"
		}
		c.rerunPending = false
		c.rerunSource = ""
		c.wg.Add(1)
		c.mu.Unlock()
		go func() {
			defer c.wg.Done()
			_ = c.drainActiveCycles(nextSource, true)
		}()
		return err
	}
	c.active = false
	c.idleCond.Broadcast()
	c.mu.Unlock()
	return err
}

type prewarmCaptureWriter struct {
	header  http.Header
	status  int
	written int64
	errBuf  []byte
}

func newPrewarmCaptureWriter() *prewarmCaptureWriter {
	return &prewarmCaptureWriter{header: make(http.Header)}
}

func (pw *prewarmCaptureWriter) Header() http.Header { return pw.header }

func (pw *prewarmCaptureWriter) WriteHeader(code int) {
	if pw.status == 0 {
		pw.status = code
	}
}

func (pw *prewarmCaptureWriter) Write(p []byte) (int, error) {
	if pw.status == 0 {
		pw.status = http.StatusOK
	}
	if pw.status >= 400 && len(pw.errBuf) < maxPrewarmErrBufBytes {
		rem := maxPrewarmErrBufBytes - len(pw.errBuf)
		if len(p) < rem {
			rem = len(p)
		}
		pw.errBuf = append(pw.errBuf, p[:rem]...)
	}
	pw.written += int64(len(p))
	return len(p), nil
}

func extractPrewarmErrorDetail(raw []byte) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return ""
	}
	var detail string
	var obj struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &obj) == nil && (obj.Error != "" || obj.Message != "") {
		switch {
		case obj.Error != "" && obj.Message != "":
			detail = obj.Error + ": " + obj.Message
		case obj.Message != "":
			detail = obj.Message
		default:
			detail = obj.Error
		}
	} else {
		detail = trimmed
	}
	detail = strings.Join(strings.Fields(detail), " ")
	runes := []rune(detail)
	if len(runes) > 160 {
		detail = string(runes[:160])
	}
	return detail
}

func isRetryablePrewarmStatus(status int) bool {
	return status == http.StatusBadGateway ||
		status == http.StatusServiceUnavailable ||
		status == http.StatusGatewayTimeout
}

type targetOutcome struct {
	action       string
	status       int
	bytesFetched int64
	errMsg       string
}

func (c *Coordinator) warmSinglePathOnce(ctx context.Context, cc *config.CompiledConfig, target providers.PrewarmTarget, forceMutable bool) targetOutcome {
	reqCtx := cache.WithPrewarmOptions(ctx, cache.PrewarmReqOpts{
		Lead:         c.opts.Lead,
		ForceRefresh: forceMutable || target.ForceMutable,
	})
	if c.opts.UpstreamClient != nil {
		reqCtx = c.store.WithUpstreamClient(reqCtx, c.opts.UpstreamClient)
	}
	u := &url.URL{Scheme: "http", Host: "localhost", Path: target.CleanPath}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return targetOutcome{status: http.StatusInternalServerError, errMsg: err.Error()}
	}
	pw := newPrewarmCaptureWriter()
	matched := c.router.ServeRoute(cc, pw, req)
	if !matched {
		if target.Optional {
			return targetOutcome{action: "SKIPPED", status: http.StatusNotFound}
		}
		return targetOutcome{status: http.StatusNotFound, errMsg: fmt.Sprintf("unmatched prewarm path %s", target.CleanPath)}
	}
	if pw.status == 0 {
		pw.status = http.StatusOK
	}
	action := pw.Header().Get("X-Prewarm-Action")
	if pw.status >= 400 {
		if target.Optional && pw.status == http.StatusNotFound {
			return targetOutcome{action: "SKIPPED", status: pw.status}
		}
		errMsg := fmt.Sprintf("%s returned HTTP %d", target.CleanPath, pw.status)
		if detail := extractPrewarmErrorDetail(pw.errBuf); detail != "" {
			errMsg = fmt.Sprintf("%s (%s)", errMsg, detail)
		}
		return targetOutcome{
			action: action,
			status: pw.status,
			errMsg: errMsg,
		}
	}
	return targetOutcome{
		action:       action,
		status:       pw.status,
		bytesFetched: pw.written,
	}
}

func (c *Coordinator) warmSinglePath(ctx context.Context, cc *config.CompiledConfig, target providers.PrewarmTarget, forceMutable bool) targetOutcome {
	maxRetries := c.opts.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	baseDelay := c.opts.RetryBaseDelay
	if baseDelay <= 0 {
		baseDelay = DefaultRetryBaseDelay
	}
	var out targetOutcome
	for attempt := 0; attempt <= maxRetries; attempt++ {
		out = c.warmSinglePathOnce(ctx, cc, target, forceMutable)
		if out.errMsg == "" || !isRetryablePrewarmStatus(out.status) || attempt == maxRetries || ctx.Err() != nil {
			return out
		}
		delay := baseDelay * time.Duration(1<<attempt)
		if half := delay / 2; half > 0 {
			delay += time.Duration(rand.Int64N(int64(half)))
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return out
		case <-timer.C:
		}
	}
	return out
}

func (c *Coordinator) executeCycle(parentCtx context.Context, source string, forceMutable bool) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parentCtx, 25*time.Minute)
	defer cancel()
	if c.opts.UpstreamClient != nil {
		ctx = c.store.WithUpstreamClient(ctx, c.opts.UpstreamClient)
	}

	c.store.RecountFromIndexOrDisk()

	cc := c.store.CurrentConfig()
	workers := c.effectiveWorkers(cc)

	var st cycleStats
	targets, discOutcomes, discErr := c.discoverAllTargets(ctx, cc, forceMutable)
	for _, out := range discOutcomes {
		c.accumulateOutcome(&st, out)
	}
	if discErr != nil && st.firstErr == "" {
		st.firstErr = discErr.Error()
	}

	if len(targets) > 0 {
		if workers < 1 {
			workers = 1
		}
		if workers > len(targets) {
			workers = len(targets)
		}
		jobs := make(chan providers.PrewarmTarget, len(targets))
		results := make(chan targetOutcome, len(targets))

		var wwg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wwg.Add(1)
			go func() {
				defer wwg.Done()
				for t := range jobs {
					if ctx.Err() != nil {
						return
					}
					results <- c.warmSinglePath(ctx, cc, t, forceMutable)
				}
			}()
		}
		for _, t := range targets {
			jobs <- t
		}
		close(jobs)
		wwg.Wait()
		close(results)

		for out := range results {
			c.accumulateOutcome(&st, out)
		}
	}

	c.store.RecountFromIndexOrDisk()

	durMs := time.Since(start).Milliseconds()
	c.mu.Lock()
	c.runsTotal++
	c.lastTriggerSource = source
	c.lastRunAt = time.Now().UTC().Format(time.RFC3339)
	c.lastDurationMs = durMs
	c.lastStats = st
	c.mu.Unlock()

	if st.failedTargets > 0 {
		log.Printf("WARN prewarm cycle (%s) finished in %dms: checked=%d warmed=%d renewed=%d fresh=%d failed=%d err=%s",
			source, durMs, st.checkedTargets, st.warmedFiles, st.renewedFiles, st.freshFiles, st.failedTargets, st.firstErr)
		return errors.New(st.firstErr)
	}
	return discErr
}

func (c *Coordinator) accumulateOutcome(st *cycleStats, out targetOutcome) {
	st.checkedTargets++
	st.bytesFetched += out.bytesFetched
	if out.errMsg != "" {
		st.failedTargets++
		if st.firstErr == "" {
			st.firstErr = out.errMsg
		}
		return
	}
	switch {
	case out.action == "FETCHED":
		st.warmedFiles++
	case out.action == "RENEWED":
		st.renewedFiles++
	case out.action == "FRESH":
		st.freshFiles++
	case strings.HasPrefix(out.action, "SKIPPED"):
		st.skippedFiles++
	default:
		st.freshFiles++
	}
}

func isDirectLoopbackRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, hdr := range []string{"X-Forwarded-For", "X-Real-IP", "CF-Connecting-IP", "Forwarded"} {
		if strings.TrimSpace(r.Header.Get(hdr)) != "" {
			return false
		}
	}
	host := strings.TrimSpace(r.RemoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

func (c *Coordinator) isAuthorizedWebhook(r *http.Request) bool {
	tok := strings.TrimSpace(c.opts.Token)
	if tok != "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			got := strings.TrimSpace(auth[7:])
			gotSum := sha256.Sum256([]byte(got))
			expSum := sha256.Sum256([]byte(tok))
			if subtle.ConstantTimeCompare(gotSum[:], expSum[:]) == 1 {
				return true
			}
		}
		return isDirectLoopbackRequest(r)
	}
	return isDirectLoopbackRequest(r)
}

func (c *Coordinator) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		providers.WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	if !c.isAuthorizedWebhook(r) {
		providers.WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "valid Bearer token or direct loopback origin required")
		return
	}
	var payload struct {
		Source string `json:"source"`
		Repo   string `json:"repo"`
		Tag    string `json:"tag"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&payload)
	}
	q := r.URL.Query()
	src := strings.TrimSpace(q.Get("source"))
	if src == "" {
		src = strings.TrimSpace(payload.Source)
	}
	if src == "" && strings.TrimSpace(payload.Repo) != "" {
		src = "webhook:" + strings.TrimSpace(payload.Repo)
	}
	tag := strings.TrimSpace(q.Get("tag"))
	if tag == "" {
		tag = strings.TrimSpace(payload.Tag)
	}
	if tag != "" && src != "" && !strings.Contains(src, "@") {
		src = src + "@" + tag
	} else if src == "" && tag != "" {
		src = "webhook@" + tag
	}
	if src == "" {
		if isDirectLoopbackRequest(r) {
			src = "loopback"
		} else {
			src = "webhook"
		}
	}

	if q.Get("sync") == "1" && isDirectLoopbackRequest(r) {
		_ = c.RunOnce(r.Context(), src, true)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(c.SummarySnapshot())
		return
	}

	queued, active, runsTotal := c.EnqueueAsync(src)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":         "accepted",
		"async":          true,
		"queued":         queued,
		"active":         active,
		"debounce_ms":    c.opts.Debounce.Milliseconds(),
		"source":         src,
		"trigger_source": src,
		"runs_total":     runsTotal,
	})
}

func (c *Coordinator) SummarySnapshot() telemetry.PrewarmSummary {
	gh := c.store.GitHubAuthTelemetrySnapshot()
	cc := c.store.CurrentConfig()

	c.mu.Lock()
	defer c.mu.Unlock()
	return telemetry.PrewarmSummary{
		Enabled:                  c.opts.Enabled,
		Workers:                  c.effectiveWorkers(cc),
		GitHubTokenConfigured:    gh.Configured,
		GitHubAuthStatus:         gh.Status,
		GitHubAuthFallbacksTotal: gh.FallbacksTotal,
		GitHubLastAuthError:      gh.LastAuthError,
		GitHubRateLimit:          gh.RateLimit,
		GitHubRateRemaining:      gh.RateRemaining,
		GitHubRateResetAt:        gh.RateResetAt,
		GitHubTokenExpiresAt:     gh.TokenExpiresAt,
		Active:                   c.active,
		Queued:                   c.queued || c.rerunPending,
		IntervalSec:              int64(c.opts.Interval.Seconds()),
		LeadSec:                  int64(c.opts.Lead.Seconds()),
		DebounceMs:               c.opts.Debounce.Milliseconds(),
		RunsTotal:                c.runsTotal,
		AsyncTriggers:            c.asyncTriggers.Load(),
		LastTriggerSource:        c.lastTriggerSource,
		LastRunAt:                c.lastRunAt,
		LastDurationMs:           c.lastDurationMs,
		CheckedTargets:           c.lastStats.checkedTargets,
		WarmedFiles:              c.lastStats.warmedFiles,
		RenewedFiles:             c.lastStats.renewedFiles,
		FreshFiles:               c.lastStats.freshFiles,
		SkippedFiles:             c.lastStats.skippedFiles,
		FailedTargets:            c.lastStats.failedTargets,
		BytesFetched:             c.lastStats.bytesFetched,
		LastError:                c.lastStats.firstErr,
	}
}
