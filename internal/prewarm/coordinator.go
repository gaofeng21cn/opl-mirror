package prewarm

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/guardrails"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
	"opl-mirror/internal/telemetry"
)

const (
	DefaultInterval = 15 * time.Minute
	DefaultLead     = 24 * time.Hour
	DefaultDebounce = 8 * time.Second
	DefaultWorkers  = 4
)

type Options struct {
	Enabled        bool
	Interval       time.Duration
	Lead           time.Duration
	Debounce       time.Duration
	Token          string
	Workers        int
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
	c.mu.Unlock()

	if c.bgCancel != nil {
		c.bgCancel()
	}
	c.wg.Wait()
}

func (c *Coordinator) WaitIdle(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		c.mu.Lock()
		for c.active || c.queued || c.rerunPending {
			c.idleCond.Wait()
		}
		c.mu.Unlock()
		close(done)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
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
		c.mu.Unlock()

		_ = c.triggerSyncOrQueue(src, true)
	})
	return true, false, c.runsTotal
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

	curSource := source
	curForce := forceMutable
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

func (c *Coordinator) RunOnce(ctx context.Context, source string, forceMutable bool) error {
	c.mu.Lock()
	for c.active {
		c.idleCond.Wait()
	}
	c.active = true
	c.mu.Unlock()

	err := c.executeCycle(ctx, source, forceMutable)

	c.mu.Lock()
	c.active = false
	c.idleCond.Broadcast()
	c.mu.Unlock()
	return err
}

type prewarmCaptureWriter struct {
	header  http.Header
	status  int
	written int64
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
	pw.written += int64(len(p))
	return len(p), nil
}

type targetOutcome struct {
	action       string
	status       int
	bytesFetched int64
	errMsg       string
}

func (c *Coordinator) warmSinglePath(ctx context.Context, cc *config.CompiledConfig, target providers.PrewarmTarget, forceMutable bool) targetOutcome {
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
		return targetOutcome{
			action: action,
			status: pw.status,
			errMsg: fmt.Sprintf("%s returned HTTP %d", target.CleanPath, pw.status),
		}
	}
	return targetOutcome{
		action:       action,
		status:       pw.status,
		bytesFetched: pw.written,
	}
}

func (c *Coordinator) executeCycle(parentCtx context.Context, source string, forceMutable bool) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parentCtx, 15*time.Minute)
	defer cancel()
	if c.opts.UpstreamClient != nil {
		ctx = c.store.WithUpstreamClient(ctx, c.opts.UpstreamClient)
	}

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

func (c *Coordinator) isAuthorizedWebhook(r *http.Request) bool {
	tok := strings.TrimSpace(c.opts.Token)
	if tok != "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		const prefix = "Bearer "
		if !strings.HasPrefix(auth, prefix) {
			return false
		}
		got := strings.TrimSpace(strings.TrimPrefix(auth, prefix))
		return len(got) == len(tok) && subtle.ConstantTimeCompare([]byte(got), []byte(tok)) == 1
	}
	clientIP := guardrails.ClientIPFromRequest(r)
	return config.IsLoopbackHostname(clientIP)
}

func (c *Coordinator) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		providers.WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	if !c.isAuthorizedWebhook(r) {
		providers.WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "valid Bearer token or loopback origin required")
		return
	}
	var payload struct {
		Source string `json:"source"`
		Repo   string `json:"repo"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&payload)
	source := strings.TrimSpace(payload.Source)
	if source == "" && strings.TrimSpace(payload.Repo) != "" {
		source = "webhook:" + strings.TrimSpace(payload.Repo)
	}
	if source == "" {
		source = "webhook"
	}
	queued, active, runsTotal := c.EnqueueAsync(source)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":     "accepted",
		"queued":     queued,
		"active":     active,
		"source":     source,
		"runs_total": runsTotal,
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
