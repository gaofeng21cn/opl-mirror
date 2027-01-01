package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"opl-mirror/internal/config"
	"opl-mirror/internal/guardrails"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/telemetry"
)

const (
	DefaultHotMaxBytes        int64 = 2 * 1024 * 1024 * 1024
	DefaultHeavyMaxBytes      int64 = 6 * 1024 * 1024 * 1024
	DefaultMinFreeBytes       int64 = 6 * 1024 * 1024 * 1024
	MaxStreamCacheFileBytes   int64 = 800 * 1024 * 1024
	MaxInFlightTmpBytes       int64 = 1280 * 1024 * 1024
	UnknownStreamReserveBytes int64 = 64 * 1024 * 1024
	MaxSmallBufferedBytes     int64 = 32 * 1024 * 1024
	HeavySizeThresholdBytes   int64 = 32 * 1024 * 1024
	LowDiskEvictHysteresis    int64 = 512 * 1024 * 1024
	HeavyBinaryTTL                  = 7 * 24 * time.Hour
	StaleGracePeriod                = 24 * time.Hour
	RedirectCacheTTL                = 60 * time.Second
	MaxRedirectCacheEntries         = 2048
	tokenCacheTTL                   = 4 * time.Minute
	lruTouchInterval                = 10 * time.Minute
	prewarmHeavyBudgetPercent       = 84
	defaultPrewarmLead              = 24 * time.Hour
	metadataClientTimeout           = 35 * time.Second
	defaultStreamIdleTimeout        = 45 * time.Second
	maxBackgroundStreamWarms        = 4
)

var contentRangeTotalRe = regexp.MustCompile(`^bytes\s+[0-9]+-[0-9]+/([0-9]+)$`)

type Options struct {
	TotalMaxBytes       int64
	HotMaxBytes         int64
	HeavyMaxBytes       int64
	MinFreeBytes        int64
	FreeBytesFn         func(string) (int64, error)
	EnableSWR           bool
	EnableRangeWarm     bool
	KeepVersions        int
	GitHubToken         string
	AccelRedirectPrefix string
}

func StatfsFreeBytes(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

type prewarmContextKey struct{}

type PrewarmReqOpts struct {
	Lead         time.Duration
	ForceRefresh bool
}

func WithPrewarmOptions(ctx context.Context, opts PrewarmReqOpts) context.Context {
	return context.WithValue(ctx, prewarmContextKey{}, opts)
}

func PrewarmOptionsFromContext(ctx context.Context) (PrewarmReqOpts, bool) {
	opts, ok := ctx.Value(prewarmContextKey{}).(PrewarmReqOpts)
	return opts, ok
}

type prewarmFreshAction int

const (
	prewarmActionKeepFresh prewarmFreshAction = iota
	prewarmActionRenewed
	prewarmActionRefetch
)

type flightResult struct {
	done chan struct{}
	err  error
}

type CachedRedirect struct {
	Target    string
	ExpiresAt time.Time
}

type cachedToken struct {
	token     string
	expiresAt time.Time
}

type upstreamClientContextKey struct{}

var errStreamReadStalled = errors.New("upstream stream read stalled")

type Store struct {
	cacheDir          string
	opts              Options
	startedAt         time.Time
	client            *http.Client
	metaClient        *http.Client
	noRedir           *http.Client
	streamIdleTimeout time.Duration
	bgWarmSem         chan struct{}
	freeBytesFn       func(string) (int64, error)

	cfgMu sync.RWMutex
	cfg   *config.CompiledConfig

	accelMu     sync.RWMutex
	accelPrefix string

	indexMu     sync.RWMutex
	index       map[string]indexedCacheEntry
	indexSeeded atomic.Bool
	metaDiskOps atomic.Int64

	pathLocks [256]sync.RWMutex

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	ghAuthMu        sync.RWMutex
	ghAuth          telemetry.GitHubAuthSnapshot
	ghAuthFallbacks atomic.Int64

	mu                sync.Mutex
	flights           map[string]*flightResult
	tokens            map[string]cachedToken
	redirects         map[string]CachedRedirect
	inFlightWrites    map[string]int64
	inFlightTmpBytes  int64
	cleanupMu         sync.Mutex
	recountMu         sync.Mutex
	recountRunning    bool
	recountDirty      bool
	recountRuns       atomic.Int64
	statsMu           sync.RWMutex
	cacheBytes        int64
	hotBytes          int64
	heavyBytes        int64
	cachedFiles       int
	diskAvailBytes    int64
	writesPausedLowFS bool
	diskByProduct     map[string]telemetry.ProductDiskStats
}

func NewStore(cacheDir string, opts Options, compiled *config.CompiledConfig) (*Store, error) {
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		return nil, err
	}
	if opts.FreeBytesFn == nil {
		opts.FreeBytesFn = StatfsFreeBytes
	}
	if opts.TotalMaxBytes <= 0 && (opts.HotMaxBytes > 0 || opts.HeavyMaxBytes > 0) {
		opts.TotalMaxBytes = opts.HotMaxBytes + opts.HeavyMaxBytes
	}

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	var st *Store
	redirectPolicy := func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("too many redirects")
		}
		if len(via) > 0 {
			sameHost := strings.EqualFold(req.URL.Host, via[0].URL.Host)
			leftTrustedGH := st != nil && st.IsTrustedGitHubAPIURL(via[0].URL) && !st.IsTrustedGitHubAPIURL(req.URL)
			if !sameHost || leftTrustedGH {
				req.Header.Del("Authorization")
			}
		}
		return nil
	}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: redirectPolicy,
	}
	metaClient := &http.Client{
		Transport:     transport,
		Timeout:       metadataClientTimeout,
		CheckRedirect: redirectPolicy,
	}
	noRedir := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	st = &Store{
		cacheDir:          cacheDir,
		opts:              opts,
		startedAt:         time.Now().UTC(),
		client:            client,
		metaClient:        metaClient,
		noRedir:           noRedir,
		streamIdleTimeout: defaultStreamIdleTimeout,
		bgWarmSem:         make(chan struct{}, maxBackgroundStreamWarms),
		freeBytesFn:       opts.FreeBytesFn,
		cfg:               compiled,
		accelPrefix:       strings.TrimSpace(opts.AccelRedirectPrefix),
		index:             make(map[string]indexedCacheEntry),
		bgCtx:             bgCtx,
		bgCancel:          bgCancel,
		flights:           make(map[string]*flightResult),
		tokens:            make(map[string]cachedToken),
		redirects:         make(map[string]CachedRedirect),
		inFlightWrites:    make(map[string]int64),
		diskByProduct:     make(map[string]telemetry.ProductDiskStats),
	}
	st.sweepOrphanTempFiles()
	st.RecountAndEvict()
	return st, nil
}

func jsonUnmarshalMeta(raw []byte, dst *providers.EntryMeta) error {
	return json.Unmarshal(raw, dst)
}

func (s *Store) Close() {
	if s.bgCancel != nil {
		s.bgCancel()
	}
	s.bgWG.Wait()
}

func (s *Store) WaitBackground()                    { s.bgWG.Wait() }
func (s *Store) BackgroundContext() context.Context { return s.bgCtx }

func (s *Store) SubmitBackground(fn func(ctx context.Context)) bool {
	if s.bgCtx == nil || s.bgCtx.Err() != nil {
		return false
	}
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		fn(s.bgCtx)
	}()
	return true
}

func (s *Store) CacheDir() string             { return s.cacheDir }
func (s *Store) Options() Options             { return s.opts }
func (s *Store) EnableSWR() bool              { return s.opts.EnableSWR }
func (s *Store) StartedAt() time.Time         { return s.startedAt }
func (s *Store) BaseHTTPClient() *http.Client { return s.client }
func (s *Store) MetaDiskOps() int64           { return s.metaDiskOps.Load() }
func (s *Store) RecountRuns() int64           { return s.recountRuns.Load() }
func (s *Store) ResetRecountRuns()            { s.recountRuns.Store(0) }
func (s *Store) LockCleanupForTest()          { s.cleanupMu.Lock() }
func (s *Store) UnlockCleanupForTest()        { s.cleanupMu.Unlock() }

func (s *Store) AccelRedirectPrefix() string {
	s.accelMu.RLock()
	defer s.accelMu.RUnlock()
	return s.accelPrefix
}

func (s *Store) SetAccelRedirectPrefix(prefix string) {
	s.accelMu.Lock()
	s.accelPrefix = strings.TrimSpace(prefix)
	s.accelMu.Unlock()
}

func (s *Store) CurrentConfig() *config.CompiledConfig {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

func (s *Store) SetCompiledConfig(cc *config.CompiledConfig) {
	s.cfgMu.Lock()
	s.cfg = cc
	s.cfgMu.Unlock()
	s.RecountAndEvict()
}

func (s *Store) WithUpstreamClient(ctx context.Context, c *http.Client) context.Context {
	return context.WithValue(ctx, upstreamClientContextKey{}, c)
}

func (s *Store) UpstreamClient(ctx context.Context) *http.Client {
	if client, ok := ctx.Value(upstreamClientContextKey{}).(*http.Client); ok {
		return client
	}
	return s.client
}

func (s *Store) MetadataClient(ctx context.Context) *http.Client {
	if client, ok := ctx.Value(upstreamClientContextKey{}).(*http.Client); ok {
		return client
	}
	if s.metaClient != nil {
		return s.metaClient
	}
	return s.client
}

func (s *Store) SetStreamIdleTimeout(d time.Duration) {
	s.mu.Lock()
	s.streamIdleTimeout = d
	s.mu.Unlock()
}

func (s *Store) getStreamIdleTimeout() time.Duration {
	s.mu.Lock()
	d := s.streamIdleTimeout
	s.mu.Unlock()
	if d <= 0 {
		return defaultStreamIdleTimeout
	}
	return d
}

func (s *Store) openStreamIdleWatchdog(ctx context.Context) (context.Context, func(), func()) {
	idle := s.getStreamIdleTimeout()
	streamCtx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(idle, func() {
		cancel(errStreamReadStalled)
	})
	touch := func() {
		timer.Reset(idle)
	}
	stop := func() {
		timer.Stop()
		cancel(nil)
	}
	return streamCtx, touch, stop
}

func IsLargeReleaseAsset(asset string) bool {
	return strings.HasSuffix(asset, ".dmg") ||
		strings.HasSuffix(asset, ".zip") ||
		strings.HasSuffix(asset, ".exe") ||
		strings.HasSuffix(asset, ".deb") ||
		strings.HasSuffix(asset, ".AppImage") ||
		strings.HasSuffix(asset, ".apk") ||
		strings.HasSuffix(asset, ".tar.gz") ||
		strings.HasSuffix(asset, ".tar.zst") ||
		strings.HasSuffix(asset, ".oplpack")
}

func IsMutableReleaseManifest(asset string) bool {
	if asset == "appcast.xml" {
		return true
	}
	return strings.HasPrefix(asset, "latest") && (strings.HasSuffix(asset, ".yml") || strings.HasSuffix(asset, ".json"))
}

func ClassifyCacheTier(relKey string, size int64, tierOverride string) string {
	if tierOverride == "hot" || tierOverride == "heavy" {
		return tierOverride
	}
	slash := strings.TrimPrefix(filepath.ToSlash(relKey), "/")
	top := slash
	if idx := strings.IndexByte(slash, '/'); idx > 0 {
		top = slash[:idx]
	}
	if (top == "releases" || strings.HasSuffix(top, "-releases")) && IsLargeReleaseAsset(path.Base(slash)) {
		return "heavy"
	}
	if size > HeavySizeThresholdBytes {
		return "heavy"
	}
	return "hot"
}

func (s *Store) ClassifyCacheTierForConfig(rt *config.CompiledConfig, relKey string, size int64, tierOverride string) string {
	if tierOverride == "hot" || tierOverride == "heavy" {
		return tierOverride
	}
	if rt != nil {
		slash := strings.TrimPrefix(filepath.ToSlash(relKey), "/")
		for pfx := range rt.ReleaseTrackCaps {
			if strings.HasPrefix(slash, pfx+"/") && IsLargeReleaseAsset(path.Base(slash)) {
				return "heavy"
			}
		}
	}
	return ClassifyCacheTier(relKey, size, tierOverride)
}

func (s *Store) PublicMirrorBase(r *http.Request) string {
	return s.PublicMirrorBaseForConfig(s.CurrentConfig(), r)
}

func (s *Store) PublicMirrorBaseForConfig(rt *config.CompiledConfig, r *http.Request) string {
	if envOrigin := config.FirstNonEmptyEnv("OPL_MIRROR_PUBLIC_ORIGIN", "DL_CACHE_PUBLIC_ORIGIN", "OPL_DL_PUBLIC_ORIGIN"); envOrigin != "" {
		return strings.TrimRight(envOrigin, "/")
	}
	if r != nil && r.Host != "" && r.Host != "example.com" {
		scheme := "https"
		hostLower := strings.ToLower(r.Host)
		if r.TLS == nil && !strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") &&
			(strings.HasPrefix(hostLower, "127.0.0.1") || strings.HasPrefix(hostLower, "localhost") || strings.HasPrefix(hostLower, "[::1]")) {
			scheme = "http"
		}
		return (&url.URL{Scheme: scheme, Host: r.Host}).String()
	}
	if rt != nil && strings.TrimSpace(rt.Site.PublicOrigin) != "" {
		return strings.TrimRight(strings.TrimSpace(rt.Site.PublicOrigin), "/")
	}
	return (&url.URL{Scheme: "http", Host: "localhost"}).String()
}

func matchesConfiguredAPIBase(u *url.URL, rawBase string) bool {
	trimmed := strings.TrimRight(strings.TrimSpace(rawBase), "/")
	if trimmed == "" {
		return false
	}
	if idx := strings.Index(trimmed, "${"); idx > 0 {
		trimmed = strings.TrimRight(trimmed[:idx], "/")
	}
	base, err := url.Parse(trimmed)
	if err != nil || base.Host == "" {
		return false
	}
	return strings.EqualFold(u.Scheme, base.Scheme) &&
		strings.EqualFold(u.Host, base.Host) &&
		(base.Path == "" || u.Path == base.Path || strings.HasPrefix(u.Path, base.Path+"/"))
}

func (s *Store) IsTrustedGitHubAPIURL(u *url.URL) bool {
	if u == nil || u.User != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	port := u.Port()
	if u.Scheme == "https" && host == "api.github.com" && (port == "" || port == "443") {
		return true
	}
	ip := net.ParseIP(host)
	isLoopback := host == "localhost" || (ip != nil && ip.IsLoopback())
	if !isLoopback {
		return false
	}
	isGitHubRESTPath := strings.HasPrefix(u.Path, "/repos/") ||
		strings.Contains(u.Path, "/repos/") ||
		u.Path == "/rate_limit" ||
		strings.HasSuffix(u.Path, "/rate_limit")
	if !isGitHubRESTPath {
		return false
	}
	rt := s.CurrentConfig()
	if rt == nil {
		return false
	}
	if matchesConfiguredAPIBase(u, rt.Site.GitHubAPIBase) {
		return true
	}
	for _, cr := range rt.Routes {
		if cr.Spec.Kind == config.KindRuntimeDeps && matchesConfiguredAPIBase(u, cr.Spec.GitHubAPIBase) {
			return true
		}
		if cr.Spec.Kind == config.KindTemplate && strings.Contains(cr.Spec.Upstream, "/repos/") && matchesConfiguredAPIBase(u, cr.Spec.Upstream) {
			return true
		}
	}
	return false
}

func (s *Store) applyOptionalGitHubAPIAuth(req *http.Request) bool {
	tok := strings.TrimSpace(s.opts.GitHubToken)
	if tok == "" || req == nil || req.Header.Get("Authorization") != "" || !s.IsTrustedGitHubAPIURL(req.URL) {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/vnd.github+json")
	}
	if req.Header.Get("X-GitHub-Api-Version") == "" {
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", s.CurrentConfig().SiteUserAgent())
	}
	return true
}

func parseGitHubTokenExpirationHeader(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05 MST",
		"2006-01-02 15:04:05 -0700",
		time.RFC3339,
	} {
		if ts, err := time.Parse(layout, raw); err == nil {
			return ts.UTC().Format(time.RFC3339)
		}
	}
	return raw
}

func (s *Store) recordGitHubAuthFallback401(reqURL *url.URL) {
	cnt := s.ghAuthFallbacks.Add(1)
	reqPath := ""
	if reqURL != nil {
		reqPath = reqURL.Path
	}
	s.ghAuthMu.Lock()
	s.ghAuth.Status = "fallback_anon"
	s.ghAuth.FallbacksTotal = cnt
	s.ghAuth.LastAuthError = fmt.Sprintf("HTTP 401 on %s (fell back to anonymous)", reqPath)
	s.ghAuth.TokenExpiresAt = ""
	s.ghAuthMu.Unlock()
}

func (s *Store) recordGitHubAPIResponse(reqURL *url.URL, usedAuth bool, resp *http.Response, keepFallbackStatus bool) {
	if reqURL == nil || resp == nil || !s.IsTrustedGitHubAPIURL(reqURL) {
		return
	}
	if resp.Request != nil && resp.Request.URL != nil && !s.IsTrustedGitHubAPIURL(resp.Request.URL) {
		return
	}
	lim, limErr := strconv.Atoi(strings.TrimSpace(resp.Header.Get("X-RateLimit-Limit")))
	rem, remErr := strconv.Atoi(strings.TrimSpace(resp.Header.Get("X-RateLimit-Remaining")))
	rstEpoch, rstErr := strconv.ParseInt(strings.TrimSpace(resp.Header.Get("X-RateLimit-Reset")), 10, 64)
	expAt := parseGitHubTokenExpirationHeader(resp.Header.Get("GitHub-Authentication-Token-Expiration"))

	s.ghAuthMu.Lock()
	defer s.ghAuthMu.Unlock()
	if !keepFallbackStatus {
		if usedAuth && (resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotModified || (limErr == nil && lim >= 1000)) {
			s.ghAuth.Status = "ok"
			s.ghAuth.LastAuthError = ""
			if expAt != "" {
				s.ghAuth.TokenExpiresAt = expAt
			}
		} else if !usedAuth && strings.TrimSpace(s.opts.GitHubToken) == "" {
			s.ghAuth.Status = "unconfigured"
		}
	}
	if limErr == nil && lim > 0 && remErr == nil && rem >= 0 {
		s.ghAuth.RateLimit = lim
		s.ghAuth.RateRemaining = rem
		if rstErr == nil && rstEpoch > 0 {
			s.ghAuth.RateResetAt = time.Unix(rstEpoch, 0).UTC().Format(time.RFC3339)
		}
	}
}

func (s *Store) GitHubAuthTelemetrySnapshot() telemetry.GitHubAuthSnapshot {
	s.ghAuthMu.RLock()
	snap := s.ghAuth
	s.ghAuthMu.RUnlock()
	snap.Configured = strings.TrimSpace(s.opts.GitHubToken) != ""
	snap.FallbacksTotal = s.ghAuthFallbacks.Load()
	if snap.Status == "" {
		if snap.Configured {
			snap.Status = "configured"
		} else {
			snap.Status = "unconfigured"
		}
	}
	return snap
}

func (s *Store) ghcrBaseURLForToken() string {
	rt := s.CurrentConfig()
	if rt != nil {
		for _, cr := range rt.Routes {
			if cr.Spec.Kind == config.KindOCIPublic {
				return cr.Spec.UpstreamBase
			}
		}
	}
	return config.DefaultHTTPSOrigin("ghcr.io")
}

func (s *Store) acquireGHCRToken(ctx context.Context, upstreamBase, fullRepo string) (string, error) {
	cacheKey := upstreamBase + "|" + fullRepo
	s.mu.Lock()
	if cached, ok := s.tokens[cacheKey]; ok && time.Now().Before(cached.expiresAt) {
		s.mu.Unlock()
		return cached.token, nil
	}
	s.mu.Unlock()

	tokenURL := fmt.Sprintf("%s/token?service=ghcr.io&scope=%s",
		strings.TrimRight(upstreamBase, "/"),
		url.QueryEscape("repository:"+fullRepo+":pull"),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := s.MetadataClient(ctx).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("ghcr token status %d", resp.StatusCode)
	}
	var parsed struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&parsed); err != nil {
		return "", err
	}
	tok := parsed.Token
	if tok == "" {
		tok = parsed.AccessToken
	}
	if tok == "" {
		return "", errors.New("empty ghcr token")
	}
	s.mu.Lock()
	s.tokens[cacheKey] = cachedToken{token: tok, expiresAt: time.Now().Add(tokenCacheTTL)}
	s.mu.Unlock()
	return tok, nil
}

func (s *Store) OpenUpstream(ctx context.Context, upstreamURL, fullRepo, rangeHeader string, extraHeaders map[string]string) (*http.Response, error) {
	var token string
	if fullRepo != "" {
		var err error
		token, err = s.acquireGHCRToken(ctx, s.ghcrBaseURLForToken(), fullRepo)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstreamURL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	isGHAPI := token == "" && s.IsTrustedGitHubAPIURL(req.URL)
	usedGHAuth := false
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	} else if isGHAPI {
		usedGHAuth = s.applyOptionalGitHubAPIAuth(req)
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	client := s.UpstreamClient(ctx)
	resp, err := client.Do(req)
	if err == nil && usedGHAuth && resp.StatusCode == http.StatusUnauthorized {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		s.recordGitHubAuthFallback401(req.URL)
		log.Printf("WARN optional GitHub API token returned 401 on %s; retrying anonymously", req.URL.Path)
		retryReq, rerr := http.NewRequestWithContext(ctx, http.MethodGet, upstreamURL, nil)
		if rerr != nil {
			return nil, rerr
		}
		for k, v := range extraHeaders {
			retryReq.Header.Set(k, v)
		}
		if rangeHeader != "" {
			retryReq.Header.Set("Range", rangeHeader)
		}
		retryResp, retryErr := client.Do(retryReq)
		if retryErr == nil {
			s.recordGitHubAPIResponse(retryReq.URL, false, retryResp, true)
		}
		return retryResp, retryErr
	}
	if err == nil && isGHAPI {
		s.recordGitHubAPIResponse(req.URL, usedGHAuth, resp, false)
	}
	return resp, err
}

func (s *Store) FetchSmallJSON(ctx context.Context, targetURL string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	isGHAPI := s.IsTrustedGitHubAPIURL(req.URL)
	usedGHAuth := false
	if isGHAPI {
		usedGHAuth = s.applyOptionalGitHubAPIAuth(req)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	client := s.MetadataClient(ctx)
	resp, err := client.Do(req)
	if err == nil && usedGHAuth && resp.StatusCode == http.StatusUnauthorized {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		s.recordGitHubAuthFallback401(req.URL)
		log.Printf("WARN optional GitHub API token returned 401 on %s; retrying anonymously", req.URL.Path)
		retryReq, rerr := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if rerr != nil {
			return rerr
		}
		retryReq.Header.Set("Accept", "application/vnd.github+json")
		retryReq.Header.Set("User-Agent", s.CurrentConfig().SiteUserAgent())
		resp, err = client.Do(retryReq)
		if err == nil {
			s.recordGitHubAPIResponse(retryReq.URL, false, resp, true)
		}
	} else if err == nil && isGHAPI {
		s.recordGitHubAPIResponse(req.URL, usedGHAuth, resp, false)
	}
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d from %s", resp.StatusCode, targetURL)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4*1024*1024)).Decode(out)
}

func (s *Store) resolveCDNLocation(ctx context.Context, method, upstreamURL string) string {
	cacheKey := method + " " + upstreamURL
	now := time.Now()
	s.mu.Lock()
	if rec, ok := s.redirects[cacheKey]; ok {
		if now.Before(rec.ExpiresAt) {
			s.mu.Unlock()
			return rec.Target
		}
		delete(s.redirects, cacheKey)
	}
	s.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, method, upstreamURL, nil)
	if err != nil {
		return upstreamURL
	}
	if method == http.MethodGet {
		req.Header.Set("Range", "bytes=0-0")
	}
	resp, err := s.noRedir.Do(req)
	if err != nil {
		return upstreamURL
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 256))
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		if loc := resp.Header.Get("Location"); loc != "" {
			if parsed, perr := req.URL.Parse(loc); perr == nil && (parsed.Scheme == "https" || parsed.Scheme == "http") {
				resolved := parsed.String()
				storeNow := time.Now()
				s.mu.Lock()
				s.StoreRedirectLocked(cacheKey, CachedRedirect{Target: resolved, ExpiresAt: storeNow.Add(RedirectCacheTTL)}, storeNow)
				s.mu.Unlock()
				return resolved
			}
		}
	}
	return upstreamURL
}

func (s *Store) StoreRedirectLocked(cacheKey string, rec CachedRedirect, now time.Time) {
	if len(s.redirects) >= MaxRedirectCacheEntries {
		for k, existing := range s.redirects {
			if !now.Before(existing.ExpiresAt) {
				delete(s.redirects, k)
			}
		}
		if len(s.redirects) >= MaxRedirectCacheEntries {
			var oldestKey string
			var oldestExp time.Time
			for k, existing := range s.redirects {
				if oldestKey == "" || existing.ExpiresAt.Before(oldestExp) {
					oldestKey = k
					oldestExp = existing.ExpiresAt
				}
			}
			if oldestKey != "" {
				delete(s.redirects, oldestKey)
			}
		}
	}
	s.redirects[cacheKey] = rec
}

func (s *Store) RedirectCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.redirects)
}

func (s *Store) HasRedirect(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.redirects[key]
	return ok
}

func (s *Store) SetRedirectForTest(key string, rec CachedRedirect) {
	s.mu.Lock()
	s.StoreRedirectLocked(key, rec, time.Now())
	s.mu.Unlock()
}

func (s *Store) pruneExpiredCaches(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, rec := range s.redirects {
		if !now.Before(rec.ExpiresAt) {
			delete(s.redirects, k)
		}
	}
	for k, tok := range s.tokens {
		if !now.Before(tok.expiresAt) {
			delete(s.tokens, k)
		}
	}
}

func (s *Store) pathLockFor(dataPath string) *sync.RWMutex {
	h := fnv.New64a()
	_, _ = h.Write([]byte(filepath.Clean(dataPath)))
	return &s.pathLocks[h.Sum64()%uint64(len(s.pathLocks))]
}

func (s *Store) lockPathRead(dataPath string) func() {
	lk := s.pathLockFor(dataPath)
	lk.RLock()
	return lk.RUnlock
}

func (s *Store) lockPathWrite(dataPath string) func() {
	lk := s.pathLockFor(dataPath)
	lk.Lock()
	return lk.Unlock
}

func writeMetaTempFile(dataPath string, metaBytes []byte) (string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(dataPath), ".meta-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(metaBytes); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Chmod(0o640); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}

func metaMatchesExpected(disk, expected providers.EntryMeta) bool {
	return disk.CachedAt == expected.CachedAt &&
		disk.ETag == expected.ETag &&
		disk.Size == expected.Size &&
		disk.Immutable == expected.Immutable
}

func (s *Store) ReadFreshOrStale(relKey string) (dataPath string, meta providers.EntryMeta, fresh, stale bool) {
	dataPath = filepath.Join(s.cacheDir, relKey)
	unlock := s.lockPathRead(dataPath)
	defer unlock()
	info, err := os.Stat(dataPath)
	if err != nil || !info.Mode().IsRegular() {
		s.DeleteIndexForDataPath(dataPath)
		return dataPath, meta, false, false
	}
	metaPath := dataPath + ".meta.json"
	metaInfo, err := os.Stat(metaPath)
	if err != nil || !metaInfo.Mode().IsRegular() {
		s.DeleteIndexForDataPath(dataPath)
		return dataPath, meta, false, false
	}

	if entry, ok := s.lookupIndexEntry(dataPath); ok &&
		metaInfo.Size() == entry.metaSize &&
		metaInfo.ModTime().Equal(entry.metaModTime) {
		fresh, stale = evaluateCacheMetaFreshness(entry.meta)
		return dataPath, entry.meta, fresh, stale
	}

	s.metaDiskOps.Add(1)
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		return dataPath, meta, false, false
	}
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return dataPath, meta, false, false
	}
	s.upsertIndexEntry(dataPath, meta, info.ModTime(), metaInfo.ModTime(), metaInfo.Size())
	fresh, stale = evaluateCacheMetaFreshness(meta)
	return dataPath, meta, fresh, stale
}

func (s *Store) HasFreeDiskFor(needBytes int64) bool {
	if s.opts.MinFreeBytes <= 0 {
		return true
	}
	avail, err := s.freeBytesFn(s.cacheDir)
	if err != nil {
		return true
	}
	if needBytes < 0 {
		needBytes = 0
	}
	s.mu.Lock()
	inFlight := s.inFlightTmpBytes
	s.mu.Unlock()
	return avail-inFlight-needBytes >= s.opts.MinFreeBytes
}

func (s *Store) DoSingleFlight(key string, fn func() error) error {
	s.mu.Lock()
	if fl, ok := s.flights[key]; ok {
		s.mu.Unlock()
		<-fl.done
		return fl.err
	}
	fl := &flightResult{done: make(chan struct{})}
	s.flights[key] = fl
	s.mu.Unlock()

	err := fn()
	fl.err = err
	close(fl.done)

	s.mu.Lock()
	delete(s.flights, key)
	s.mu.Unlock()
	return err
}

func (s *Store) CommitCacheFile(dataPath, tmpPath string, meta providers.EntryMeta) error {
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	metaTmp, err := writeMetaTempFile(dataPath, metaBytes)
	if err != nil {
		return err
	}
	unlock := s.lockPathWrite(dataPath)
	if err := os.Rename(tmpPath, dataPath); err != nil {
		unlock()
		_ = os.Remove(metaTmp)
		return err
	}
	if err := os.Rename(metaTmp, dataPath+".meta.json"); err != nil {
		s.DeleteIndexForDataPath(dataPath)
		unlock()
		_ = os.Remove(metaTmp)
		return err
	}
	s.UpsertIndexForDataPath(dataPath, meta, time.Now())
	unlock()
	s.ScheduleRecountAndEvict()
	return nil
}

func (s *Store) CommitBytes(relKey string, body []byte, meta providers.EntryMeta) error {
	dataPath := filepath.Join(s.cacheDir, relKey)
	if err := os.MkdirAll(filepath.Dir(dataPath), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dataPath), ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, bytes.NewReader(body)); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := s.CommitCacheFile(dataPath, tmpPath, meta); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (s *Store) ScheduleRecountAndEvict() {
	if s.bgCtx != nil && s.bgCtx.Err() != nil {
		return
	}
	s.recountMu.Lock()
	s.recountDirty = true
	if s.recountRunning {
		s.recountMu.Unlock()
		return
	}
	s.recountRunning = true
	s.recountMu.Unlock()

	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		for {
			s.recountMu.Lock()
			if !s.recountDirty || (s.bgCtx != nil && s.bgCtx.Err() != nil) {
				s.recountRunning = false
				s.recountMu.Unlock()
				return
			}
			s.recountDirty = false
			s.recountMu.Unlock()

			s.RecountFromIndexOrDisk()
		}
	}()
}

func (s *Store) writeMetaIfMatch(dataPath string, expected *providers.EntryMeta, meta providers.EntryMeta, touchData bool) (bool, error) {
	metaPath := dataPath + ".meta.json"
	now := time.Now()
	if touchData {
		meta.CachedAt = now.Unix()
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return false, err
	}
	tmpMeta, err := writeMetaTempFile(dataPath, metaBytes)
	if err != nil {
		return false, err
	}
	unlock := s.lockPathWrite(dataPath)
	defer unlock()
	if expected != nil {
		raw, rerr := os.ReadFile(metaPath)
		if rerr != nil {
			_ = os.Remove(tmpMeta)
			return false, rerr
		}
		var diskMeta providers.EntryMeta
		if uerr := json.Unmarshal(raw, &diskMeta); uerr != nil || !metaMatchesExpected(diskMeta, *expected) {
			_ = os.Remove(tmpMeta)
			return false, nil
		}
	}
	dataMod := now
	if !touchData {
		if info, serr := os.Stat(dataPath); serr == nil {
			dataMod = info.ModTime()
		}
	}
	if err := os.Rename(tmpMeta, metaPath); err != nil {
		_ = os.Remove(tmpMeta)
		return false, err
	}
	if touchData {
		_ = os.Chtimes(dataPath, now, now)
	}
	s.UpsertIndexForDataPath(dataPath, meta, dataMod)
	return true, nil
}

func (s *Store) UpdateCachedMeta(dataPath string, meta providers.EntryMeta) error {
	_, err := s.writeMetaIfMatch(dataPath, nil, meta, false)
	return err
}

func (s *Store) UpdateCachedMetaIfMatch(dataPath string, expected, updated providers.EntryMeta) (bool, error) {
	return s.writeMetaIfMatch(dataPath, &expected, updated, false)
}

func (s *Store) RenewCachedMetaTimestamp(dataPath string, meta providers.EntryMeta) error {
	_, err := s.writeMetaIfMatch(dataPath, nil, meta, true)
	return err
}

func (s *Store) RenewCachedMetaTimestampIfMatch(dataPath string, expected, updated providers.EntryMeta) (bool, error) {
	return s.writeMetaIfMatch(dataPath, &expected, updated, true)
}

func parseContentRangeTotal(val string) int64 {
	m := contentRangeTotalRe.FindStringSubmatch(strings.TrimSpace(val))
	if len(m) != 2 {
		return -1
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || n < 0 {
		return -1
	}
	return n
}

func (s *Store) verifyImmutableUpstreamUnchanged(
	ctx context.Context,
	upstreamURL string,
	fullRepo string,
	extraHeaders map[string]string,
	meta providers.EntryMeta,
) (unchanged bool, definitiveMismatch bool, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	var token string
	if fullRepo != "" {
		tok, terr := s.acquireGHCRToken(probeCtx, s.ghcrBaseURLForToken(), fullRepo)
		if terr != nil {
			return false, false, terr
		}
		token = tok
	}

	req, err := http.NewRequestWithContext(probeCtx, http.MethodHead, upstreamURL, nil)
	if err != nil {
		return false, false, err
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := s.UpstreamClient(probeCtx)
	resp, err := client.Do(req)
	if err == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK:
			if meta.Size > 0 && resp.ContentLength > 0 {
				if resp.ContentLength == meta.Size {
					return true, false, nil
				}
				return false, true, nil
			}
			if meta.ETag != "" && resp.Header.Get("ETag") == meta.ETag {
				return true, false, nil
			}
			if resp.ContentLength < 0 && meta.Size > 0 {
				// Fall through to 1-byte Range probe
			} else if meta.Size == 0 && resp.ContentLength == 0 {
				return true, false, nil
			}
		case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
			return false, true, nil
		case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented:
			// Fall back to 1-byte Range GET below
		default:
			return false, false, fmt.Errorf("head status %d", resp.StatusCode)
		}
	}

	if meta.Size <= 0 {
		if err != nil {
			return false, false, err
		}
		return false, false, errors.New("unable to verify zero-length immutable asset")
	}

	rangeReq, rerr := http.NewRequestWithContext(probeCtx, http.MethodGet, upstreamURL, nil)
	if rerr != nil {
		return false, false, rerr
	}
	for k, v := range extraHeaders {
		rangeReq.Header.Set(k, v)
	}
	if token != "" {
		rangeReq.Header.Set("Authorization", "Bearer "+token)
	}
	rangeReq.Header.Set("Range", "bytes=0-0")
	rresp, rerr := client.Do(rangeReq)
	if rerr != nil {
		return false, false, rerr
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(rresp.Body, 4096))
	rresp.Body.Close()

	switch rresp.StatusCode {
	case http.StatusPartialContent:
		total := parseContentRangeTotal(rresp.Header.Get("Content-Range"))
		if total == meta.Size {
			return true, false, nil
		}
		if total > 0 && total != meta.Size {
			return false, true, nil
		}
	case http.StatusOK:
		if rresp.ContentLength == meta.Size {
			return true, false, nil
		}
		if rresp.ContentLength > 0 && rresp.ContentLength != meta.Size {
			return false, true, nil
		}
	case http.StatusNotFound, http.StatusGone:
		return false, true, nil
	}
	return false, false, fmt.Errorf("range probe status %d", rresp.StatusCode)
}

func (s *Store) evaluatePrewarmFreshItem(
	ctx context.Context,
	opts PrewarmReqOpts,
	dataPath string,
	meta providers.EntryMeta,
	upstreamURL string,
	fullRepo string,
	extraHeaders map[string]string,
	expectedTTL time.Duration,
	expectedImmutable bool,
) prewarmFreshAction {
	if opts.ForceRefresh && !expectedImmutable {
		return prewarmActionRefetch
	}
	targetTTLSec := meta.TTLSeconds
	if sec := int64(expectedTTL.Seconds()); sec > 0 {
		targetTTLSec = sec
	}
	ttlDur := time.Duration(targetTTLSec) * time.Second
	if ttlDur <= 0 {
		if meta.TTLSeconds != targetTTLSec || meta.Immutable != expectedImmutable {
			updated := meta
			updated.TTLSeconds = targetTTLSec
			updated.Immutable = expectedImmutable
			if ok, err := s.UpdateCachedMetaIfMatch(dataPath, meta, updated); err == nil && ok {
				return prewarmActionRenewed
			}
		}
		return prewarmActionKeepFresh
	}
	age := time.Since(time.Unix(meta.CachedAt, 0))
	remaining := ttlDur - age

	effectiveLead := opts.Lead
	if effectiveLead <= 0 {
		effectiveLead = defaultPrewarmLead
	}
	if half := ttlDur / 2; effectiveLead > half {
		effectiveLead = half
	}
	if remaining > effectiveLead {
		if meta.TTLSeconds != targetTTLSec || meta.Immutable != expectedImmutable {
			updated := meta
			updated.TTLSeconds = targetTTLSec
			updated.Immutable = expectedImmutable
			if ok, err := s.UpdateCachedMetaIfMatch(dataPath, meta, updated); err == nil && ok {
				return prewarmActionRenewed
			}
		}
		return prewarmActionKeepFresh
	}

	if expectedImmutable && meta.Immutable && meta.Size > 0 {
		unchanged, mismatch, err := s.verifyImmutableUpstreamUnchanged(ctx, upstreamURL, fullRepo, extraHeaders, meta)
		if unchanged {
			updated := meta
			updated.TTLSeconds = targetTTLSec
			updated.Immutable = expectedImmutable
			if ok, rerr := s.RenewCachedMetaTimestampIfMatch(dataPath, meta, updated); rerr == nil && ok {
				return prewarmActionRenewed
			}
		}
		if mismatch {
			return prewarmActionRefetch
		}
		if err != nil {
			return prewarmActionKeepFresh
		}
	}
	return prewarmActionRefetch
}

func (s *Store) canPrewarmNewStreamAsset(cacheKey, tierOverride string) bool {
	if !s.HasFreeDiskFor(0) {
		return false
	}
	tier := s.ClassifyCacheTierForConfig(s.CurrentConfig(), cacheKey, HeavySizeThresholdBytes+1, tierOverride)
	if tier != "heavy" || s.opts.HeavyMaxBytes <= 0 {
		return true
	}
	s.statsMu.RLock()
	curHeavy := s.heavyBytes
	s.statsMu.RUnlock()
	budget := s.opts.HeavyMaxBytes * prewarmHeavyBudgetPercent / 100
	return curHeavy < budget
}

func (s *Store) FetchAndCacheBuffered(ctx context.Context, req providers.BufferedRequest) (bufferedFallback []byte, bufferedMeta providers.EntryMeta, fetchStatus int, err error) {
	_, isPrewarm := PrewarmOptionsFromContext(ctx)
	err = s.DoSingleFlight(req.CacheKey, func() error {
		existingPath, existingMeta, nowFresh, hasCached := s.ReadFreshOrStale(req.CacheKey)
		if !isPrewarm && nowFresh {
			return nil
		}
		reqHeaders := req.ExtraHeaders
		if hasCached && req.ReplaceFrom == "" {
			condETag := strings.TrimSpace(existingMeta.UpstreamETag)
			if condETag == "" && strings.HasPrefix(strings.TrimSpace(existingMeta.ETag), "W/\"") {
				condETag = strings.TrimSpace(existingMeta.ETag)
			}
			if condETag != "" {
				cloned := make(map[string]string, len(req.ExtraHeaders)+1)
				for k, v := range req.ExtraHeaders {
					cloned[k] = v
				}
				cloned["If-None-Match"] = condETag
				reqHeaders = cloned
			}
		}
		resp, err := s.OpenUpstream(ctx, req.UpstreamURL, req.FullRepo, "", reqHeaders)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		fetchStatus = resp.StatusCode
		if resp.StatusCode == http.StatusNotModified && hasCached {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			if ttlSec := int64(req.TTL.Seconds()); ttlSec > 0 {
				existingMeta.TTLSeconds = ttlSec
			}
			existingMeta.Immutable = req.Immutable
			_ = s.RenewCachedMetaTimestamp(existingPath, existingMeta)
			return nil
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("upstream status %d", resp.StatusCode)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, MaxSmallBufferedBytes+1))
		if err != nil {
			return err
		}
		if int64(len(body)) > MaxSmallBufferedBytes {
			return errors.New("buffered response too large")
		}
		if req.ReplaceFrom != "" {
			body = bytes.ReplaceAll(body, []byte(req.ReplaceFrom), []byte(req.ReplaceTo))
			if int64(len(body)) > MaxSmallBufferedBytes {
				return errors.New("buffered response too large")
			}
		}
		sum := sha256.Sum256(body)
		sumHex := hex.EncodeToString(sum[:])
		if req.ExpectedSHA != "" && sumHex != req.ExpectedSHA {
			return errors.New("digest mismatch")
		}
		if req.ValidateBody != nil {
			if verr := req.ValidateBody(body); verr != nil {
				return verr
			}
		}
		upstreamETag := strings.TrimSpace(resp.Header.Get("ETag"))
		etag := upstreamETag
		if etag == "" || req.ReplaceFrom != "" {
			etag = `"` + sumHex + `"`
		}
		if req.ReplaceFrom != "" {
			upstreamETag = ""
		}
		newMeta := providers.EntryMeta{
			ContentType:         resp.Header.Get("Content-Type"),
			DockerContentDigest: resp.Header.Get("Docker-Content-Digest"),
			ETag:                etag,
			UpstreamETag:        upstreamETag,
			Tier:                s.ClassifyCacheTierForConfig(s.CurrentConfig(), req.CacheKey, int64(len(body)), req.TierOverride),
			CachedAt:            time.Now().Unix(),
			TTLSeconds:          int64(req.TTL.Seconds()),
			Immutable:           req.Immutable,
			Size:                int64(len(body)),
		}
		if !s.HasFreeDiskFor(int64(len(body))) {
			bufferedFallback = body
			bufferedMeta = newMeta
			return nil
		}
		return s.CommitBytes(req.CacheKey, body, newMeta)
	})
	return bufferedFallback, bufferedMeta, fetchStatus, err
}

func (s *Store) ReadCachedOrFetchBufferedBytes(ctx context.Context, cacheKey, upstreamURL string, ttl time.Duration, headers map[string]string) ([]byte, error) {
	dataPath, _, fresh, stale := s.ReadFreshOrStale(cacheKey)
	if fresh {
		if raw, err := os.ReadFile(dataPath); err == nil {
			return raw, nil
		}
	}
	fallback, _, _, err := s.FetchAndCacheBuffered(ctx, providers.BufferedRequest{
		CacheKey:     cacheKey,
		UpstreamURL:  upstreamURL,
		TTL:          ttl,
		ExtraHeaders: headers,
		TierOverride: "hot",
	})
	if err == nil {
		if fallback != nil {
			return fallback, nil
		}
		if raw, rerr := os.ReadFile(dataPath); rerr == nil {
			return raw, nil
		}
	}
	if stale {
		if raw, rerr := os.ReadFile(dataPath); rerr == nil {
			return raw, nil
		}
	}
	return nil, err
}

func (s *Store) triggerBufferedSWR(requestCtx context.Context, req providers.BufferedRequest) {
	client := s.UpstreamClient(requestCtx)
	s.SubmitBackground(func(bg context.Context) {
		ctx, cancel := context.WithTimeout(bg, 30*time.Second)
		defer cancel()
		if client != s.client {
			ctx = s.WithUpstreamClient(ctx, client)
		}
		_, _, _, _ = s.FetchAndCacheBuffered(ctx, req)
	})
}

func (s *Store) ServeCachedBuffered(w http.ResponseWriter, r *http.Request, req providers.BufferedRequest) {
	dataPath, meta, fresh, stale := s.ReadFreshOrStale(req.CacheKey)
	pwOpts, isPrewarm := PrewarmOptionsFromContext(r.Context())
	if isPrewarm {
		if fresh {
			switch s.evaluatePrewarmFreshItem(r.Context(), pwOpts, dataPath, meta, req.UpstreamURL, req.FullRepo, req.ExtraHeaders, req.TTL, req.Immutable) {
			case prewarmActionKeepFresh:
				w.Header().Set("X-Prewarm-Action", "FRESH")
				s.SetCacheStatusHeaders(w.Header(), "HIT")
				w.WriteHeader(http.StatusNoContent)
				return
			case prewarmActionRenewed:
				w.Header().Set("X-Prewarm-Action", "RENEWED")
				s.SetCacheStatusHeaders(w.Header(), "HIT")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	} else {
		if fresh {
			s.ServeLocalFile(w, r, dataPath, meta, "HIT")
			return
		}
		if stale && s.opts.EnableSWR {
			s.ServeLocalFile(w, r, dataPath, meta, "STALE")
			s.triggerBufferedSWR(r.Context(), req)
			return
		}
	}

	bufferedFallback, bufferedMeta, fetchStatus, err := s.FetchAndCacheBuffered(r.Context(), req)
	if err == nil {
		if bufferedFallback != nil {
			if isPrewarm {
				w.Header().Set("X-Prewarm-Action", "SKIPPED-BYPASS")
			}
			if bufferedMeta.ContentType != "" {
				w.Header().Set("Content-Type", bufferedMeta.ContentType)
			}
			if bufferedMeta.ETag != "" {
				w.Header().Set("ETag", bufferedMeta.ETag)
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(bufferedFallback)))
			s.SetCacheStatusHeaders(w.Header(), "BYPASS-LOW-DISK")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead && !isPrewarm {
				_, _ = w.Write(bufferedFallback)
			}
			return
		}
		dataPath, meta, _, _ := s.ReadFreshOrStale(req.CacheKey)
		if isPrewarm {
			if fetchStatus == http.StatusNotModified {
				w.Header().Set("X-Prewarm-Action", "RENEWED")
				s.SetCacheStatusHeaders(w.Header(), "HIT")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.Header().Set("X-Prewarm-Action", "FETCHED")
			s.SetCacheStatusHeaders(w.Header(), "MISS")
			w.WriteHeader(http.StatusOK)
			if meta.Size > 0 {
				_, _ = w.Write(make([]byte, int(min(meta.Size, MaxSmallBufferedBytes))))
			}
			return
		}
		cacheHdr := "MISS"
		if fetchStatus == http.StatusNotModified {
			cacheHdr = "HIT"
		}
		s.ServeLocalFile(w, r, dataPath, meta, cacheHdr)
		return
	}
	if stale {
		if isPrewarm && (fetchStatus == http.StatusForbidden || fetchStatus == http.StatusTooManyRequests) {
			w.Header().Set("X-Prewarm-Action", "SKIPPED-BYPASS")
			s.SetCacheStatusHeaders(w.Header(), "STALE")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !isPrewarm {
			s.ServeLocalFile(w, r, dataPath, meta, "STALE")
			return
		}
	}
	if fetchStatus == http.StatusNotFound {
		providers.WriteJSONError(w, http.StatusNotFound, "upstream_not_found", "upstream asset not found")
		return
	}
	var vErr *providers.PayloadValidationError
	if errors.As(err, &vErr) {
		providers.WriteJSONError(w, http.StatusBadGateway, vErr.Code, vErr.Message)
		return
	}
	providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
}

func (s *Store) PreReserveStreamWarm(cacheKey string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, active := s.inFlightWrites[cacheKey]; active {
		return false
	}
	s.inFlightWrites[cacheKey] = 0
	return true
}

func (s *Store) currentFreeDiskBytes() (int64, bool) {
	if s.opts.MinFreeBytes <= 0 {
		return 0, false
	}
	avail, err := s.freeBytesFn(s.cacheDir)
	if err != nil {
		return 0, false
	}
	return avail, true
}

func initialStreamReserve(contentLen int64) int64 {
	if contentLen < 0 {
		return UnknownStreamReserveBytes
	}
	return contentLen
}

func (s *Store) UpgradeReservedStreamWrite(cacheKey string, contentLen int64) (claimed bool, reserve int64, bypassReason string) {
	if contentLen > MaxStreamCacheFileBytes {
		return false, 0, "BYPASS-LARGE"
	}
	reserve = initialStreamReserve(contentLen)
	avail, checkDisk := s.currentFreeDiskBytes()
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, active := s.inFlightWrites[cacheKey]
	if !active {
		return false, 0, "BYPASS-UNRESERVED"
	}
	nextTotal := s.inFlightTmpBytes - prev + reserve
	if nextTotal > MaxInFlightTmpBytes {
		return false, 0, "BYPASS-TMP-CAP"
	}
	if checkDisk && avail-nextTotal < s.opts.MinFreeBytes {
		return false, 0, "BYPASS-LOW-DISK"
	}
	s.inFlightWrites[cacheKey] = reserve
	s.inFlightTmpBytes = nextTotal
	return true, reserve, ""
}

func (s *Store) ClaimStreamWrite(cacheKey string, contentLen int64) (claimed bool, reserve int64, bypassReason string) {
	if contentLen > MaxStreamCacheFileBytes {
		return false, 0, "BYPASS-LARGE"
	}
	reserve = initialStreamReserve(contentLen)
	avail, checkDisk := s.currentFreeDiskBytes()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, active := s.inFlightWrites[cacheKey]; active {
		return false, 0, "BYPASS-CONCURRENT"
	}
	nextTotal := s.inFlightTmpBytes + reserve
	if nextTotal > MaxInFlightTmpBytes {
		return false, 0, "BYPASS-TMP-CAP"
	}
	if checkDisk && avail-nextTotal < s.opts.MinFreeBytes {
		return false, 0, "BYPASS-LOW-DISK"
	}
	s.inFlightWrites[cacheKey] = reserve
	s.inFlightTmpBytes = nextTotal
	return true, reserve, ""
}

func (s *Store) ExtendStreamWrite(cacheKey string, neededTotal int64) (ok bool, newReserve int64) {
	if neededTotal > MaxStreamCacheFileBytes {
		return false, 0
	}
	step := UnknownStreamReserveBytes
	target := ((neededTotal + step - 1) / step) * step
	if target > MaxStreamCacheFileBytes {
		target = MaxStreamCacheFileBytes
	}
	avail, checkDisk := s.currentFreeDiskBytes()
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, active := s.inFlightWrites[cacheKey]
	if !active {
		return false, 0
	}
	if target <= cur {
		return true, cur
	}
	nextTotal := s.inFlightTmpBytes - cur + target
	if nextTotal > MaxInFlightTmpBytes {
		return false, cur
	}
	if checkDisk && avail-nextTotal < s.opts.MinFreeBytes {
		return false, cur
	}
	s.inFlightWrites[cacheKey] = target
	s.inFlightTmpBytes = nextTotal
	return true, target
}

func (s *Store) ReleaseStreamWrite(cacheKey string, reserve int64) {
	s.mu.Lock()
	if recorded, ok := s.inFlightWrites[cacheKey]; ok {
		delete(s.inFlightWrites, cacheKey)
		s.inFlightTmpBytes -= recorded
		if s.inFlightTmpBytes < 0 {
			s.inFlightTmpBytes = 0
		}
	}
	s.mu.Unlock()
}

func (s *Store) ServeCachedStreamOrRange(w http.ResponseWriter, r *http.Request, req providers.StreamRequest) {
	dataPath, meta, fresh, _ := s.ReadFreshOrStale(req.CacheKey)
	pwOpts, isPrewarm := PrewarmOptionsFromContext(r.Context())
	if isPrewarm {
		if fresh {
			switch s.evaluatePrewarmFreshItem(r.Context(), pwOpts, dataPath, meta, req.UpstreamURL, req.FullRepo, nil, req.TTL, req.Immutable) {
			case prewarmActionKeepFresh:
				w.Header().Set("X-Prewarm-Action", "FRESH")
				s.SetCacheStatusHeaders(w.Header(), "HIT")
				w.WriteHeader(http.StatusNoContent)
				return
			case prewarmActionRenewed:
				w.Header().Set("X-Prewarm-Action", "RENEWED")
				s.SetCacheStatusHeaders(w.Header(), "HIT")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		} else {
			if req.SkipDiskCache {
				w.Header().Set("X-Prewarm-Action", "SKIPPED-BYPASS")
				s.SetCacheStatusHeaders(w.Header(), "BYPASS-NIGHTLY")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if !s.canPrewarmNewStreamAsset(req.CacheKey, req.TierOverride) {
				w.Header().Set("X-Prewarm-Action", "SKIPPED-BUDGET")
				s.SetCacheStatusHeaders(w.Header(), "BYPASS-PREWARM-BUDGET")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	} else if fresh {
		s.ServeLocalFile(w, r, dataPath, meta, "HIT")
		return
	}

	rangeHeader := r.Header.Get("Range")
	if !isPrewarm && (r.Method == http.MethodHead || rangeHeader != "") {
		s.streamRangePassthrough(w, r, req.UpstreamURL, req.FullRepo, rangeHeader)
		if !req.SkipDiskCache && (s.opts.EnableRangeWarm || r.Header.Get("X-Warm-Cache") == "1" || r.Header.Get("X-OPL-Warm") == "1" || r.URL.Query().Get("warm") == "1") {
			s.triggerBackgroundStreamWarm(r.Context(), dataPath, req)
		}
		return
	}

	streamCtx, touchIdle, stopIdle := s.openStreamIdleWatchdog(r.Context())
	defer stopIdle()
	resp, err := s.OpenUpstream(streamCtx, req.UpstreamURL, req.FullRepo, "", nil)
	if err != nil {
		providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		status := http.StatusBadGateway
		if resp.StatusCode == http.StatusNotFound {
			status = http.StatusNotFound
		}
		providers.WriteJSONError(w, status, "upstream_status", fmt.Sprintf("upstream returned %d", resp.StatusCode))
		return
	}

	contentLen := resp.ContentLength
	var tmp *os.File
	var tmpPath string
	cacheHeader := "MISS"
	claimed := false
	var reserved int64

	if req.SkipDiskCache {
		cacheHeader = "BYPASS-NIGHTLY"
	} else {
		var reason string
		claimed, reserved, reason = s.ClaimStreamWrite(req.CacheKey, contentLen)
		if !claimed {
			cacheHeader = reason
		} else {
			if err := os.MkdirAll(filepath.Dir(dataPath), 0o750); err == nil {
				if f, terr := os.CreateTemp(filepath.Dir(dataPath), ".tmp-*"); terr == nil {
					tmp = f
					tmpPath = f.Name()
				}
			}
			if tmp == nil {
				s.ReleaseStreamWrite(req.CacheKey, reserved)
				claimed = false
				cacheHeader = "BYPASS-IO"
			}
		}
	}
	if isPrewarm && !claimed {
		w.Header().Set("X-Prewarm-Action", "SKIPPED-BYPASS")
		s.SetCacheStatusHeaders(w.Header(), cacheHeader)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if isPrewarm {
		w.Header().Set("X-Prewarm-Action", "FETCHED")
	}

	cleanupTmp := true
	defer func() {
		if claimed {
			s.ReleaseStreamWrite(req.CacheKey, reserved)
		}
		if tmp != nil && cleanupTmp {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	if d := resp.Header.Get("Docker-Content-Digest"); d != "" {
		w.Header().Set("Docker-Content-Digest", d)
	}
	if contentLen >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(contentLen, 10))
	}
	w.Header().Set("Accept-Ranges", "bytes")
	s.SetCacheStatusHeaders(w.Header(), cacheHeader)
	w.WriteHeader(http.StatusOK)

	bufPtr := guardrails.CopyBufPool.Get().(*[]byte)
	defer guardrails.CopyBufPool.Put(bufPtr)
	buf := *bufPtr

	hasher := sha256.New()
	var written int64
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			touchIdle()
			chunk := buf[:n]
			if _, werr := w.Write(chunk); werr != nil {
				return
			}
			if tmp != nil {
				if written+int64(n) > MaxStreamCacheFileBytes {
					_ = tmp.Close()
					_ = os.Remove(tmpPath)
					tmp = nil
				} else if written+int64(n) > reserved {
					if ok, newRes := s.ExtendStreamWrite(req.CacheKey, written+int64(n)); ok {
						reserved = newRes
					} else {
						_ = tmp.Close()
						_ = os.Remove(tmpPath)
						tmp = nil
					}
				}
				if tmp != nil {
					if _, ferr := tmp.Write(chunk); ferr != nil {
						_ = tmp.Close()
						_ = os.Remove(tmpPath)
						tmp = nil
					}
				}
			}
			if req.ExpectedSHA != "" {
				hasher.Write(chunk)
			}
			written += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return
		}
	}

	if tmp != nil && (contentLen < 0 || written == contentLen) {
		if req.ExpectedSHA == "" || hex.EncodeToString(hasher.Sum(nil)) == req.ExpectedSHA {
			if err := tmp.Close(); err == nil {
				newMeta := providers.EntryMeta{
					ContentType:         resp.Header.Get("Content-Type"),
					DockerContentDigest: resp.Header.Get("Docker-Content-Digest"),
					ETag:                strings.TrimSpace(resp.Header.Get("ETag")),
					Tier:                s.ClassifyCacheTierForConfig(s.CurrentConfig(), req.CacheKey, written, req.TierOverride),
					CachedAt:            time.Now().Unix(),
					TTLSeconds:          int64(req.TTL.Seconds()),
					Immutable:           req.Immutable,
					ExpireImmutable:     req.ExpireImmutable,
					Size:                written,
				}
				if s.CommitCacheFile(dataPath, tmpPath, newMeta) == nil {
					cleanupTmp = false
				}
			}
		}
	}
}

func (s *Store) streamRangePassthrough(w http.ResponseWriter, r *http.Request, upstreamURL, fullRepo, rangeHeader string) {
	targetURL := upstreamURL
	usedCachedRedirect := false
	reqMethod := r.Method
	client := s.UpstreamClient(r.Context())
	if fullRepo == "" && client == s.client {
		resolved := s.resolveCDNLocation(r.Context(), reqMethod, upstreamURL)
		if resolved != upstreamURL {
			targetURL = resolved
			usedCachedRedirect = true
		}
	}

	req, err := http.NewRequestWithContext(r.Context(), reqMethod, targetURL, nil)
	if err != nil {
		providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
		return
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	if fullRepo != "" {
		tok, terr := s.acquireGHCRToken(r.Context(), s.ghcrBaseURLForToken(), fullRepo)
		if terr != nil {
			providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", terr.Error())
			return
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := client.Do(req)
	if (err != nil || (resp != nil && (resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound))) && usedCachedRedirect {
		if resp != nil {
			resp.Body.Close()
		}
		s.mu.Lock()
		delete(s.redirects, reqMethod+" "+upstreamURL)
		s.mu.Unlock()
		req, err = http.NewRequestWithContext(r.Context(), reqMethod, upstreamURL, nil)
		if err != nil {
			providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
			return
		}
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		resp, err = client.Do(req)
	}
	if err != nil {
		providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
		return
	}
	defer resp.Body.Close()

	for _, h := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	s.SetCacheStatusHeaders(w.Header(), "BYPASS-RANGE")
	w.WriteHeader(resp.StatusCode)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, resp.Body)
	}
}

func (s *Store) triggerBackgroundStreamWarm(requestCtx context.Context, dataPath string, req providers.StreamRequest) {
	if _, _, fresh, _ := s.ReadFreshOrStale(req.CacheKey); fresh {
		return
	}
	if !s.PreReserveStreamWarm(req.CacheKey) {
		return
	}
	select {
	case s.bgWarmSem <- struct{}{}:
	default:
		s.ReleaseStreamWrite(req.CacheKey, 0)
		return
	}
	client := s.UpstreamClient(requestCtx)
	submitted := s.SubmitBackground(func(bg context.Context) {
		defer func() { <-s.bgWarmSem }()
		reserved := int64(0)
		defer func() { s.ReleaseStreamWrite(req.CacheKey, reserved) }()

		ctx, touchIdle, stopIdle := s.openStreamIdleWatchdog(bg)
		defer stopIdle()
		if client != s.client {
			ctx = s.WithUpstreamClient(ctx, client)
		}
		if _, _, fresh, _ := s.ReadFreshOrStale(req.CacheKey); fresh {
			return
		}
		resp, err := s.OpenUpstream(ctx, req.UpstreamURL, req.FullRepo, "", nil)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return
		}
		contentLen := resp.ContentLength
		claimed, upgraded, _ := s.UpgradeReservedStreamWrite(req.CacheKey, contentLen)
		if !claimed {
			return
		}
		reserved = upgraded
		if err := os.MkdirAll(filepath.Dir(dataPath), 0o750); err != nil {
			return
		}
		tmp, err := os.CreateTemp(filepath.Dir(dataPath), ".tmp-*")
		if err != nil {
			return
		}
		tmpPath := tmp.Name()
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = tmp.Close()
				_ = os.Remove(tmpPath)
			}
		}()
		bufPtr := guardrails.CopyBufPool.Get().(*[]byte)
		defer guardrails.CopyBufPool.Put(bufPtr)
		buf := *bufPtr

		hasher := sha256.New()
		var written int64
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				touchIdle()
				if written+int64(n) > MaxStreamCacheFileBytes {
					return
				}
				if written+int64(n) > reserved {
					ok, newRes := s.ExtendStreamWrite(req.CacheKey, written+int64(n))
					if !ok {
						return
					}
					reserved = newRes
				}
				chunk := buf[:n]
				if _, ferr := tmp.Write(chunk); ferr != nil {
					return
				}
				if req.ExpectedSHA != "" {
					hasher.Write(chunk)
				}
				written += int64(n)
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				return
			}
		}
		if contentLen >= 0 && written != contentLen {
			return
		}
		if req.ExpectedSHA != "" && hex.EncodeToString(hasher.Sum(nil)) != req.ExpectedSHA {
			return
		}
		if err := tmp.Close(); err != nil {
			return
		}
		newMeta := providers.EntryMeta{
			ContentType:         resp.Header.Get("Content-Type"),
			DockerContentDigest: resp.Header.Get("Docker-Content-Digest"),
			ETag:                strings.TrimSpace(resp.Header.Get("ETag")),
			Tier:                s.ClassifyCacheTierForConfig(s.CurrentConfig(), req.CacheKey, written, req.TierOverride),
			CachedAt:            time.Now().Unix(),
			TTLSeconds:          int64(req.TTL.Seconds()),
			Immutable:           req.Immutable,
			ExpireImmutable:     req.ExpireImmutable,
			Size:                written,
		}
		if s.CommitCacheFile(dataPath, tmpPath, newMeta) == nil {
			cleanupTmp = false
		}
	})
	if !submitted {
		<-s.bgWarmSem
		s.ReleaseStreamWrite(req.CacheKey, 0)
	}
}

func (s *Store) DiskSnapshot() (totalBytes, hotBytes, heavyBytes int64, files int, avail int64, lowFS bool, byProduct map[string]telemetry.ProductDiskStats) {
	avail, _ = s.freeBytesFn(s.cacheDir)
	s.statsMu.RLock()
	totalBytes = s.cacheBytes
	hotBytes = s.hotBytes
	heavyBytes = s.heavyBytes
	files = s.cachedFiles
	if avail <= 0 {
		avail = s.diskAvailBytes
	}
	lowFS = s.opts.MinFreeBytes > 0 && avail < s.opts.MinFreeBytes
	byProduct = make(map[string]telemetry.ProductDiskStats, len(s.diskByProduct))
	for k, v := range s.diskByProduct {
		byProduct[k] = v
	}
	s.statsMu.RUnlock()
	return
}
