package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/guardrails"
	"opl-mirror/internal/prewarm"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
	"opl-mirror/internal/telemetry"
)

type Options struct {
	RoutesFile      string
	Upstreams       config.Upstreams
	EgressLimitMbps int
	MaxConnsPerIP   int
}

type Server struct {
	store           *cache.Store
	router          *router.Router
	coord           *prewarm.Coordinator
	opts            Options
	egressLimiter   *guardrails.EgressRateLimiter
	ipGuard         *guardrails.PerIPConnGuard
	rateLimited429  atomic.Int64
	countersMu      sync.RWMutex
	productCounters map[string]*telemetry.ProductCounters
}

func New(store *cache.Store, rt *router.Router, coord *prewarm.Coordinator, opts Options) *Server {
	s := &Server{
		store:           store,
		router:          rt,
		coord:           coord,
		opts:            opts,
		egressLimiter:   guardrails.NewEgressRateLimiter(opts.EgressLimitMbps),
		ipGuard:         guardrails.NewPerIPConnGuard(opts.MaxConnsPerIP),
		productCounters: make(map[string]*telemetry.ProductCounters),
	}
	s.ensureProductCounters(store.CurrentConfig())
	return s
}

func (s *Server) ensureProductCounters(cc *config.CompiledConfig) {
	if cc == nil {
		return
	}
	s.countersMu.Lock()
	defer s.countersMu.Unlock()
	for _, prod := range cc.Products {
		if _, ok := s.productCounters[prod]; !ok {
			s.productCounters[prod] = &telemetry.ProductCounters{}
		}
	}
}

func (s *Server) countersForProduct(prod string) *telemetry.ProductCounters {
	if prod == "" {
		return nil
	}
	s.countersMu.RLock()
	c, ok := s.productCounters[prod]
	s.countersMu.RUnlock()
	if ok {
		return c
	}
	s.countersMu.Lock()
	defer s.countersMu.Unlock()
	if c, ok = s.productCounters[prod]; ok {
		return c
	}
	c = &telemetry.ProductCounters{}
	s.productCounters[prod] = c
	return c
}

func (s *Server) ReloadRoutesFromFile() error {
	routesPath := strings.TrimSpace(s.opts.RoutesFile)
	if routesPath == "" {
		return errors.New("no external routes file configured for hot reload")
	}
	cfg, err := config.LoadFile(routesPath)
	if err != nil {
		return err
	}
	config.ApplyUpstreams(&cfg, s.opts.Upstreams)
	cc, err := config.Compile(cfg, routesPath)
	if err != nil {
		return err
	}
	s.ensureProductCounters(cc)
	s.store.SetCompiledConfig(cc)
	return nil
}

func (s *Server) HealthSnapshot() telemetry.HealthSnapshot {
	cc := s.store.CurrentConfig()
	opts := s.store.Options()
	totalBytes, hotBytes, heavyBytes, files, avail, lowFS, diskByProd := s.store.DiskSnapshot()

	var pwSummary telemetry.PrewarmSummary
	if s.coord != nil {
		pwSummary = s.coord.SummarySnapshot()
	} else {
		gh := s.store.GitHubAuthTelemetrySnapshot()
		pwSummary = telemetry.PrewarmSummary{
			GitHubTokenConfigured:    gh.Configured,
			GitHubAuthStatus:         gh.Status,
			GitHubAuthFallbacksTotal: gh.FallbacksTotal,
			GitHubLastAuthError:      gh.LastAuthError,
			GitHubRateLimit:          gh.RateLimit,
			GitHubRateRemaining:      gh.RateRemaining,
			GitHubRateResetAt:        gh.RateResetAt,
			GitHubTokenExpiresAt:     gh.TokenExpiresAt,
		}
	}

	products := make(map[string]telemetry.ProductHealthStats)
	if cc != nil {
		for _, prod := range cc.Products {
			ds := diskByProd[prod]
			cnt := s.countersForProduct(prod)
			st := telemetry.ProductHealthStats{
				Routes:      append([]string(nil), cc.ByProd[prod]...),
				CachedFiles: ds.CachedFiles,
				CacheBytes:  ds.CacheBytes,
				HotBytes:    ds.HotBytes,
				HeavyBytes:  ds.HeavyBytes,
			}
			if cnt != nil {
				st.RequestsTotal = cnt.RequestsTotal.Load()
				st.CacheHits = cnt.CacheHits.Load()
				st.CacheMisses = cnt.CacheMisses.Load()
				st.CacheStale = cnt.CacheStale.Load()
				st.CacheBypasses = cnt.CacheBypasses.Load()
				st.UpstreamErrors = cnt.UpstreamErrors.Load()
				st.BytesServed = cnt.BytesServed.Load()
			}
			products[prod] = st
		}
	}
	for prod, ds := range diskByProd {
		if _, exists := products[prod]; !exists && (ds.CachedFiles > 0 || ds.CacheBytes > 0) {
			products[prod] = telemetry.ProductHealthStats{
				CachedFiles: ds.CachedFiles,
				CacheBytes:  ds.CacheBytes,
				HotBytes:    ds.HotBytes,
				HeavyBytes:  ds.HeavyBytes,
			}
		}
	}

	routesSource := "embedded"
	routeCount := 0
	if cc != nil {
		if cc.Source != "" {
			routesSource = cc.Source
		}
		routeCount = len(cc.Routes)
	}

	started := s.store.StartedAt()
	return telemetry.HealthSnapshot{
		StartedAt:           started,
		UptimeSeconds:       int64(time.Since(started).Seconds()),
		RoutesSource:        routesSource,
		RouteCount:          routeCount,
		CacheBytes:          totalBytes,
		MaxBytes:            opts.TotalMaxBytes,
		HotBytes:            hotBytes,
		HotMaxBytes:         opts.HotMaxBytes,
		HeavyBytes:          heavyBytes,
		HeavyMaxBytes:       opts.HeavyMaxBytes,
		CachedFiles:         files,
		DiskAvailBytes:      avail,
		MinFreeBytes:        opts.MinFreeBytes,
		WritesPausedLowDisk: lowFS,
		SWREnabled:          opts.EnableSWR,
		WarmOnRange:         opts.EnableRangeWarm,
		KeepVersions:        opts.KeepVersions,
		EgressLimitMbps:     s.opts.EgressLimitMbps,
		MaxConnsPerIP:       s.opts.MaxConnsPerIP,
		RateLimited429:      s.rateLimited429.Load(),
		Prewarm:             pwSummary,
		Products:            products,
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	urlPath := r.URL.Path

	if urlPath == "/_/prewarm" {
		if s.coord == nil {
			providers.WriteJSONError(w, http.StatusServiceUnavailable, "prewarm_disabled", "prewarm coordinator is not enabled")
			return
		}
		s.coord.HandleWebhook(w, r)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		providers.WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "only GET and HEAD are permitted")
		return
	}

	switch urlPath {
	case "/healthz":
		telemetry.WriteHealthzJSON(w, s.HealthSnapshot())
		return
	case "/metrics":
		telemetry.WritePrometheusMetrics(w, s.HealthSnapshot())
		return
	case "/":
		cc := s.store.CurrentConfig()
		if cc != nil && strings.TrimSpace(cc.Site.RootRedirectURL) != "" {
			http.Redirect(w, r, strings.TrimSpace(cc.Site.RootRedirectURL), http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		routeCount := 0
		if cc != nil {
			routeCount = len(cc.Routes)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service": "opl-mirror",
			"status":  "ok",
			"routes":  routeCount,
		})
		return
	}

	if s.ipGuard != nil {
		clientIP := guardrails.ClientIPFromRequest(r)
		release, ok := s.ipGuard.Acquire(clientIP)
		if !ok {
			s.rateLimited429.Add(1)
			w.Header().Set("Retry-After", "3")
			providers.WriteJSONError(w, http.StatusTooManyRequests, "rate_limited", "too many concurrent downloads from client IP")
			return
		}
		defer release()
	}

	cc := s.store.CurrentConfig()
	prod := s.router.MatchProduct(cc, urlPath)
	counters := s.countersForProduct(prod)
	if counters != nil {
		counters.RequestsTotal.Add(1)
	}

	var outWriter http.ResponseWriter = w
	if s.egressLimiter != nil {
		outWriter = &guardrails.ThrottledResponseWriter{
			W:       outWriter,
			Ctx:     r.Context(),
			Limiter: s.egressLimiter,
		}
	}
	if counters != nil {
		outWriter = &telemetry.MetricsResponseWriter{
			W:        outWriter,
			Counters: counters,
		}
	}

	if !s.router.ServeRoute(cc, outWriter, r) {
		providers.WriteJSONError(outWriter, http.StatusNotFound, "not_found", "no matching download route")
	}
}
