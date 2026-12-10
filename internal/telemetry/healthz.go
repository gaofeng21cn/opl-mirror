package telemetry

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"opl-mirror/internal/guardrails"
)

type ProductDiskStats struct {
	CachedFiles int   `json:"cached_files"`
	CacheBytes  int64 `json:"cache_bytes"`
	HotBytes    int64 `json:"hot_bytes"`
	HeavyBytes  int64 `json:"heavy_bytes"`
}

type ProductCounters struct {
	RequestsTotal  atomic.Int64
	CacheHits      atomic.Int64
	CacheMisses    atomic.Int64
	CacheStale     atomic.Int64
	CacheBypasses  atomic.Int64
	UpstreamErrors atomic.Int64
	BytesServed    atomic.Int64
}

type ProductHealthStats struct {
	Routes         []string `json:"routes"`
	CachedFiles    int      `json:"cached_files"`
	CacheBytes     int64    `json:"cache_bytes"`
	HotBytes       int64    `json:"hot_bytes"`
	HeavyBytes     int64    `json:"heavy_bytes"`
	RequestsTotal  int64    `json:"requests_total"`
	CacheHits      int64    `json:"cache_hits"`
	CacheMisses    int64    `json:"cache_misses"`
	CacheStale     int64    `json:"cache_stale"`
	CacheBypasses  int64    `json:"cache_bypasses"`
	UpstreamErrors int64    `json:"upstream_errors"`
	BytesServed    int64    `json:"bytes_served"`
}

type GitHubAuthSnapshot struct {
	Configured     bool
	Status         string
	FallbacksTotal int64
	LastAuthError  string
	RateLimit      int
	RateRemaining  int
	RateResetAt    string
	TokenExpiresAt string
}

type PrewarmSummary struct {
	Enabled                  bool   `json:"enabled"`
	Workers                  int    `json:"workers,omitempty"`
	GitHubTokenConfigured    bool   `json:"github_token_configured"`
	GitHubAuthStatus         string `json:"github_auth_status,omitempty"`
	GitHubAuthFallbacksTotal int64  `json:"github_auth_fallbacks_total"`
	GitHubLastAuthError      string `json:"github_last_auth_error,omitempty"`
	GitHubRateLimit          int    `json:"github_rate_limit,omitempty"`
	GitHubRateRemaining      int    `json:"github_rate_remaining"`
	GitHubRateResetAt        string `json:"github_rate_reset_at,omitempty"`
	GitHubTokenExpiresAt     string `json:"github_token_expires_at,omitempty"`
	Active                   bool   `json:"active"`
	Queued                   bool   `json:"queued"`
	IntervalSec              int64  `json:"interval_seconds"`
	LeadSec                  int64  `json:"lead_seconds"`
	DebounceMs               int64  `json:"debounce_ms"`
	RunsTotal                int64  `json:"runs_total"`
	AsyncTriggers            int64  `json:"async_triggers_total"`
	LastTriggerSource        string `json:"last_trigger_source,omitempty"`
	LastRunAt                string `json:"last_run_at,omitempty"`
	LastDurationMs           int64  `json:"last_duration_ms"`
	CheckedTargets           int    `json:"checked_targets"`
	WarmedFiles              int    `json:"warmed_files"`
	RenewedFiles             int    `json:"renewed_files"`
	FreshFiles               int    `json:"fresh_files"`
	SkippedFiles             int    `json:"skipped_files"`
	FailedTargets            int    `json:"failed_targets"`
	BytesFetched             int64  `json:"bytes_fetched"`
	LastError                string `json:"last_error,omitempty"`
}

type HealthSnapshot struct {
	StartedAt           time.Time
	UptimeSeconds       int64
	RoutesSource        string
	RouteCount          int
	CacheBytes          int64
	MaxBytes            int64
	HotBytes            int64
	HotMaxBytes         int64
	HeavyBytes          int64
	HeavyMaxBytes       int64
	CachedFiles         int
	DiskAvailBytes      int64
	MinFreeBytes        int64
	WritesPausedLowDisk bool
	SWREnabled          bool
	WarmOnRange         bool
	KeepVersions        int
	EgressLimitMbps     int
	MaxConnsPerIP       int
	RateLimited429      int64
	Prewarm             PrewarmSummary
	Products            map[string]ProductHealthStats
}

func WriteHealthzJSON(w http.ResponseWriter, snap HealthSnapshot) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":                 "ok",
		"started_at":             snap.StartedAt.Format(time.RFC3339),
		"uptime_seconds":         snap.UptimeSeconds,
		"routes_source":          snap.RoutesSource,
		"route_count":            snap.RouteCount,
		"cache_bytes":            snap.CacheBytes,
		"max_bytes":              snap.MaxBytes,
		"hot_bytes":              snap.HotBytes,
		"hot_max_bytes":          snap.HotMaxBytes,
		"heavy_bytes":            snap.HeavyBytes,
		"heavy_max_bytes":        snap.HeavyMaxBytes,
		"cached_files":           snap.CachedFiles,
		"disk_avail_bytes":       snap.DiskAvailBytes,
		"min_free_bytes":         snap.MinFreeBytes,
		"writes_paused_low_disk": snap.WritesPausedLowDisk,
		"swr_enabled":            snap.SWREnabled,
		"warm_on_range":          snap.WarmOnRange,
		"keep_versions":          snap.KeepVersions,
		"egress_limit_mbps":      snap.EgressLimitMbps,
		"max_conns_per_ip":       snap.MaxConnsPerIP,
		"rate_limited_429":       snap.RateLimited429,
		"prewarm":                snap.Prewarm,
		"products":               snap.Products,
	})
}

type MetricsResponseWriter struct {
	W           http.ResponseWriter
	Counters    *ProductCounters
	wroteHeader bool
	status      int
}

func (mw *MetricsResponseWriter) Header() http.Header {
	return mw.W.Header()
}

func (mw *MetricsResponseWriter) WriteHeader(code int) {
	if !mw.wroteHeader {
		mw.wroteHeader = true
		mw.status = code
		if mw.Counters != nil {
			xCache := mw.W.Header().Get("X-Cache-Status")
			if xCache == "" {
				xCache = mw.W.Header().Get("X-OPL-Cache")
			}
			switch {
			case xCache == "HIT" || xCache == "HIT-LOCAL":
				mw.Counters.CacheHits.Add(1)
			case xCache == "MISS":
				mw.Counters.CacheMisses.Add(1)
			case xCache == "STALE":
				mw.Counters.CacheStale.Add(1)
			case strings.HasPrefix(xCache, "BYPASS"):
				mw.Counters.CacheBypasses.Add(1)
			}
			if code >= 500 {
				mw.Counters.UpstreamErrors.Add(1)
			}
		}
	}
	mw.W.WriteHeader(code)
}

func (mw *MetricsResponseWriter) Write(p []byte) (int, error) {
	if !mw.wroteHeader {
		mw.WriteHeader(http.StatusOK)
	}
	n, err := mw.W.Write(p)
	if mw.Counters != nil && n > 0 {
		mw.Counters.BytesServed.Add(int64(n))
	}
	return n, err
}

func (mw *MetricsResponseWriter) ReadFrom(src io.Reader) (int64, error) {
	if !mw.wroteHeader {
		mw.WriteHeader(http.StatusOK)
	}
	if rf, ok := mw.W.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(src)
		if mw.Counters != nil && n > 0 {
			mw.Counters.BytesServed.Add(n)
		}
		return n, err
	}
	bufPtr := guardrails.CopyBufPool.Get().(*[]byte)
	defer guardrails.CopyBufPool.Put(bufPtr)
	buf := *bufPtr

	var total int64
	for {
		nr, rerr := src.Read(buf)
		if nr > 0 {
			nw, werr := mw.W.Write(buf[:nr])
			if nw > 0 {
				total += int64(nw)
				if mw.Counters != nil {
					mw.Counters.BytesServed.Add(int64(nw))
				}
			}
			if werr != nil {
				return total, werr
			}
			if nr != nw {
				return total, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				return total, nil
			}
			return total, rerr
		}
	}
}

func (mw *MetricsResponseWriter) Flush() {
	if fl, ok := mw.W.(http.Flusher); ok {
		fl.Flush()
	}
}
