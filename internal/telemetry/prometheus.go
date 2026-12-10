package telemetry

import (
	"bytes"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

func escapePromLabel(val string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(val)
}

func boolGauge(b bool) int {
	if b {
		return 1
	}
	return 0
}

func WritePrometheusMetrics(w http.ResponseWriter, snap HealthSnapshot) {
	var b bytes.Buffer
	b.Grow(4096)

	fmt.Fprintf(&b, "# HELP opl_mirror_up Whether the opl-mirror edge service is healthy.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_up gauge\nopl_mirror_up 1\n")

	fmt.Fprintf(&b, "# HELP opl_mirror_uptime_seconds Process uptime in seconds.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_uptime_seconds counter\nopl_mirror_uptime_seconds %d\n", snap.UptimeSeconds)

	fmt.Fprintf(&b, "# HELP opl_mirror_routes_configured Number of compiled routes currently active.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_routes_configured gauge\nopl_mirror_routes_configured %d\n", snap.RouteCount)

	fmt.Fprintf(&b, "# HELP opl_mirror_bytes Total cached bytes on disk across all tiers.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_bytes gauge\nopl_mirror_bytes %d\n", snap.CacheBytes)

	fmt.Fprintf(&b, "# HELP opl_mirror_max_bytes Configured combined disk cache limit in bytes.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_max_bytes gauge\nopl_mirror_max_bytes %d\n", snap.MaxBytes)

	fmt.Fprintf(&b, "# HELP opl_mirror_tier_bytes Cached bytes on disk broken down by tier.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_tier_bytes gauge\n")
	fmt.Fprintf(&b, "opl_mirror_tier_bytes{tier=\"hot\"} %d\n", snap.HotBytes)
	fmt.Fprintf(&b, "opl_mirror_tier_bytes{tier=\"heavy\"} %d\n", snap.HeavyBytes)

	fmt.Fprintf(&b, "# HELP opl_mirror_tier_max_bytes Configured tier capacity in bytes.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_tier_max_bytes gauge\n")
	fmt.Fprintf(&b, "opl_mirror_tier_max_bytes{tier=\"hot\"} %d\n", snap.HotMaxBytes)
	fmt.Fprintf(&b, "opl_mirror_tier_max_bytes{tier=\"heavy\"} %d\n", snap.HeavyMaxBytes)

	fmt.Fprintf(&b, "# HELP opl_mirror_files Total cached files currently stored on disk.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_files gauge\nopl_mirror_files %d\n", snap.CachedFiles)

	fmt.Fprintf(&b, "# HELP opl_mirror_disk_avail_bytes Host filesystem available bytes.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_disk_avail_bytes gauge\nopl_mirror_disk_avail_bytes %d\n", snap.DiskAvailBytes)

	fmt.Fprintf(&b, "# HELP opl_mirror_writes_paused_low_disk 1 if cache writes are currently bypassed due to low free disk.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_writes_paused_low_disk gauge\nopl_mirror_writes_paused_low_disk %d\n", boolGauge(snap.WritesPausedLowDisk))

	fmt.Fprintf(&b, "# HELP opl_mirror_rate_limited_429_total Total requests rejected by per-IP concurrency guard.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_rate_limited_429_total counter\nopl_mirror_rate_limited_429_total %d\n", snap.RateLimited429)

	pw := snap.Prewarm
	fmt.Fprintf(&b, "# HELP opl_mirror_prewarm_workers Bounded worker concurrency for prewarm cycles.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_prewarm_workers gauge\nopl_mirror_prewarm_workers %d\n", pw.Workers)

	fmt.Fprintf(&b, "# HELP opl_mirror_prewarm_runs_total Total completed prewarm cycles.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_prewarm_runs_total counter\nopl_mirror_prewarm_runs_total %d\n", pw.RunsTotal)

	fmt.Fprintf(&b, "# HELP opl_mirror_prewarm_async_triggers_total Total async webhook triggers received before debounce coalescing.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_prewarm_async_triggers_total counter\nopl_mirror_prewarm_async_triggers_total %d\n", pw.AsyncTriggers)

	fmt.Fprintf(&b, "# HELP opl_mirror_prewarm_last_duration_seconds Duration of the most recent prewarm cycle in seconds.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_prewarm_last_duration_seconds gauge\nopl_mirror_prewarm_last_duration_seconds %.3f\n", float64(pw.LastDurationMs)/1000.0)

	fmt.Fprintf(&b, "# HELP opl_mirror_prewarm_failed_targets Number of failed targets in the most recent prewarm cycle.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_prewarm_failed_targets gauge\nopl_mirror_prewarm_failed_targets %d\n", pw.FailedTargets)

	fmt.Fprintf(&b, "# HELP opl_mirror_github_token_configured 1 if optional read-only GitHub API token is configured.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_github_token_configured gauge\nopl_mirror_github_token_configured %d\n", boolGauge(pw.GitHubTokenConfigured))

	fmt.Fprintf(&b, "# HELP opl_mirror_github_auth_fallbacks_total Total 401 fail-open anonymous retries on GitHub API.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_github_auth_fallbacks_total counter\nopl_mirror_github_auth_fallbacks_total %d\n", pw.GitHubAuthFallbacksTotal)

	fmt.Fprintf(&b, "# HELP opl_mirror_github_rate_limit Observed GitHub API hourly quota limit.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_github_rate_limit gauge\nopl_mirror_github_rate_limit %d\n", pw.GitHubRateLimit)

	fmt.Fprintf(&b, "# HELP opl_mirror_github_rate_remaining Observed GitHub API remaining quota.\n")
	fmt.Fprintf(&b, "# TYPE opl_mirror_github_rate_remaining gauge\nopl_mirror_github_rate_remaining %d\n", pw.GitHubRateRemaining)

	prods := make([]string, 0, len(snap.Products))
	for k := range snap.Products {
		prods = append(prods, k)
	}
	sort.Strings(prods)

	if len(prods) > 0 {
		fmt.Fprintf(&b, "# HELP opl_mirror_product_requests_total Client HTTP requests by product.\n# TYPE opl_mirror_product_requests_total counter\n")
		for _, p := range prods {
			fmt.Fprintf(&b, "opl_mirror_product_requests_total{product=%q} %d\n", escapePromLabel(p), snap.Products[p].RequestsTotal)
		}
		fmt.Fprintf(&b, "# HELP opl_mirror_product_cache_results_total Client cache outcomes by product and result.\n# TYPE opl_mirror_product_cache_results_total counter\n")
		for _, p := range prods {
			st := snap.Products[p]
			lp := escapePromLabel(p)
			fmt.Fprintf(&b, "opl_mirror_product_cache_results_total{product=%q,result=\"hit\"} %d\n", lp, st.CacheHits)
			fmt.Fprintf(&b, "opl_mirror_product_cache_results_total{product=%q,result=\"miss\"} %d\n", lp, st.CacheMisses)
			fmt.Fprintf(&b, "opl_mirror_product_cache_results_total{product=%q,result=\"stale\"} %d\n", lp, st.CacheStale)
			fmt.Fprintf(&b, "opl_mirror_product_cache_results_total{product=%q,result=\"bypass\"} %d\n", lp, st.CacheBypasses)
		}
		fmt.Fprintf(&b, "# HELP opl_mirror_product_upstream_errors_total Upstream 5xx responses by product.\n# TYPE opl_mirror_product_upstream_errors_total counter\n")
		for _, p := range prods {
			fmt.Fprintf(&b, "opl_mirror_product_upstream_errors_total{product=%q} %d\n", escapePromLabel(p), snap.Products[p].UpstreamErrors)
		}
		fmt.Fprintf(&b, "# HELP opl_mirror_product_bytes_served_total Total response payload bytes served by product.\n# TYPE opl_mirror_product_bytes_served_total counter\n")
		for _, p := range prods {
			fmt.Fprintf(&b, "opl_mirror_product_bytes_served_total{product=%q} %d\n", escapePromLabel(p), snap.Products[p].BytesServed)
		}
		fmt.Fprintf(&b, "# HELP opl_mirror_product_cache_bytes On-disk cached bytes by product.\n# TYPE opl_mirror_product_cache_bytes gauge\n")
		for _, p := range prods {
			fmt.Fprintf(&b, "opl_mirror_product_cache_bytes{product=%q} %d\n", escapePromLabel(p), snap.Products[p].CacheBytes)
		}
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b.Bytes())
}
