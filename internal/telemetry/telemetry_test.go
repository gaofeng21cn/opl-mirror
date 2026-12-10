package telemetry

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type mockRFWriter struct {
	hdr    http.Header
	code   int
	usedRF bool
	buf    bytes.Buffer
}

func (m *mockRFWriter) Header() http.Header { return m.hdr }
func (m *mockRFWriter) WriteHeader(c int)   { m.code = c }
func (m *mockRFWriter) Write(p []byte) (int, error) {
	return m.buf.Write(p)
}
func (m *mockRFWriter) ReadFrom(r io.Reader) (int64, error) {
	m.usedRF = true
	return m.buf.ReadFrom(r)
}

func TestHealthzAndPrometheusExporter(t *testing.T) {
	snap := HealthSnapshot{
		StartedAt:       time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC),
		UptimeSeconds:   360,
		RoutesSource:    "routes.json",
		RouteCount:      5,
		CacheBytes:      10240,
		MaxBytes:        1048576,
		HotBytes:        2048,
		HotMaxBytes:     524288,
		HeavyBytes:      8192,
		HeavyMaxBytes:   524288,
		CachedFiles:     3,
		DiskAvailBytes:  9999999,
		MinFreeBytes:    1000000,
		SWREnabled:      true,
		WarmOnRange:     true,
		KeepVersions:    2,
		EgressLimitMbps: 140,
		MaxConnsPerIP:   8,
		Prewarm: PrewarmSummary{
			Enabled:               true,
			Workers:               4,
			GitHubTokenConfigured: true,
			GitHubAuthStatus:      "ok",
			GitHubRateLimit:       5000,
			GitHubRateRemaining:   4988,
			RunsTotal:             7,
			LastDurationMs:        4299,
		},
		Products: map[string]ProductHealthStats{
			"desktop": {
				Routes:        []string{"desktop-releases"},
				CachedFiles:   2,
				CacheBytes:    8192,
				RequestsTotal: 15,
				CacheHits:     14,
				CacheMisses:   1,
				BytesServed:   122880,
			},
		},
	}

	hzRec := httptest.NewRecorder()
	WriteHealthzJSON(hzRec, snap)
	if hzRec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d", hzRec.Code)
	}
	var parsed map[string]any
	if err := json.Unmarshal(hzRec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid healthz JSON: %v", err)
	}
	if parsed["status"] != "ok" || int(parsed["route_count"].(float64)) != 5 {
		t.Fatalf("unexpected healthz payload: %v", parsed)
	}

	promRec := httptest.NewRecorder()
	WritePrometheusMetrics(promRec, snap)
	body := promRec.Body.String()
	for _, want := range []string{
		"opl_mirror_up 1",
		`opl_mirror_tier_bytes{tier="hot"} 2048`,
		`opl_mirror_tier_bytes{tier="heavy"} 8192`,
		"opl_mirror_prewarm_workers 4",
		"opl_mirror_prewarm_last_duration_seconds 4.299",
		"opl_mirror_github_token_configured 1",
		"opl_mirror_github_rate_remaining 4988",
		`opl_mirror_product_cache_results_total{product="desktop",result="hit"} 14`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("prometheus output missing %q:\n%s", want, body)
		}
	}
}

func TestMetricsResponseWriterReadFromAndCounters(t *testing.T) {
	var cnt ProductCounters
	rf := &mockRFWriter{hdr: make(http.Header)}
	mw := &MetricsResponseWriter{W: rf, Counters: &cnt}
	mw.Header().Set("X-Cache-Status", "HIT")

	data := []byte("zero-copy-sendfile-payload")
	n, err := io.Copy(mw, struct{ io.Reader }{bytes.NewReader(data)})
	if err != nil || n != int64(len(data)) {
		t.Fatalf("io.Copy failed: n=%d err=%v", n, err)
	}
	if !rf.usedRF {
		t.Fatal("expected MetricsResponseWriter.ReadFrom to delegate to underlying io.ReaderFrom")
	}
	if cnt.CacheHits.Load() != 1 || cnt.BytesServed.Load() != int64(len(data)) {
		t.Fatalf("unexpected counters: hits=%d bytes=%d", cnt.CacheHits.Load(), cnt.BytesServed.Load())
	}
}
