package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/prewarm"
	"opl-mirror/internal/router"
	"opl-mirror/internal/server"
)

func TestServerEndpointsMetricsRateLimitAndHotReload(t *testing.T) {
	blockCh := make(chan struct{})
	enteredCh := make(chan struct{}, 2)

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raw/index.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hello":"world"}`))
		case "/raw/slow.bin":
			enteredCh <- struct{}{}
			<-blockCh
			_, _ = w.Write([]byte("slow-done"))
		case "/v2raw/added.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"reloaded":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutes := func(includeV2Route bool) {
		routes := []config.RouteSpec{
			{
				ID:           "catalog-raw",
				Product:      "catalog",
				Kind:         config.KindRawTree,
				Prefix:       "/catalog/",
				CachePrefix:  "catalog",
				UpstreamBase: up.URL + "/raw",
				ExactPaths:   []string{"index.json", "slow.bin"},
			},
		}
		if includeV2Route {
			routes = append(routes, config.RouteSpec{
				ID:           "added-raw",
				Product:      "extra",
				Kind:         config.KindRawTree,
				Prefix:       "/extra/",
				CachePrefix:  "extra",
				UpstreamBase: up.URL + "/v2raw",
				ExactPaths:   []string{"added.json"},
			})
		}
		raw, err := json.Marshal(config.File{
			Schema: config.SchemaV2,
			Routes: routes,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(routesPath, raw, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	writeRoutes(false)

	cfg, err := config.LoadFile(routesPath)
	if err != nil {
		t.Fatal(err)
	}
	cc, err := config.Compile(cfg, routesPath)
	if err != nil {
		t.Fatal(err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   8 * 1024 * 1024,
		HeavyMaxBytes: 16 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	rt := router.New(st)
	coord := prewarm.NewCoordinator(st, rt, prewarm.Options{
		Enabled:  false,
		Debounce: 20 * time.Millisecond,
		Token:    "tok-123",
	})
	defer coord.Stop()

	srv := server.New(st, rt, coord, server.Options{
		RoutesFile:      routesPath,
		EgressLimitMbps: 0,
		MaxConnsPerIP:   1,
	})

	// 1. Root banner, MISS -> HIT, /healthz & /metrics
	recRoot := httptest.NewRecorder()
	srv.ServeHTTP(recRoot, httptest.NewRequest(http.MethodGet, "/", nil))
	if recRoot.Code != http.StatusOK {
		t.Fatalf("root status = %d", recRoot.Code)
	}

	for i, wantHdr := range []string{"MISS", "HIT"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/catalog/index.json", nil)
		req.RemoteAddr = "198.51.100.7:12345"
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("X-Cache-Status") != wantHdr {
			t.Fatalf("req #%d want %s, got code=%d hdr=%q", i, wantHdr, rec.Code, rec.Header().Get("X-Cache-Status"))
		}
	}

	recProm := httptest.NewRecorder()
	srv.ServeHTTP(recProm, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(recProm.Body.String(), `opl_mirror_product_requests_total{product="catalog"} 2`) {
		t.Fatalf("expected catalog requests=2 in /metrics:\n%s", recProm.Body.String())
	}

	// 2. Per-IP concurrency guard returns 429 on 2nd concurrent download from same IP
	doneSlow := make(chan struct{})
	go func() {
		defer close(doneSlow)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/catalog/slow.bin", nil)
		req.RemoteAddr = "203.0.113.55:40001"
		srv.ServeHTTP(rec, req)
	}()
	<-enteredCh

	rec429 := httptest.NewRecorder()
	req429 := httptest.NewRequest(http.MethodGet, "/catalog/index.json", nil)
	req429.RemoteAddr = "203.0.113.55:40002"
	srv.ServeHTTP(rec429, req429)
	close(blockCh)
	<-doneSlow

	if rec429.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests, got %d", rec429.Code)
	}

	// 3. Hot reload adds /extra/added.json without restarting server
	writeRoutes(true)
	if err := srv.ReloadRoutesFromFile(); err != nil {
		t.Fatalf("ReloadRoutesFromFile failed: %v", err)
	}
	recExtra := httptest.NewRecorder()
	reqExtra := httptest.NewRequest(http.MethodGet, "/extra/added.json", nil)
	reqExtra.RemoteAddr = "198.51.100.99:50000"
	srv.ServeHTTP(recExtra, reqExtra)
	if recExtra.Code != http.StatusOK || !strings.Contains(recExtra.Body.String(), `"reloaded":true`) {
		t.Fatalf("expected reloaded route 200 OK, got code=%d body=%s", recExtra.Code, recExtra.Body.String())
	}
}
