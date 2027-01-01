package router_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/router"
)

func TestServeChannelsRouteUpstreamValidatesExpectedSchema(t *testing.T) {
	var mode atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch mode.Load() {
		case 0:
			_, _ = w.Write([]byte(`{"schema":"wrong.v0","channel":"stable"}`))
		case 1:
			_, _ = w.Write([]byte(`{not-json`))
		default:
			_, _ = w.Write([]byte(`{"schema":"channels.v1","channel":"stable"}`))
		}
	}))
	defer up.Close()

	cfg := config.File{
		Schema: config.SchemaV2,
		Routes: []config.RouteSpec{
			{
				ID:             "channels",
				Product:        "channels",
				Kind:           config.KindChannelsAlias,
				Prefix:         "/channels/",
				CachePrefix:    "channels",
				UpstreamBase:   up.URL,
				ExpectedSchema: "channels.v1",
			},
		},
	}
	cc, err := config.Compile(cfg, "test")
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	cacheDir := t.TempDir()
	st, err := cache.NewStore(cacheDir, cache.Options{}, cc)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()
	rt := router.New(st)

	for _, tc := range []struct {
		name string
		mode int32
	}{
		{"wrong-schema", 0},
		{"malformed-json", 1},
	} {
		mode.Store(tc.mode)
		req := httptest.NewRequest(http.MethodGet, "/channels/stable/manifest.json", nil)
		rec := httptest.NewRecorder()
		rt.ServeRoute(cc, rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("%s: expected 502, got %d body=%s", tc.name, rec.Code, rec.Body.String())
		}
		var errDoc map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &errDoc); err != nil {
			t.Fatalf("%s: invalid error json: %v", tc.name, err)
		}
		if errDoc["error"] != "invalid_channel_schema" {
			t.Fatalf("%s: expected error=invalid_channel_schema, got %v", tc.name, errDoc)
		}
		if _, err := os.Stat(filepath.Join(cacheDir, "channels", "stable", "manifest.json")); !os.IsNotExist(err) {
			t.Fatalf("%s: bad upstream response must not be cached", tc.name)
		}
	}

	mode.Store(2)
	req := httptest.NewRequest(http.MethodGet, "/channels/stable/manifest.json", nil)
	rec := httptest.NewRecorder()
	rt.ServeRoute(cc, rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid schema: expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(cacheDir, "channels", "stable", "manifest.json")); err != nil {
		t.Fatalf("valid schema: expected cached manifest, stat err=%v", err)
	}
}
