package prewarm_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/prewarm"
	"opl-mirror/internal/router"
)

func TestWaitIdleDoesNotReturnDuringDebounceHandoff(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	cfg := config.File{
		Schema: config.SchemaV2,
		Prewarm: config.PrewarmConfig{
			Workers: 1,
			Tasks: []config.PrewarmTaskSpec{
				{Kind: "static", Paths: []string{"/catalog/ping.json"}},
			},
		},
		Routes: []config.RouteSpec{
			{
				ID:           "catalog-raw",
				Product:      "catalog",
				Kind:         config.KindRawTree,
				Prefix:       "/catalog/",
				CachePrefix:  "catalog",
				UpstreamBase: up.URL,
				ExactPaths:   []string{"ping.json"},
			},
		},
	}
	cc, err := config.Compile(cfg, "test")
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{}, cc)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	rt := router.New(st)
	coord := prewarm.NewCoordinator(st, rt, prewarm.Options{
		Debounce: 2 * time.Millisecond,
		Workers:  1,
	})
	defer coord.Stop()

	for i := 0; i < 20; i++ {
		before := hits.Load()
		coord.EnqueueAsync("webhook")
		// Wait around debounce firing edge to catch any queued->active gap.
		time.Sleep(time.Duration(i%4) * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := coord.WaitIdle(ctx); err != nil {
			cancel()
			t.Fatalf("iter %d WaitIdle: %v", i, err)
		}
		cancel()
		st.WaitBackground()
		if hits.Load() <= before {
			t.Fatalf("iter %d WaitIdle returned before debounced prewarm executed (before=%d after=%d)", i, before, hits.Load())
		}
	}
}
