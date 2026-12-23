package prewarm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/prewarm"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
)

func TestConcurrentWorkerPoolPrewarmChannelPointersRenewalAndDebouncedWebhook(t *testing.T) {
	var rangeProbes atomic.Int32
	var slowGate atomic.Bool

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slowGate.Load() {
			time.Sleep(40 * time.Millisecond)
		}
		switch r.URL.Path {
		case "/raw/version.txt":
			_, _ = w.Write([]byte("version=1.5.0\n"))
		case "/raw/a.json", "/raw/b.json", "/raw/c.json", "/raw/d.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/channels/stable/manifest.json":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schema":  "channels.v1",
				"channel": "stable",
				"android_runtime": map[string]any{
					"release_tag":      "v1.5.0",
					"mirror_base_path": "/releases/v1.5.0",
					"archive_asset":    "Runtime-1.5.0-linux-arm64.tar.zst",
					"manifest_asset":   "Runtime-1.5.0-linux-arm64.tar.zst.json",
				},
			})
		case "/acme/app/releases/download/v1.5.0/Runtime-1.5.0-linux-arm64.tar.zst":
			_, _ = w.Write([]byte("android-runtime-zst-payload"))
		case "/acme/app/releases/download/v1.5.0/Runtime-1.5.0-linux-arm64.tar.zst.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"version":"1.5.0"}`))
		case "/acme/app/releases/download/v1.5.0/App-1.5.0-arm64.dmg":
			payload := []byte("immutable-dmg-v1.5.0-payload")
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.Header.Get("Range") == "bytes=0-0" {
				rangeProbes.Add(1)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[:1])
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	cfg := config.File{
		Schema: config.SchemaV2,
		Prewarm: config.PrewarmConfig{
			Workers: 4,
			Tasks: []config.PrewarmTaskSpec{
				{
					Kind:  "static",
					Paths: []string{"/catalog/a.json", "/catalog/b.json", "/catalog/c.json", "/catalog/d.json"},
				},
				{
					Kind:            "text_version_template",
					SourcePath:      "/catalog/version.txt",
					VersionRegex:    `version=([0-9]+\.[0-9]+\.[0-9]+)`,
					TargetTemplates: []string{"/releases/v${version}/App-${version}-arm64.dmg"},
				},
				{
					Kind:           "channel_manifest",
					Path:           "/channels/stable/manifest.json",
					SnapshotPrefix: "/channels/snapshots/",
				},
			},
		},
		Routes: []config.RouteSpec{
			{
				ID:           "catalog-raw",
				Product:      "catalog",
				Kind:         config.KindRawTree,
				Prefix:       "/catalog/",
				CachePrefix:  "catalog",
				UpstreamBase: up.URL + "/raw",
				ExactPaths:   []string{"version.txt", "a.json", "b.json", "c.json", "d.json"},
			},
			{
				ID:           "channels-route",
				Product:      "channels",
				Kind:         config.KindChannelsAlias,
				Prefix:       "/channels/",
				CachePrefix:  "channels",
				UpstreamBase: up.URL + "/channels",
			},
			{
				ID:           "app-releases",
				Product:      "app",
				Kind:         config.KindGitHubRelease,
				Prefix:       "/releases/",
				CachePrefix:  "app-releases",
				UpstreamBase: up.URL + "/acme/app/releases",
				TagRegex:     `^v[0-9]+\.[0-9]+\.[0-9]+$`,
			},
		},
	}

	cc, err := config.Compile(cfg, "prewarm-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	rt := router.New(st)
	coord := prewarm.NewCoordinator(st, rt, prewarm.Options{
		Enabled:  false,
		Interval: 10 * time.Minute,
		Lead:     24 * time.Hour,
		Debounce: 35 * time.Millisecond,
		Token:    "secret-prewarm-token",
		Workers:  4,
	})
	defer coord.Stop()

	// 1. Initial parallel sweep warms all 9 targets:
	// version.txt + stable/manifest.json + 4 static JSONs + 1 DMG + 2 discovered android_runtime pointers (.tar.zst & .json)
	if err := coord.RunOnce(context.Background(), "manual-init", false); err != nil {
		t.Fatalf("first RunOnce failed: %v", err)
	}
	sum1 := coord.SummarySnapshot()
	if sum1.CheckedTargets != 9 || sum1.WarmedFiles != 9 || sum1.FailedTargets != 0 {
		t.Fatalf("unexpected summary after initial warm: %+v", sum1)
	}
	if _, _, fresh, _ := st.ReadFreshOrStale(filepath.Join("app-releases", "v1.5.0", "Runtime-1.5.0-linux-arm64.tar.zst")); !fresh {
		t.Fatal("expected structured mirror_base_path + archive_asset (.tar.zst) to be proactively warmed")
	}

	// 2. Second sweep sees all 9 targets fresh
	if err := coord.RunOnce(context.Background(), "manual-second", false); err != nil {
		t.Fatalf("second RunOnce failed: %v", err)
	}
	sum2 := coord.SummarySnapshot()
	if sum2.FreshFiles != 9 || sum2.WarmedFiles != 0 {
		t.Fatalf("expected 9 fresh files on second sweep, got %+v", sum2)
	}

	// 3. Age immutable DMG near expiry -> proactive renewal renews timestamp without re-downloading full payload
	dmgRel := filepath.Join("app-releases", "v1.5.0", "App-1.5.0-arm64.dmg")
	dmgMetaPath := filepath.Join(st.CacheDir(), dmgRel+".meta.json")
	nearExpiryMeta, _ := json.Marshal(providers.EntryMeta{
		ContentType: "application/octet-stream",
		Tier:        "heavy",
		CachedAt:    time.Now().Add(-6*24*time.Hour - 12*time.Hour).Unix(),
		TTLSeconds:  int64((7 * 24 * time.Hour).Seconds()),
		Immutable:   true,
		Size:        int64(len("immutable-dmg-v1.5.0-payload")),
	})
	if err := os.WriteFile(dmgMetaPath, nearExpiryMeta, 0o640); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-20 * time.Minute)
	_ = os.Chtimes(dmgMetaPath, past, past)

	if err := coord.RunOnce(context.Background(), "renewal-check", false); err != nil {
		t.Fatalf("renewal RunOnce failed: %v", err)
	}
	sum3 := coord.SummarySnapshot()
	if sum3.RenewedFiles < 1 {
		t.Fatalf("expected immutable DMG to be renewed in-place, got %+v", sum3)
	}

	// 4. Webhook auth + debounce coalescing (5 rapid POSTs -> 1 coalesced sweep)
	reqUnauth := httptest.NewRequest(http.MethodPost, "/_/prewarm", strings.NewReader(`{}`))
	recUnauth := httptest.NewRecorder()
	coord.HandleWebhook(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got %d", recUnauth.Code)
	}

	runsBefore := coord.SummarySnapshot().RunsTotal
	slowGate.Store(true)
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/_/prewarm", strings.NewReader(`{"repo":"acme/app"}`))
		req.Header.Set("Authorization", "Bearer secret-prewarm-token")
		rec := httptest.NewRecorder()
		coord.HandleWebhook(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("webhook #%d expected 202 Accepted, got %d", i, rec.Code)
		}
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coord.WaitIdle(waitCtx); err != nil {
		t.Fatalf("WaitIdle timed out: %v", err)
	}
	sumAfter := coord.SummarySnapshot()
	if sumAfter.AsyncTriggers != 5 {
		t.Fatalf("expected 5 async triggers recorded, got %d", sumAfter.AsyncTriggers)
	}
	if sumAfter.RunsTotal-runsBefore != 1 {
		t.Fatalf("expected 5 rapid triggers to coalesce into 1 sweep, ran %d sweeps", sumAfter.RunsTotal-runsBefore)
	}

	// 5. Regression (SM-014): EnqueueAsync during active RunOnce drains rerunPending in background without deadlocking WaitIdle,
	// and WaitIdle / RunOnce respect context cancellation cleanly without leaking waiters.
	inRunOnce := make(chan struct{})
	releaseRunOnce := make(chan struct{})
	var blockOnce atomic.Bool
	blockOnce.Store(true)

	gateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockOnce.CompareAndSwap(true, false) {
			close(inRunOnce)
			<-releaseRunOnce
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer gateSrv.Close()

	gateCfg := config.File{
		Schema: config.SchemaV2,
		Prewarm: config.PrewarmConfig{
			Workers: 1,
			Tasks:   []config.PrewarmTaskSpec{{Kind: "static", Paths: []string{"/gate/item.json"}}},
		},
		Routes: []config.RouteSpec{{
			ID:           "gate-raw",
			Product:      "gate",
			Kind:         config.KindRawTree,
			Prefix:       "/gate/",
			CachePrefix:  "gate",
			UpstreamBase: gateSrv.URL,
			ExactPaths:   []string{"item.json"},
		}},
	}
	gateCC, err := config.Compile(gateCfg, "gate-test")
	if err != nil {
		t.Fatalf("Compile gateCfg failed: %v", err)
	}
	gateStore, err := cache.NewStore(t.TempDir(), cache.Options{HotMaxBytes: 4 * 1024 * 1024, HeavyMaxBytes: 4 * 1024 * 1024}, gateCC)
	if err != nil {
		t.Fatalf("NewStore gateStore failed: %v", err)
	}
	defer gateStore.Close()

	gateCoord := prewarm.NewCoordinator(gateStore, router.New(gateStore), prewarm.Options{
		Enabled:  false,
		Debounce: 15 * time.Millisecond,
		Workers:  1,
	})
	defer gateCoord.Stop()

	runOnceDone := make(chan error, 1)
	go func() {
		runOnceDone <- gateCoord.RunOnce(context.Background(), "sync-caller", false)
	}()
	<-inRunOnce

	queued, activeNow, _ := gateCoord.EnqueueAsync("webhook-during-runonce")
	if !queued || !activeNow {
		t.Fatalf("expected EnqueueAsync during RunOnce to report queued=true, active=true; got queued=%v active=%v", queued, activeNow)
	}

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := gateCoord.WaitIdle(shortCtx); err == nil {
		t.Fatal("expected WaitIdle with short timeout during active RunOnce to return context deadline error")
	}
	shortRunCtx, shortRunCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortRunCancel()
	if err := gateCoord.RunOnce(shortRunCtx, "cancelled-caller", false); err == nil {
		t.Fatal("expected RunOnce with short timeout during active cycle to return context deadline error")
	}

	close(releaseRunOnce)
	if err := <-runOnceDone; err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer drainCancel()
	if err := gateCoord.WaitIdle(drainCtx); err != nil {
		t.Fatalf("WaitIdle deadlocked after RunOnce + EnqueueAsync: %v", err)
	}
	gateSum := gateCoord.SummarySnapshot()
	if gateSum.RunsTotal != 2 {
		t.Fatalf("expected RunOnce (1) + drained rerunPending (1) = 2 total runs, got %d", gateSum.RunsTotal)
	}
	if gateSum.LastTriggerSource != "webhook-during-runonce" {
		t.Fatalf("expected last trigger source webhook-during-runonce, got %q", gateSum.LastTriggerSource)
	}
}

func TestPrewarmTransient502RetryAndErrorDetailCapture(t *testing.T) {
	var flakyCalls atomic.Int32
	var hardFailCalls atomic.Int32
	var notFoundCalls atomic.Int32

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/flaky.json":
			if flakyCalls.Add(1) <= 2 {
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte("upstream reset"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/always-502.json":
			hardFailCalls.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("edge origin timeout"))
		case "/missing.json":
			notFoundCalls.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	makeCoord := func(t *testing.T, staticPath string) (*prewarm.Coordinator, func()) {
		t.Helper()
		cfg := config.File{
			Schema: config.SchemaV2,
			Prewarm: config.PrewarmConfig{
				Workers: 1,
				Tasks:   []config.PrewarmTaskSpec{{Kind: "static", Paths: []string{staticPath}}},
			},
			Routes: []config.RouteSpec{{
				ID:           "retry-raw",
				Product:      "retry",
				Kind:         config.KindRawTree,
				Prefix:       "/raw/",
				CachePrefix:  "raw",
				UpstreamBase: up.URL,
				ExactPaths:   []string{"flaky.json", "always-502.json", "missing.json"},
			}},
		}
		cc, err := config.Compile(cfg, "retry-test")
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		st, err := cache.NewStore(t.TempDir(), cache.Options{HotMaxBytes: 4 * 1024 * 1024}, cc)
		if err != nil {
			t.Fatalf("NewStore failed: %v", err)
		}
		coord := prewarm.NewCoordinator(st, router.New(st), prewarm.Options{
			Enabled:        false,
			Workers:        1,
			MaxRetries:     2,
			RetryBaseDelay: 10 * time.Millisecond,
		})
		return coord, func() {
			coord.Stop()
			st.Close()
		}
	}

	c1, cleanup1 := makeCoord(t, "/raw/flaky.json")
	defer cleanup1()
	if err := c1.RunOnce(context.Background(), "flaky-test", false); err != nil {
		t.Fatalf("expected transient 502 to recover via retry, got err=%v", err)
	}
	if sum := c1.SummarySnapshot(); sum.FailedTargets != 0 || flakyCalls.Load() != 3 {
		t.Fatalf("expected 3 attempts and 0 failures for flaky target, got calls=%d sum=%+v", flakyCalls.Load(), sum)
	}

	c2, cleanup2 := makeCoord(t, "/raw/always-502.json")
	defer cleanup2()
	if err := c2.RunOnce(context.Background(), "hard-fail-test", false); err == nil {
		t.Fatal("expected persistent 502 to fail after retries")
	}
	sum2 := c2.SummarySnapshot()
	if hardFailCalls.Load() != 3 || sum2.FailedTargets != 1 {
		t.Fatalf("expected 3 attempts and 1 failure for always-502, got calls=%d sum=%+v", hardFailCalls.Load(), sum2)
	}
	if !strings.Contains(sum2.LastError, "upstream status 502") {
		t.Fatalf("expected LastError to capture JSON error detail, got %q", sum2.LastError)
	}

	c3, cleanup3 := makeCoord(t, "/raw/missing.json")
	defer cleanup3()
	if err := c3.RunOnce(context.Background(), "not-found-test", false); err == nil {
		t.Fatal("expected 404 target to fail")
	}
	if notFoundCalls.Load() != 1 {
		t.Fatalf("expected 404 not to be retried, got calls=%d", notFoundCalls.Load())
	}
}
