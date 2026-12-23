package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

func compileTestCacheConfig(t *testing.T, apiBase string, legacyHeaders bool) *config.CompiledConfig {
	t.Helper()
	httpsExample := config.DefaultHTTPSOrigin("example.org")
	cfg := config.File{
		Schema: config.SchemaV2,
		Site: config.SiteConfig{
			GitHubAPIBase: apiBase,
			LegacyHeaders: &legacyHeaders,
		},
		Routes: []config.RouteSpec{
			{
				ID:                      "desktop-rel",
				Product:                 "desktop",
				Kind:                    config.KindGitHubRelease,
				Prefix:                  "/desktop/releases/",
				CachePrefix:             "desktop-releases",
				UpstreamBase:            httpsExample + "/acme/desktop/releases",
				TagRegex:                `^v[0-9]+\.[0-9]+\.[0-9]+$`,
				CalverMigrationMaxMajor: 25,
			},
		},
	}
	cc, err := config.Compile(cfg, "test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	return cc
}

func TestRAMCacheIndexZeroMetaDiskReadsAndAccelRedirect(t *testing.T) {
	dir := t.TempDir()
	cc := compileTestCacheConfig(t, "", false)
	st, err := NewStore(dir, Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
		EnableSWR:     true,
		KeepVersions:  2,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	body := []byte(`{"version":"1.2.0"}`)
	relKey := filepath.Join("desktop-releases", "latest", "latest-mac.json")
	if err := st.CommitBytes(relKey, body, providers.EntryMeta{
		ContentType: "application/json",
		ETag:        `"etag-120"`,
		Tier:        "hot",
		CachedAt:    time.Now().Unix(),
		TTLSeconds:  300,
		Size:        int64(len(body)),
	}); err != nil {
		t.Fatalf("CommitBytes failed: %v", err)
	}
	st.WaitBackground()

	opsBefore := st.MetaDiskOps()
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, "/desktop/releases/latest/latest-mac.json", nil)
		rec := httptest.NewRecorder()
		dp, meta, fresh, _ := st.ReadFreshOrStale(relKey)
		if !fresh {
			t.Fatal("expected entry to be fresh")
		}
		st.ServeLocalFile(rec, req, dp, meta, "HIT")
		if rec.Code != http.StatusOK {
			t.Fatalf("hit #%d status = %d", i, rec.Code)
		}
		if rec.Header().Get("X-Cache-Status") != "HIT" {
			t.Fatalf("missing X-Cache-Status: HIT")
		}
		if rec.Header().Get("X-OPL-Cache") != "" {
			t.Fatalf("expected X-OPL-Cache omitted when legacy_headers=false")
		}
	}
	if got := st.MetaDiskOps(); got != opsBefore {
		t.Fatalf("expected 0 disk .meta.json reads across 5 RAM index hits, before=%d after=%d", opsBefore, got)
	}

	req304 := httptest.NewRequest(http.MethodGet, "/desktop/releases/latest/latest-mac.json", nil)
	req304.Header.Set("If-None-Match", `"etag-120"`)
	rec304 := httptest.NewRecorder()
	dp, meta, _, _ := st.ReadFreshOrStale(relKey)
	st.ServeLocalFile(rec304, req304, dp, meta, "HIT")
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", rec304.Code)
	}

	st.SetAccelRedirectPrefix("/_internal_cache")
	reqAccel := httptest.NewRequest(http.MethodGet, "/desktop/releases/latest/latest-mac.json", nil)
	recAccel := httptest.NewRecorder()
	st.ServeLocalFile(recAccel, reqAccel, dp, meta, "HIT")
	if got := recAccel.Header().Get("X-Accel-Redirect"); got != "/_internal_cache/desktop-releases/latest/latest-mac.json" {
		t.Fatalf("unexpected X-Accel-Redirect: %q", got)
	}
	if recAccel.Body.Len() != 0 {
		t.Fatalf("expected empty body when X-Accel-Redirect is enabled, got %d bytes", recAccel.Body.Len())
	}
}

func TestVersionPruningWithCalverMigrationAndTwoTierIsolation(t *testing.T) {
	dir := t.TempDir()
	cc := compileTestCacheConfig(t, "", true)
	st, err := NewStore(dir, Options{
		HotMaxBytes:   10 * 1024 * 1024,
		HeavyMaxBytes: 50 * 1024 * 1024,
		KeepVersions:  2,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	versions := []string{"v2026.11.1", "v2026.12.1", "v1.0.0", "v1.1.0"}
	for _, ver := range versions {
		relKey := filepath.Join("desktop-releases", ver, "Acme-arm64.dmg")
		if err := st.CommitBytes(relKey, []byte("dmg-"+ver), providers.EntryMeta{
			ContentType: "application/octet-stream",
			Tier:        "heavy",
			CachedAt:    time.Now().Unix(),
			TTLSeconds:  86400,
			Immutable:   true,
			Size:        int64(len("dmg-" + ver)),
		}); err != nil {
			t.Fatalf("CommitBytes(%s) failed: %v", ver, err)
		}
	}
	st.WaitBackground()
	st.RecountAndEvict()

	for _, wantKept := range []string{"v1.1.0", "v1.0.0"} {
		_, _, fresh, _ := st.ReadFreshOrStale(filepath.Join("desktop-releases", wantKept, "Acme-arm64.dmg"))
		if !fresh {
			t.Errorf("expected version %s to be retained", wantKept)
		}
	}
	for _, wantPruned := range []string{"v2026.11.1", "v2026.12.1"} {
		_, _, fresh, _ := st.ReadFreshOrStale(filepath.Join("desktop-releases", wantPruned, "Acme-arm64.dmg"))
		if fresh {
			t.Errorf("expected legacy CalVer %s to be pruned", wantPruned)
		}
	}
}

func TestGitHubToken401FailOpenFallbackToAnonymous(t *testing.T) {
	var calls atomic.Int32
	mockGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"Bad credentials"}`))
			return
		}
		w.Header().Set("X-RateLimit-Limit", "60")
		w.Header().Set("X-RateLimit-Remaining", "58")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"tag_name": "v2.0.0"})
	}))
	defer mockGH.Close()

	cc := compileTestCacheConfig(t, mockGH.URL, true)
	st, err := NewStore(t.TempDir(), Options{
		HotMaxBytes: 4 * 1024 * 1024,
		GitHubToken: "ghp_expired_test_token",
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	var doc struct {
		TagName string `json:"tag_name"`
	}
	if err := st.FetchSmallJSON(st.BackgroundContext(), mockGH.URL+"/repos/acme/desktop/releases/latest", &doc); err != nil {
		t.Fatalf("FetchSmallJSON should succeed after 401 anonymous fallback: %v", err)
	}
	if doc.TagName != "v2.0.0" {
		t.Fatalf("unexpected tag_name: %q", doc.TagName)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 calls (1 auth 401 + 1 anon 200), got %d", calls.Load())
	}
	snap := st.GitHubAuthTelemetrySnapshot()
	if !snap.Configured || snap.Status != "fallback_anon" || snap.FallbacksTotal != 1 || snap.RateRemaining != 58 {
		t.Fatalf("unexpected GitHub auth snapshot: %+v", snap)
	}
}

func TestVersionPruningIsolatesMultiPlatformReleaseTracks(t *testing.T) {
	dir := t.TempDir()
	httpsExample := config.DefaultHTTPSOrigin("example.org")
	cfg := config.File{
		Schema: config.SchemaV2,
		Routes: []config.RouteSpec{
			{
				ID:           "multi-rel",
				Product:      "multi",
				Kind:         config.KindGitHubRelease,
				Prefix:       "/multi-releases/",
				CachePrefix:  "multi-releases",
				UpstreamBase: httpsExample + "/acme/multi/releases",
				TagRegex:     `^v[0-9]+\.[0-9]+\.[0-9]+$`,
			},
		},
	}
	cc, err := config.Compile(cfg, "multi-track-prune-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := NewStore(dir, Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
		KeepVersions:  2,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	now := time.Now().Unix()
	commit := func(ver, asset string) {
		relKey := filepath.Join("multi-releases", ver, asset)
		body := []byte("payload-" + ver + "-" + asset)
		if err := st.CommitBytes(relKey, body, providers.EntryMeta{
			ContentType: "application/octet-stream",
			Tier:        "heavy",
			CachedAt:    now,
			TTLSeconds:  86400,
			Immutable:   true,
			Size:        int64(len(body)),
		}); err != nil {
			t.Fatalf("CommitBytes(%s) failed: %v", relKey, err)
		}
	}

	commit("v1.1.1", "Acme-macos-arm64.dmg")
	commit("v1.4.1", "acme-1.4.1.apk")
	commit("v1.4.1", "acme_1.4.1_all.ipk")
	commit("v1.4.2", "acme-1.4.2.apk")
	commit("v1.4.2", "acme_1.4.2_all.ipk")
	st.WaitBackground()
	st.RecountAndEvict()

	for _, kept := range []string{
		filepath.Join("multi-releases", "v1.1.1", "Acme-macos-arm64.dmg"),
		filepath.Join("multi-releases", "v1.4.1", "acme-1.4.1.apk"),
		filepath.Join("multi-releases", "v1.4.2", "acme-1.4.2.apk"),
		filepath.Join("multi-releases", "v1.4.1", "acme_1.4.1_all.ipk"),
		filepath.Join("multi-releases", "v1.4.2", "acme_1.4.2_all.ipk"),
	} {
		if _, _, fresh, _ := st.ReadFreshOrStale(kept); !fresh {
			t.Errorf("expected %s to remain cached across platform tracks", kept)
		}
	}

	commit("v1.2.0", "Acme-macos-arm64.dmg")
	commit("v1.3.0", "Acme-macos-arm64.dmg")
	st.WaitBackground()
	st.RecountAndEvict()

	if _, _, fresh, _ := st.ReadFreshOrStale(filepath.Join("multi-releases", "v1.1.1", "Acme-macos-arm64.dmg")); fresh {
		t.Errorf("expected older macOS DMG v1.1.1 to be pruned once v1.2.0 and v1.3.0 exist")
	}
	for _, kept := range []string{
		filepath.Join("multi-releases", "v1.2.0", "Acme-macos-arm64.dmg"),
		filepath.Join("multi-releases", "v1.3.0", "Acme-macos-arm64.dmg"),
		filepath.Join("multi-releases", "v1.4.2", "acme-1.4.2.apk"),
		filepath.Join("multi-releases", "v1.4.2", "acme_1.4.2_all.ipk"),
	} {
		if _, _, fresh, _ := st.ReadFreshOrStale(kept); !fresh {
			t.Errorf("expected %s to be retained", kept)
		}
	}
}

func TestPrewarmAnd304RenewalSyncRouteTTLPolicyAndStreamETag(t *testing.T) {
	var streamGETs atomic.Int32
	var streamHEADs atomic.Int32
	var buf304Hits atomic.Int32

	streamPayload := []byte("chunked-stream-archive-payload")
	const streamETag = `"stream-etag-abc123"`
	const bufETag = `"buf-etag-v1"`

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stream-chunked.tar.gz":
			if r.Method == http.MethodHead {
				streamHEADs.Add(1)
				w.Header().Set("Content-Type", "application/x-gzip")
				w.Header().Set("ETag", streamETag)
				w.WriteHeader(http.StatusOK)
				return
			}
			streamGETs.Add(1)
			w.Header().Set("Content-Type", "application/x-gzip")
			w.Header().Set("ETag", streamETag)
			// Force chunked encoding (unknown Content-Length) so HEAD must match ETag.
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write(streamPayload[:10])
			if fl != nil {
				fl.Flush()
			}
			_, _ = w.Write(streamPayload[10:])
		case "/mutable.json":
			if r.Header.Get("If-None-Match") == bufETag {
				buf304Hits.Add(1)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", bufETag)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	dir := t.TempDir()
	cc := compileTestCacheConfig(t, "", true)
	st, err := NewStore(dir, Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
		KeepVersions:  2,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	// 1. Stale TTL policy (120s) on a freshly cached immutable item is synced in-place to 30d without advancing CachedAt or refetching.
	oldKey := filepath.Join("archive", "deadbeef.tar.gz")
	origCachedAt := time.Now().Add(-30 * time.Second).Unix()
	if err := st.CommitBytes(oldKey, []byte("archive-bytes"), providers.EntryMeta{
		ContentType: "application/x-gzip",
		Tier:        "hot",
		CachedAt:    origCachedAt,
		TTLSeconds:  120,
		Immutable:   true,
		Size:        int64(len("archive-bytes")),
	}); err != nil {
		t.Fatalf("CommitBytes failed: %v", err)
	}
	oldDataPath := filepath.Join(dir, oldKey)
	origMod := time.Now().Add(-15 * time.Minute).Truncate(time.Second)
	if err := os.Chtimes(oldDataPath, origMod, origMod); err != nil {
		t.Fatal(err)
	}
	pwReq := httptest.NewRequest(http.MethodGet, "/archive/deadbeef.tar.gz", nil).WithContext(
		WithPrewarmOptions(context.Background(), PrewarmReqOpts{Lead: 24 * time.Hour}),
	)
	pwRec := httptest.NewRecorder()
	st.ServeCachedStreamOrRange(pwRec, pwReq, providers.StreamRequest{
		CacheKey:    oldKey,
		UpstreamURL: up.URL + "/stream-chunked.tar.gz",
		TTL:         30 * 24 * time.Hour,
		Immutable:   true,
	})
	if pwRec.Header().Get("X-Prewarm-Action") != "RENEWED" {
		t.Fatalf("expected X-Prewarm-Action=RENEWED for in-place policy sync, got %q", pwRec.Header().Get("X-Prewarm-Action"))
	}
	if streamGETs.Load() != 0 || streamHEADs.Load() != 0 {
		t.Fatalf("expected zero upstream calls during in-place policy sync, got GET=%d HEAD=%d", streamGETs.Load(), streamHEADs.Load())
	}
	_, syncedMeta, fresh, _ := st.ReadFreshOrStale(oldKey)
	if !fresh || syncedMeta.TTLSeconds != 2592000 || syncedMeta.CachedAt != origCachedAt {
		t.Fatalf("unexpected synced meta: fresh=%v meta=%+v origCachedAt=%d", fresh, syncedMeta, origCachedAt)
	}
	if info, serr := os.Stat(oldDataPath); serr != nil || !info.ModTime().Equal(origMod) {
		t.Fatalf("expected data file mtime preserved (%v), got %v err=%v", origMod, info.ModTime(), serr)
	}

	// 2. Chunked stream persists ETag on write and renews via 0-byte HEAD when nearing expiry.
	streamKey := filepath.Join("archive", "chunked.tar.gz")
	getReq := httptest.NewRequest(http.MethodGet, "/archive/chunked.tar.gz", nil)
	getRec := httptest.NewRecorder()
	st.ServeCachedStreamOrRange(getRec, getReq, providers.StreamRequest{
		CacheKey:    streamKey,
		UpstreamURL: up.URL + "/stream-chunked.tar.gz",
		TTL:         30 * 24 * time.Hour,
		Immutable:   true,
	})
	if getRec.Code != http.StatusOK {
		t.Fatalf("chunked stream GET status = %d", getRec.Code)
	}
	streamDataPath, streamMeta, fresh, _ := st.ReadFreshOrStale(streamKey)
	if !fresh || streamMeta.ETag != streamETag {
		t.Fatalf("expected persisted stream ETag %q, got fresh=%v meta=%+v", streamETag, fresh, streamMeta)
	}
	nearExp := streamMeta
	nearExp.CachedAt = time.Now().Add(-29*24*time.Hour - 12*time.Hour).Unix()
	nearExp.TTLSeconds = int64(30 * 24 * time.Hour / time.Second)
	if err := st.UpdateCachedMeta(streamDataPath, nearExp); err != nil {
		t.Fatal(err)
	}
	renewReq := httptest.NewRequest(http.MethodGet, "/archive/chunked.tar.gz", nil).WithContext(
		WithPrewarmOptions(context.Background(), PrewarmReqOpts{Lead: 24 * time.Hour}),
	)
	renewRec := httptest.NewRecorder()
	st.ServeCachedStreamOrRange(renewRec, renewReq, providers.StreamRequest{
		CacheKey:    streamKey,
		UpstreamURL: up.URL + "/stream-chunked.tar.gz",
		TTL:         30 * 24 * time.Hour,
		Immutable:   true,
	})
	if renewRec.Header().Get("X-Prewarm-Action") != "RENEWED" || streamHEADs.Load() != 1 || streamGETs.Load() != 1 {
		t.Fatalf("expected 0-byte HEAD ETag renewal without re-GET; action=%q HEAD=%d GET=%d",
			renewRec.Header().Get("X-Prewarm-Action"), streamHEADs.Load(), streamGETs.Load())
	}

	// 3. Buffered 304 Not Modified syncs updated route TTLSeconds and Immutable flag.
	bufKey := filepath.Join("meta", "mutable.json")
	if err := st.CommitBytes(bufKey, []byte(`{"ok":true}`), providers.EntryMeta{
		ContentType:  "application/json",
		ETag:         bufETag,
		UpstreamETag: bufETag,
		Tier:         "hot",
		CachedAt:     time.Now().Add(-10 * time.Minute).Unix(),
		TTLSeconds:   60,
		Immutable:    false,
		Size:         int64(len(`{"ok":true}`)),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, fetchStatus, ferr := st.FetchAndCacheBuffered(context.Background(), providers.BufferedRequest{
		CacheKey:    bufKey,
		UpstreamURL: up.URL + "/mutable.json",
		TTL:         600 * time.Second,
		Immutable:   true,
	})
	if ferr != nil || fetchStatus != http.StatusNotModified || buf304Hits.Load() != 1 {
		t.Fatalf("expected 304 Not Modified renewal, status=%d hits=%d err=%v", fetchStatus, buf304Hits.Load(), ferr)
	}
	_, bufMeta, bufFresh, _ := st.ReadFreshOrStale(bufKey)
	if !bufFresh || bufMeta.TTLSeconds != 600 || !bufMeta.Immutable {
		t.Fatalf("expected buffered 304 to sync TTL=600 & immutable=true, got fresh=%v meta=%+v", bufFresh, bufMeta)
	}
}
