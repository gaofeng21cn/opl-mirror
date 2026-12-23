package router_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
)

func TestRouterAllRouteKindsSparkleRewriteDirectDownloadAndSWR(t *testing.T) {
	ociBlob := []byte("oci-layer-tar-zst-payload")
	ociSum := sha256.Sum256(ociBlob)
	ociHex := hex.EncodeToString(ociSum[:])
	ociManifest := []byte(`{"schemaVersion":2,"layers":[]}`)
	ociManifestSum := sha256.Sum256(ociManifest)
	ociManifestHex := hex.EncodeToString(ociManifestSum[:])

	var upstreamURL string
	var failIndex atomic.Bool

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raw/index.json":
			if failIndex.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"catalog":"v1"}`))
		case "/acme-labs/acme/releases/latest/download/appcast.xml":
			w.Header().Set("Content-Type", "application/xml")
			xml := `<rss><channel><item><enclosure url="` + upstreamURL + `/acme-labs/acme/releases/download/v1.2.0/Acme-1.2.0-arm64.dmg" sparkle:edSignature="Ed25519SigBase64==" length="10485760"/></item></channel></rss>`
			_, _ = w.Write([]byte(xml))
		case "/acme-labs/acme/releases/latest/download/Acme-1.2.0-arm64.dmg",
			"/acme-labs/acme/releases/download/v1.2.0/Acme-1.2.0-arm64.dmg":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("dmg-binary-v1.2.0"))
		case "/acme-labs/acme/releases/download/nightly-20261209/Acme-nightly.dmg":
			_, _ = w.Write([]byte("nightly-stream"))
		case "/api/repos/acme-labs/acme/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.2.0",
				"assets": []map[string]any{
					{"name": "Acme-1.2.0-arm64.dmg"},
					{"name": "Acme-1.2.0-x64.exe"},
				},
			})
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "mock-ghcr-jwt"})
		case "/v2/acme-labs/engine/manifests/sha256:" + ociManifestHex:
			if r.Header.Get("Authorization") != "Bearer mock-ghcr-jwt" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", "sha256:"+ociManifestHex)
			_, _ = w.Write(ociManifest)
		case "/v2/acme-labs/engine/blobs/sha256:" + ociHex:
			if r.Header.Get("Authorization") != "Bearer mock-ghcr-jwt" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write(ociBlob)
		case "/install/bootstrap.sh":
			_, _ = w.Write([]byte("ORIGIN=https://upstream.invalid/dl"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()
	upstreamURL = up.URL

	localChanDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(localChanDir, "stable"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localChanDir, "stable", "manifest.json"), []byte(`{"schema":"channels.v1","channel":"stable"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.File{
		Schema: config.SchemaV2,
		Site: config.SiteConfig{
			GitHubAPIBase: up.URL + "/api",
			DefaultOwner:  "acme-labs",
		},
		DirectDownloads: []config.DirectDownloadSpec{
			{
				ID:            "mac-arm64",
				Product:       "desktop",
				Repo:          "acme",
				RoutePrefix:   "/desktop/releases",
				AssetPatterns: []string{`^Acme-.*-arm64\.dmg$`},
			},
		},
		Routes: []config.RouteSpec{
			{
				ID:            "catalog-raw",
				Product:       "catalog",
				Kind:          config.KindRawTree,
				Prefix:        "/catalog/",
				CachePrefix:   "catalog",
				UpstreamBase:  up.URL + "/raw",
				ExactPaths:    []string{"index.json"},
				ShortTTLPaths: []string{"index.json"},
			},
			{
				ID:                        "desktop-releases",
				Product:                   "desktop",
				Kind:                      config.KindGitHubRelease,
				Prefix:                    "/desktop/releases/",
				CachePrefix:               "desktop-releases",
				UpstreamBase:              up.URL + "/acme-labs/acme/releases",
				TagRegex:                  `^(v[0-9]+\.[0-9]+\.[0-9]+|nightly-[0-9]+)$`,
				LatestVersionedAssetRegex: `^Acme-([0-9]+\.[0-9]+\.[0-9]+)-arm64\.dmg$`,
				BypassNightly:             true,
			},
			{
				ID:                "oci-mirror",
				Product:           "oci",
				Kind:              config.KindOCIPublic,
				Prefix:            "/v2/",
				TokenPath:         "/v2/token",
				CachePrefix:       "ghcr",
				UpstreamBase:      up.URL,
				Owner:             "acme-labs",
				AllowedRepoRegex:  `^[a-z0-9._-]+$`,
				ForbiddenPrefixes: []string{"private-"},
			},
			{
				ID:             "channels-local",
				Product:        "channels",
				Kind:           config.KindChannelsAlias,
				Prefix:         "/channels/",
				CachePrefix:    "channels",
				LocalDir:       localChanDir,
				ExpectedSchema: "channels.v1",
			},
			{
				ID:          "install-script",
				Product:     "installer",
				Kind:        config.KindTemplate,
				CachePrefix: "installer",
				Match:       `^/install/(?P<script>bootstrap\.sh)$`,
				Upstream:    up.URL + "/install/${script}",
				CacheKey:    "installer/${script}",
				Mode:        "buffered",
				ReplaceFrom: "https" + ":" + "//upstream.invalid/dl",
				ReplaceTo:   "${PUBLIC_ORIGIN}/mirror",
			},
		},
	}

	cc, err := config.Compile(cfg, "router-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
		EnableSWR:     true,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()
	rt := router.New(st)

	// 1. Sparkle appcast.xml rewrite preserves Ed25519 signature while rewriting enclosure URL
	reqAppcast := httptest.NewRequest(http.MethodGet, "/desktop/releases/latest/appcast.xml", nil)
	reqAppcast.Host = "127.0.0.1:18080"
	recAppcast := httptest.NewRecorder()
	if !rt.ServeRoute(cc, recAppcast, reqAppcast) || recAppcast.Code != http.StatusOK {
		t.Fatalf("appcast failed: code=%d body=%s", recAppcast.Code, recAppcast.Body.String())
	}
	xmlOut := recAppcast.Body.String()
	if !strings.Contains(xmlOut, "/desktop/releases/v1.2.0/Acme-1.2.0-arm64.dmg") {
		t.Fatalf("expected enclosure URL rewritten to mirror route, got: %s", xmlOut)
	}
	if !strings.Contains(xmlOut, `sparkle:edSignature="Ed25519SigBase64==" length="10485760"`) {
		t.Fatalf("Ed25519 signature must remain untouched: %s", xmlOut)
	}

	// 2. /latest/download/Acme-1.2.0-arm64.dmg deduplicates with /v1.2.0/Acme-1.2.0-arm64.dmg!
	reqLatestDMG := httptest.NewRequest(http.MethodGet, "/desktop/releases/latest/download/Acme-1.2.0-arm64.dmg", nil)
	recLatestDMG := httptest.NewRecorder()
	rt.ServeRoute(cc, recLatestDMG, reqLatestDMG)
	if recLatestDMG.Header().Get("X-Cache-Status") != "MISS" {
		t.Fatalf("expected MISS on first DMG download, got %q", recLatestDMG.Header().Get("X-Cache-Status"))
	}
	reqTaggedDMG := httptest.NewRequest(http.MethodGet, "/desktop/releases/v1.2.0/Acme-1.2.0-arm64.dmg", nil)
	recTaggedDMG := httptest.NewRecorder()
	rt.ServeRoute(cc, recTaggedDMG, reqTaggedDMG)
	if recTaggedDMG.Header().Get("X-Cache-Status") != "HIT" {
		t.Fatalf("expected HIT on tagged DMG due to latest-versioned deduplication, got %q", recTaggedDMG.Header().Get("X-Cache-Status"))
	}

	// 3. Nightly bypasses disk cache
	reqNightly := httptest.NewRequest(http.MethodGet, "/desktop/releases/nightly-20261209/Acme-nightly.dmg", nil)
	recNightly := httptest.NewRecorder()
	rt.ServeRoute(cc, recNightly, reqNightly)
	if recNightly.Header().Get("X-Cache-Status") != "BYPASS-NIGHTLY" {
		t.Fatalf("expected BYPASS-NIGHTLY, got %q", recNightly.Header().Get("X-Cache-Status"))
	}

	// 4. OCI v2 token, manifest digest verification & blob streaming
	reqOCIManifest := httptest.NewRequest(http.MethodGet, "/v2/acme-labs/engine/manifests/sha256:"+ociManifestHex, nil)
	recOCIManifest := httptest.NewRecorder()
	rt.ServeRoute(cc, recOCIManifest, reqOCIManifest)
	if recOCIManifest.Code != http.StatusOK {
		t.Fatalf("OCI manifest failed: %d %s", recOCIManifest.Code, recOCIManifest.Body.String())
	}
	reqOCIBlob := httptest.NewRequest(http.MethodGet, "/v2/acme-labs/engine/blobs/sha256:"+ociHex, nil)
	recOCIBlob := httptest.NewRecorder()
	rt.ServeRoute(cc, recOCIBlob, reqOCIBlob)
	if recOCIBlob.Code != http.StatusOK || recOCIBlob.Body.String() != string(ociBlob) {
		t.Fatalf("OCI blob failed: %d", recOCIBlob.Code)
	}

	// 5. Local air-gapped channels HIT-LOCAL + Template ReplaceFrom/ReplaceTo + /download/mac-arm64 redirect
	reqChan := httptest.NewRequest(http.MethodGet, "/channels/stable/manifest.json", nil)
	recChan := httptest.NewRecorder()
	rt.ServeRoute(cc, recChan, reqChan)
	if recChan.Code != http.StatusOK || recChan.Header().Get("X-Cache-Status") != "HIT-LOCAL" {
		t.Fatalf("channels local failed: code=%d hdr=%q", recChan.Code, recChan.Header().Get("X-Cache-Status"))
	}

	reqTmpl := httptest.NewRequest(http.MethodGet, "/install/bootstrap.sh", nil)
	reqTmpl.Host = "127.0.0.1:18080"
	recTmpl := httptest.NewRecorder()
	rt.ServeRoute(cc, recTmpl, reqTmpl)
	if !strings.Contains(recTmpl.Body.String(), "127.0.0.1:18080/mirror") {
		t.Fatalf("template rewrite failed: %q", recTmpl.Body.String())
	}

	reqDL := httptest.NewRequest(http.MethodGet, "/download/mac-arm64", nil)
	reqDL.Host = "127.0.0.1:18080"
	recDL := httptest.NewRecorder()
	rt.ServeRoute(cc, recDL, reqDL)
	if recDL.Code != http.StatusFound || !strings.HasSuffix(recDL.Header().Get("Location"), "/desktop/releases/v1.2.0/Acme-1.2.0-arm64.dmg") {
		t.Fatalf("direct download redirect failed: code=%d loc=%q", recDL.Code, recDL.Header().Get("Location"))
	}

	// 6. Stale fallback when upstream fails (ensure meta file mtime changes deterministically)
	reqIdx1 := httptest.NewRequest(http.MethodGet, "/catalog/index.json", nil)
	recIdx1 := httptest.NewRecorder()
	rt.ServeRoute(cc, recIdx1, reqIdx1)
	if recIdx1.Code != http.StatusOK {
		t.Fatalf("catalog initial fetch failed: %d", recIdx1.Code)
	}
	metaPath := filepath.Join(st.CacheDir(), "catalog", "index.json.meta.json")
	staleMeta, _ := json.Marshal(providers.EntryMeta{
		ContentType: "application/json",
		Tier:        "hot",
		CachedAt:    time.Now().Add(-10 * time.Minute).Unix(),
		TTLSeconds:  60,
		Size:        16,
	})
	if err := os.WriteFile(metaPath, staleMeta, 0o640); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-15 * time.Minute)
	_ = os.Chtimes(metaPath, past, past)
	failIndex.Store(true)

	reqIdxStale := httptest.NewRequest(http.MethodGet, "/catalog/index.json", nil)
	recIdxStale := httptest.NewRecorder()
	rt.ServeRoute(cc, recIdxStale, reqIdxStale)
	st.WaitBackground()
	if recIdxStale.Code != http.StatusOK || recIdxStale.Header().Get("X-Cache-Status") != "STALE" {
		t.Fatalf("expected STALE fallback 200 OK, got code=%d hdr=%q", recIdxStale.Code, recIdxStale.Header().Get("X-Cache-Status"))
	}
}

func TestDirectDownloadMultiTrackAtomFallback(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/repos/acme-labs/multi/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.2.1",
				"assets": []map[string]any{
					{"name": "multi-openwrt-arm64.ipk"},
				},
			})
		case "/acme-labs/multi/releases.atom":
			w.Header().Set("Content-Type", "application/atom+xml")
			_, _ = w.Write([]byte(`<feed>
				<entry><link href="/acme-labs/multi/releases/tag/v1.2.1"/></entry>
				<entry><link href="/acme-labs/multi/releases/tag/macos-stable"/></entry>
			</feed>`))
		case "/acme-labs/multi/releases/expanded_assets/v1.2.1":
			_, _ = w.Write([]byte(`<a href="/acme-labs/multi/releases/download/v1.2.1/multi-openwrt-arm64.ipk">ipk</a>`))
		case "/acme-labs/multi/releases/expanded_assets/macos-stable":
			_, _ = w.Write([]byte(`<a href="/acme-labs/multi/releases/download/macos-stable/Multi-1.2.0-arm64.dmg">dmg</a>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	cfg := config.File{
		Schema: config.SchemaV2,
		Site: config.SiteConfig{
			GitHubAPIBase: up.URL + "/api",
			GitHubWebBase: up.URL,
			DefaultOwner:  "acme-labs",
		},
		DirectDownloads: []config.DirectDownloadSpec{
			{
				ID:            "multi-macos",
				Product:       "multi",
				Repo:          "multi",
				RoutePrefix:   "/multi-releases",
				AssetPatterns: []string{`\.dmg$`},
			},
		},
		Routes: []config.RouteSpec{
			{
				ID:           "multi-releases",
				Product:      "multi",
				Kind:         config.KindGitHubRelease,
				Prefix:       "/multi-releases/",
				CachePrefix:  "multi-releases",
				UpstreamBase: up.URL + "/acme-labs/multi/releases",
				TagRegex:     `^(?:macos-stable|v[0-9A-Za-z._-]+)$`,
			},
		},
	}

	cc, err := config.Compile(cfg, "multi-track-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   8 * 1024 * 1024,
		HeavyMaxBytes: 16 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()
	rt := router.New(st)

	req := httptest.NewRequest(http.MethodGet, "/download/multi-macos", nil)
	req.Host = "127.0.0.1:18080"
	rec := httptest.NewRecorder()
	if !rt.ServeRoute(cc, rec, req) {
		t.Fatal("expected ServeRoute to match /download/multi-macos")
	}
	if rec.Code != http.StatusFound || !strings.HasSuffix(rec.Header().Get("Location"), "/multi-releases/macos-stable/Multi-1.2.0-arm64.dmg") {
		t.Fatalf("expected fallback redirect to macos-stable DMG, got code=%d loc=%q body=%s", rec.Code, rec.Header().Get("Location"), rec.Body.String())
	}
}

func TestTemplateRouteImmutableRegexUsesImmutableTTL(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-gzip")
		_, _ = w.Write([]byte("tarball-payload"))
	}))
	defer up.Close()

	cfg := config.File{
		Schema: config.SchemaV2,
		Routes: []config.RouteSpec{
			{
				ID:                  "source-archive",
				Product:             "acme-cli",
				Kind:                config.KindTemplate,
				Match:               `^/archive/(?P<ref>[0-9a-f]{40}|main)\.tar\.gz$`,
				Upstream:            up.URL + "/acme/cli/archive/${ref}.tar.gz",
				CacheKey:            "archive/${ref}.tar.gz",
				CachePrefix:         "archive",
				Mode:                "stream",
				TTLSeconds:          120,
				Immutable:           false,
				ImmutableRegex:      `^/archive/[0-9a-f]{40}\.tar\.gz$`,
				ImmutableTTLSeconds: 2592000,
				Tier:                "hot",
			},
		},
	}

	cc, err := config.Compile(cfg, "template-immutable-ttl-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   8 * 1024 * 1024,
		HeavyMaxBytes: 16 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()
	rt := router.New(st)

	sha := "0123456789abcdef0123456789abcdef01234567"
	for _, tc := range []struct {
		urlPath       string
		relKey        string
		wantImmutable bool
		wantTTL       int64
	}{
		{"/archive/" + sha + ".tar.gz", "archive/" + sha + ".tar.gz", true, 2592000},
		{"/archive/main.tar.gz", "archive/main.tar.gz", false, 120},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.urlPath, nil)
		rec := httptest.NewRecorder()
		if !rt.ServeRoute(cc, rec, req) {
			t.Fatalf("expected ServeRoute to match %s", tc.urlPath)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("%s returned HTTP %d: %s", tc.urlPath, rec.Code, rec.Body.String())
		}
		_, meta, fresh, _ := st.ReadFreshOrStale(tc.relKey)
		if !fresh {
			t.Fatalf("expected %s to be cached fresh", tc.relKey)
		}
		if meta.Immutable != tc.wantImmutable || meta.TTLSeconds != tc.wantTTL {
			t.Fatalf("%s meta mismatch: got immutable=%v ttl=%d, want immutable=%v ttl=%d",
				tc.relKey, meta.Immutable, meta.TTLSeconds, tc.wantImmutable, tc.wantTTL)
		}
	}
}
