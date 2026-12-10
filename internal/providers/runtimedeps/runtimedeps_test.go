package runtimedeps_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers/runtimedeps"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestRuntimeDepsManifestVerifiedBlobsAndDigestCheck(t *testing.T) {
	npmTarball := []byte("fake-codex-tarball-bytes")
	caskDMG := []byte("fake-cask-dmg-binary")
	ghZip := []byte("fake-gh-macos-arm64-zip")
	badBlob := []byte("tampered-upstream-binary")

	var upstreamURL string
	tamperCask := false

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/npm/@acme/cli/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": "1.3.0",
				"dist": map[string]any{
					"tarball": upstreamURL + "/npm/tarballs/acme-cli-1.3.0.tgz",
				},
			})
		case "/npm/@acme/cli/1.3.0":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "@acme/cli", "version": "1.3.0"})
		case "/npm/tarballs/acme-cli-1.3.0.tgz":
			_, _ = w.Write(npmTarball)
		case "/brew/acme-studio.json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": "2.1.0",
				"url":     upstreamURL + "/blobs/AcmeStudio-2.1.0-arm64.dmg",
				"sha256":  sha256Hex(caskDMG),
			})
		case "/blobs/AcmeStudio-2.1.0-arm64.dmg":
			if tamperCask {
				_, _ = w.Write(badBlob)
				return
			}
			_, _ = w.Write(caskDMG)
		case "/repos/cli/cli/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v2.63.0",
				"assets": []map[string]any{
					{
						"name":                 "gh_2.63.0_macOS_arm64.zip",
						"browser_download_url": upstreamURL + "/downloads/gh_2.63.0_macOS_arm64.zip",
						"digest":               "sha256:" + sha256Hex(ghZip),
					},
				},
			})
		case "/downloads/gh_2.63.0_macOS_arm64.zip":
			_, _ = w.Write(ghZip)
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()
	upstreamURL = up.URL

	cfg := config.File{
		Schema: config.SchemaV2,
		Routes: []config.RouteSpec{
			{
				ID:              "runtime-deps",
				Product:         "runtime",
				Kind:            config.KindRuntimeDeps,
				Prefix:          "/runtime-deps/",
				CachePrefix:     "runtime-deps",
				GitHubAPIBase:   up.URL,
				NPMRegistryBase: up.URL + "/npm",
				BrewCaskAPIBase: up.URL + "/brew",
				CodexNPMPackage: "@acme/cli",
				CaskName:        "acme-studio",
				EnabledTools:    []string{"codex", "agy", "gh"},
			},
		},
	}
	cc, err := config.Compile(cfg, "test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	st, err := cache.NewStore(t.TempDir(), cache.Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 32 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer st.Close()

	prov := runtimedeps.NewProvider()
	cr := cc.Routes[0]

	// 1. Fetch manifest.json (MISS -> HIT)
	req1 := httptest.NewRequest(http.MethodGet, "/runtime-deps/manifest.json", nil)
	req1.Host = "127.0.0.1:18080"
	rec1 := httptest.NewRecorder()
	prov.ServeRoute(st, rec1, req1, cr, "manifest.json")
	if rec1.Code != http.StatusOK || rec1.Header().Get("X-Cache-Status") != "MISS" {
		t.Fatalf("manifest first fetch: code=%d status=%q body=%s", rec1.Code, rec1.Header().Get("X-Cache-Status"), rec1.Body.String())
	}
	var mf runtimedeps.Manifest
	if err := json.Unmarshal(rec1.Body.Bytes(), &mf); err != nil {
		t.Fatalf("decode manifest failed: %v", err)
	}
	if len(mf.Tools) != 3 {
		t.Fatalf("expected 3 tools (codex, agy, gh), got %d", len(mf.Tools))
	}

	// 2. Unverified arbitrary path must be rejected (404)
	reqUnverified := httptest.NewRequest(http.MethodGet, "/runtime-deps/tools/evil/darwin-arm64/1.0.0/evil.zip", nil)
	recUnverified := httptest.NewRecorder()
	prov.ServeRoute(st, recUnverified, reqUnverified, cr, "tools/evil/darwin-arm64/1.0.0/evil.zip")
	if recUnverified.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unverified asset, got %d", recUnverified.Code)
	}

	// 3. Verified gh binary succeeds with SHA-256 verification
	reqGH := httptest.NewRequest(http.MethodGet, "/runtime-deps/tools/gh/darwin-arm64/2.63.0/gh_2.63.0_macOS_arm64.zip", nil)
	recGH := httptest.NewRecorder()
	prov.ServeRoute(st, recGH, reqGH, cr, "tools/gh/darwin-arm64/2.63.0/gh_2.63.0_macOS_arm64.zip")
	if recGH.Code != http.StatusOK || recGH.Body.String() != string(ghZip) {
		t.Fatalf("verified gh download failed: code=%d body=%q", recGH.Code, recGH.Body.String())
	}

	// 4. Tampered upstream payload must NOT be committed to disk cache when SHA-256 fails
	tamperCask = true
	reqTampered := httptest.NewRequest(http.MethodGet, "/runtime-deps/agy/blobs/2.1.0/AcmeStudio-2.1.0-arm64.dmg", nil)
	recTampered := httptest.NewRecorder()
	prov.ServeRoute(st, recTampered, reqTampered, cr, "agy/blobs/2.1.0/AcmeStudio-2.1.0-arm64.dmg")
	if _, _, fresh, _ := st.ReadFreshOrStale("runtime-deps/agy/blobs/2.1.0/AcmeStudio-2.1.0-arm64.dmg"); fresh {
		t.Fatal("tampered blob with SHA-256 mismatch must never be committed to disk cache")
	}

	// 5. DiscoverPrewarmTargets returns all verified blob URLs
	targets, _, err := prov.DiscoverPrewarmTargets(context.Background(), st, cr, false)
	if err != nil || len(targets) < 3 {
		t.Fatalf("DiscoverPrewarmTargets failed: len=%d err=%v", len(targets), err)
	}
}
