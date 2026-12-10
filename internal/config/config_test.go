package config

import (
	"net/url"
	"path/filepath"
	"testing"
)

func TestDefaultEmbeddedCompiles(t *testing.T) {
	cfg, err := DefaultEmbedded()
	if err != nil {
		t.Fatalf("DefaultEmbedded failed: %v", err)
	}
	cc, err := Compile(cfg, "embedded")
	if err != nil {
		t.Fatalf("Compile(embedded) failed: %v", err)
	}
	if len(cc.Routes) == 0 {
		t.Fatal("expected at least one route in embedded config")
	}
}

func TestSSRFUpstreamAuthorityValidation(t *testing.T) {
	httpsBase := DefaultHTTPSOrigin("releases.example.org")
	loopbackHTTP := (&url.URL{Scheme: "http", Host: "127.0.0.1:19090"}).String()
	localhostHTTP := (&url.URL{Scheme: "http", Host: "localhost:8080"}).String()
	remoteHTTP := (&url.URL{Scheme: "http", Host: "releases.example.org"}).String()
	ftpURL := (&url.URL{Scheme: "ftp", Host: "files.example.org", Path: "/pub"}).String()

	valid := []string{
		httpsBase + "/acme/app/releases",
		httpsBase + "/acme/catalog/main/${asset}",
		loopbackHTTP + "/mock/${ver}/${asset}",
		localhostHTTP + "/api",
	}
	for _, u := range valid {
		if err := IsAllowedUpstreamTemplateURL(u); err != nil {
			t.Errorf("expected %q to be valid, got: %v", u, err)
		}
	}

	httpsPrefix := "https" + ":" + "//"
	invalid := []string{
		"",
		ftpURL,
		remoteHTTP + "/plain-http-remote",
		httpsPrefix + "${host}/ssrf",
		httpsPrefix + "sub.${domain}.org/path",
		httpsPrefix + "token@releases.example.org/secret",
	}
	for _, u := range invalid {
		if err := IsAllowedUpstreamTemplateURL(u); err == nil {
			t.Errorf("expected %q to be rejected by SSRF validator", u)
		}
	}
}

func TestSchemaV1AndV2CompatibilityAndPrewarmSynthesis(t *testing.T) {
	httpsBase := DefaultHTTPSOrigin("example.org")
	legacyFalse := false
	cfg := File{
		Schema: SchemaV1,
		Site: SiteConfig{
			PublicOrigin:  DefaultHTTPSOrigin("dl.example.org"),
			DefaultOwner:  "acme",
			UserAgent:     "acme-dl-cache/2.0",
			LegacyHeaders: &legacyFalse,
		},
		DirectDownloads: []DirectDownloadSpec{
			{
				ID:            "desktop-mac-arm64",
				Aliases:       []string{"mac"},
				Product:       "desktop",
				Repo:          "acme-desktop",
				RoutePrefix:   "/desktop/releases",
				AssetPatterns: []string{`^Acme-.*-arm64\.dmg$`},
			},
		},
		Routes: []RouteSpec{
			{
				ID:            "catalog-raw",
				Product:       "catalog",
				Kind:          KindRawTree,
				Prefix:        "/catalog/",
				CachePrefix:   "catalog",
				UpstreamBase:  httpsBase + "/raw/main",
				ExactPaths:    []string{"index.json"},
				ShortTTLPaths: []string{"index.json"},
			},
			{
				ID:           "channels-alias",
				Product:      "channels",
				Kind:         KindChannelsAlias,
				Prefix:       "/channels/",
				CachePrefix:  "channels",
				UpstreamBase: httpsBase + "/channels",
			},
			{
				ID:                        "desktop-rel",
				Product:                   "desktop",
				Kind:                      KindGitHubRelease,
				Prefix:                    "/desktop/releases/",
				CachePrefix:               "desktop-releases",
				UpstreamBase:              httpsBase + "/acme/acme-desktop/releases",
				TagRegex:                  `^v[0-9]+\.[0-9]+\.[0-9]+$`,
				LatestVersionedAssetRegex: `^Acme-([0-9]+\.[0-9]+\.[0-9]+)-arm64\.dmg$`,
				CalverMigrationMaxMajor:   25,
			},
			{
				ID:          "plugins-tmpl",
				Product:     "plugins",
				Kind:        KindTemplate,
				CachePrefix: "plugins",
				Match:       `^/plugins/(?P<ver>v[0-9]+\.[0-9]+\.[0-9]+)/(?P<asset>[A-Za-z0-9._-]+\.tgz)$`,
				Upstream:    httpsBase + "/plugins/${ver}/${asset}",
				CacheKey:    "plugins/${ver}/${asset}",
				Mode:        "stream",
				Immutable:   true,
			},
		},
	}

	cc, err := Compile(cfg, "unit-test")
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	if cc.EmitLegacyHeaders() {
		t.Fatal("expected EmitLegacyHeaders() == false")
	}
	if cc.SiteUserAgent() != "acme-dl-cache/2.0" {
		t.Fatalf("unexpected SiteUserAgent: %s", cc.SiteUserAgent())
	}
	if _, ok := cc.DirectDownloads["mac"]; !ok {
		t.Fatal("expected alias 'mac' in DirectDownloads")
	}
	if len(cc.PrewarmTasks) < 3 {
		t.Fatalf("expected synthesized prewarm tasks, got %d", len(cc.PrewarmTasks))
	}
	if len(cc.VersionMatchers) != 1 {
		t.Fatalf("expected 1 template version matcher, got %d", len(cc.VersionMatchers))
	}

	relKey, ok := cc.ResolveCacheKeyForURLPath("/desktop/releases/latest/download/Acme-1.4.0-arm64.dmg")
	if !ok || relKey != filepath.Join("desktop-releases", "v1.4.0", "Acme-1.4.0-arm64.dmg") {
		t.Fatalf("unexpected resolved cache key: ok=%v key=%q", ok, relKey)
	}
}

func TestBundledExampleConfigsCompileCleanly(t *testing.T) {
	examples := []string{
		filepath.Join("..", "..", "configs", "examples", "minimal-github-release.json"),
		filepath.Join("..", "..", "configs", "examples", "desktop-sparkle-electron.json"),
		filepath.Join("..", "..", "configs", "examples", "full-multi-product.json"),
	}
	for _, ex := range examples {
		cfg, err := LoadFile(ex)
		if err != nil {
			t.Fatalf("LoadFile(%s) failed: %v", ex, err)
		}
		cc, err := Compile(cfg, ex)
		if err != nil {
			t.Fatalf("Compile(%s) failed: %v", ex, err)
		}
		if len(cc.Routes) == 0 {
			t.Fatalf("example %s produced 0 routes", ex)
		}
	}
}
