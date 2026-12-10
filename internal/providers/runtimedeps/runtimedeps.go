package runtimedeps

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

const (
	manifestTTL = 30 * time.Minute
	blobTTL     = 7 * 24 * time.Hour
)

var sha256HexRe = regexp.MustCompile(`(?i)^(?:sha256:)?([0-9a-f]{64})$`)

type VerifiedAsset struct {
	UpstreamURL string `json:"upstream_url"`
	SHA256      string `json:"sha256,omitempty"`
	Immutable   bool   `json:"immutable"`
	Buffered    bool   `json:"buffered,omitempty"`
}

type Manifest struct {
	Schema      string                  `json:"schema"`
	GeneratedAt string                  `json:"generated_at"`
	Tools       map[string]ManifestTool `json:"tools"`
}

type ManifestTool struct {
	Version   string                    `json:"version"`
	Platforms map[string]ManifestBinary `json:"platforms,omitempty"`
	Metadata  map[string]string         `json:"metadata,omitempty"`
}

type ManifestBinary struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256,omitempty"`
}

type Provider struct {
	mu       sync.RWMutex
	verified map[string]map[string]VerifiedAsset // cachePrefix -> relPath -> VerifiedAsset
}

func NewProvider() *Provider {
	return &Provider{
		verified: make(map[string]map[string]VerifiedAsset),
	}
}

func (p *Provider) Kind() string {
	return config.KindRuntimeDeps
}

func ledgerPath(cacheDir, cachePrefix string) string {
	safe := strings.ReplaceAll(strings.Trim(cachePrefix, "/"), "/", "_")
	if safe == "" {
		safe = "runtime-deps"
	}
	return filepath.Join(cacheDir, safe+"-verified-urls.json")
}

func (p *Provider) lookupVerified(b providers.Backend, cachePrefix, rel string) (VerifiedAsset, bool) {
	p.mu.RLock()
	byRel, ok := p.verified[cachePrefix]
	if ok {
		asset, found := byRel[rel]
		p.mu.RUnlock()
		if found {
			return asset, true
		}
	} else {
		p.mu.RUnlock()
	}

	raw, err := os.ReadFile(ledgerPath(b.CacheDir(), cachePrefix))
	if err != nil {
		return VerifiedAsset{}, false
	}
	var diskMap map[string]VerifiedAsset
	if json.Unmarshal(raw, &diskMap) != nil {
		return VerifiedAsset{}, false
	}
	p.mu.Lock()
	if p.verified[cachePrefix] == nil {
		p.verified[cachePrefix] = diskMap
	} else {
		for k, v := range diskMap {
			if _, exists := p.verified[cachePrefix][k]; !exists {
				p.verified[cachePrefix][k] = v
			}
		}
	}
	asset, found := p.verified[cachePrefix][rel]
	p.mu.Unlock()
	return asset, found
}

func (p *Provider) saveVerified(b providers.Backend, cachePrefix string, entries map[string]VerifiedAsset) {
	p.mu.Lock()
	merged := make(map[string]VerifiedAsset, len(p.verified[cachePrefix])+len(entries))
	for k, v := range p.verified[cachePrefix] {
		merged[k] = v
	}
	for k, v := range entries {
		merged[k] = v
	}
	p.verified[cachePrefix] = merged
	p.mu.Unlock()

	if raw, err := json.Marshal(merged); err == nil {
		lp := ledgerPath(b.CacheDir(), cachePrefix)
		tmp := lp + ".tmp"
		if os.WriteFile(tmp, raw, 0o640) == nil {
			_ = os.Rename(tmp, lp)
		}
	}
}

func parseSHA256(raw string) string {
	m := sha256HexRe.FindStringSubmatch(strings.TrimSpace(raw))
	if len(m) == 2 {
		return strings.ToLower(m[1])
	}
	return ""
}

func publicBaseFromRequest(r *http.Request) string {
	if envOrigin := config.FirstNonEmptyEnv("OPL_MIRROR_PUBLIC_ORIGIN", "DL_CACHE_PUBLIC_ORIGIN", "OPL_DL_PUBLIC_ORIGIN"); envOrigin != "" {
		return strings.TrimRight(envOrigin, "/")
	}
	if r != nil && r.Host != "" && r.Host != "example.com" {
		scheme := "https"
		hl := strings.ToLower(r.Host)
		if r.TLS == nil && !strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") &&
			(strings.HasPrefix(hl, "127.0.0.1") || strings.HasPrefix(hl, "localhost") || strings.HasPrefix(hl, "[::1]")) {
			scheme = "http"
		}
		return (&url.URL{Scheme: scheme, Host: r.Host}).String()
	}
	return (&url.URL{Scheme: "http", Host: "localhost"}).String()
}

func isAllowedHost(rawURL string, allowed []string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if config.IsLoopbackHostname(host) {
		return true
	}
	if u.Scheme != "https" {
		return false
	}
	if len(allowed) == 0 {
		return true
	}
	for _, ah := range allowed {
		ah = strings.ToLower(strings.TrimSpace(ah))
		if ah != "" && (host == ah || strings.HasSuffix(host, "."+ah)) {
			return true
		}
	}
	return false
}

func inferToolPlatform(name string) string {
	ln := strings.ToLower(name)
	hasDarwin := strings.Contains(ln, "darwin") || strings.Contains(ln, "macos") || strings.Contains(ln, "mac_")
	hasLinux := strings.Contains(ln, "linux")
	hasWin := strings.Contains(ln, "windows") || strings.Contains(ln, "win32") || strings.Contains(ln, "win64")
	hasArm := strings.Contains(ln, "arm64") || strings.Contains(ln, "aarch64")
	hasX64 := strings.Contains(ln, "amd64") || strings.Contains(ln, "x86_64") || strings.Contains(ln, "x64")

	switch {
	case hasDarwin && hasArm:
		return "darwin-arm64"
	case hasDarwin && hasX64:
		return "darwin-x64"
	case hasLinux && hasArm:
		return "linux-arm64"
	case hasLinux && hasX64:
		return "linux-x64"
	case hasWin && hasArm:
		return "win32-arm64"
	case hasWin && hasX64:
		return "win32-x64"
	default:
		return ""
	}
}

func (p *Provider) buildManifest(ctx context.Context, b providers.Backend, spec config.RouteSpec, mirrorOrigin string) ([]byte, error) {
	verified := make(map[string]VerifiedAsset)
	tools := make(map[string]ManifestTool)

	enabled := make(map[string]bool)
	for _, t := range spec.EnabledTools {
		enabled[strings.ToLower(strings.TrimSpace(t))] = true
	}
	wantTool := func(name string) bool {
		if len(enabled) == 0 {
			return true
		}
		return enabled[name]
	}

	npmBase := strings.TrimRight(spec.NPMRegistryBase, "/")
	if npmBase == "" {
		npmBase = config.DefaultHTTPSOrigin("registry.npmjs.org")
	}
	brewBase := strings.TrimRight(spec.BrewCaskAPIBase, "/")
	if brewBase == "" {
		brewBase = config.DefaultHTTPSOrigin("formulae.brew.sh") + "/api/cask"
	}
	ghAPIBase := strings.TrimRight(spec.GitHubAPIBase, "/")
	if ghAPIBase == "" {
		ghAPIBase = config.DefaultHTTPSOrigin("api.github.com")
	}

	// 1. Optional npm package (e.g. @openai/codex or custom CLI)
	npmPkg := strings.TrimSpace(spec.CodexNPMPackage)
	if npmPkg == "" && len(enabled) > 0 && enabled["codex"] {
		npmPkg = "@openai/codex"
	}
	if npmPkg != "" && wantTool("codex") {
		var npmDoc struct {
			Version string `json:"version"`
			Dist    struct {
				Tarball string `json:"tarball"`
				Shasum  string `json:"shasum"`
			} `json:"dist"`
		}
		escapedPkg := strings.ReplaceAll(npmPkg, "/", "%2f")
		latestURL := fmt.Sprintf("%s/%s/latest", npmBase, npmPkg)
		if err := b.FetchSmallJSON(ctx, latestURL, &npmDoc); err == nil && npmDoc.Version != "" && npmDoc.Dist.Tarball != "" {
			baseName := path.Base(npmDoc.Dist.Tarball)
			relTar := path.Join("codex", baseName)
			verified[relTar] = VerifiedAsset{
				UpstreamURL: npmDoc.Dist.Tarball,
				Immutable:   true,
			}
			relMeta := path.Join("npm", strings.TrimLeft(strings.ReplaceAll(escapedPkg, "%2f", "-"), "@"), npmDoc.Version+".json")
			verified[relMeta] = VerifiedAsset{
				UpstreamURL: fmt.Sprintf("%s/%s/%s", npmBase, npmPkg, npmDoc.Version),
				Immutable:   true,
				Buffered:    true,
			}
			tools["codex"] = ManifestTool{
				Version: npmDoc.Version,
				Platforms: map[string]ManifestBinary{
					"universal": {
						URL: mirrorOrigin + spec.Prefix + relTar,
					},
				},
				Metadata: map[string]string{
					"npm_metadata": mirrorOrigin + spec.Prefix + relMeta,
				},
			}
		}
	}

	// 2. Optional Homebrew Cask + extra cross-platform manifest
	caskName := strings.TrimSpace(spec.CaskName)
	if caskName != "" && wantTool("agy") {
		var caskDoc struct {
			Version string `json:"version"`
			URL     string `json:"url"`
			SHA256  string `json:"sha256"`
		}
		caskURL := fmt.Sprintf("%s/%s.json", brewBase, caskName)
		if err := b.FetchSmallJSON(ctx, caskURL, &caskDoc); err == nil && caskDoc.Version != "" && caskDoc.URL != "" {
			if isAllowedHost(caskDoc.URL, spec.AllowedAgyHosts) {
				fileName := path.Base(caskDoc.URL)
				relBlob := path.Join("agy", "blobs", caskDoc.Version, fileName)
				sha := parseSHA256(caskDoc.SHA256)
				verified[relBlob] = VerifiedAsset{
					UpstreamURL: caskDoc.URL,
					SHA256:      sha,
					Immutable:   true,
				}
				plat := inferToolPlatform(fileName)
				if plat == "" {
					plat = "darwin-arm64"
				}
				mt := ManifestTool{
					Version: caskDoc.Version,
					Platforms: map[string]ManifestBinary{
						plat: {
							URL:    mirrorOrigin + spec.Prefix + relBlob,
							SHA256: sha,
						},
					},
				}
				if spec.AgyExtraManifestURL != "" {
					var extraDoc struct {
						Platforms map[string]struct {
							URL    string `json:"url"`
							SHA256 string `json:"sha256"`
						} `json:"platforms"`
					}
					if b.FetchSmallJSON(ctx, spec.AgyExtraManifestURL, &extraDoc) == nil {
						for ep, item := range extraDoc.Platforms {
							if item.URL == "" || !isAllowedHost(item.URL, spec.AllowedAgyHosts) {
								continue
							}
							efn := path.Base(item.URL)
							erel := path.Join("agy", "blobs", caskDoc.Version, ep+"-"+efn)
							esha := parseSHA256(item.SHA256)
							verified[erel] = VerifiedAsset{
								UpstreamURL: item.URL,
								SHA256:      esha,
								Immutable:   true,
							}
							mt.Platforms[ep] = ManifestBinary{
								URL:    mirrorOrigin + spec.Prefix + erel,
								SHA256: esha,
							}
						}
					}
				}
				tools["agy"] = mt
			}
		}
	}

	// 3. Configured GitHub release CLI tools (ToolRepositories / XbergDarwinRepository / gh)
	toolRepos := make(map[string]string)
	for k, v := range spec.ToolRepositories {
		toolRepos[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	if spec.XbergDarwinRepository != "" && toolRepos["xberg"] == "" {
		toolRepos["xberg"] = strings.TrimSpace(spec.XbergDarwinRepository)
	}
	if enabled["gh"] && toolRepos["gh"] == "" {
		toolRepos["gh"] = "cli/cli"
	}

	for toolName, fullRepo := range toolRepos {
		if fullRepo == "" || !wantTool(toolName) {
			continue
		}
		var relDoc struct {
			TagName string `json:"tag_name"`
			Assets  []struct {
				Name               string `json:"name"`
				BrowserDownloadURL string `json:"browser_download_url"`
				Digest             string `json:"digest"`
			} `json:"assets"`
		}
		apiURL := fmt.Sprintf("%s/repos/%s/releases/latest", ghAPIBase, fullRepo)
		if err := b.FetchSmallJSON(ctx, apiURL, &relDoc); err != nil || relDoc.TagName == "" {
			continue
		}
		ver := strings.TrimPrefix(relDoc.TagName, "v")
		plats := make(map[string]ManifestBinary)
		for _, a := range relDoc.Assets {
			if a.Name == "" || a.BrowserDownloadURL == "" {
				continue
			}
			ln := strings.ToLower(a.Name)
			if strings.HasSuffix(ln, ".txt") || strings.HasSuffix(ln, ".sig") || strings.HasSuffix(ln, ".asc") || strings.HasSuffix(ln, ".sha256") {
				continue
			}
			plat := inferToolPlatform(a.Name)
			if plat == "" {
				continue
			}
			if _, exists := plats[plat]; exists {
				continue
			}
			sha := parseSHA256(a.Digest)
			relAsset := path.Join("tools", toolName, plat, ver, a.Name)
			verified[relAsset] = VerifiedAsset{
				UpstreamURL: a.BrowserDownloadURL,
				SHA256:      sha,
				Immutable:   true,
			}
			plats[plat] = ManifestBinary{
				URL:    mirrorOrigin + spec.Prefix + relAsset,
				SHA256: sha,
			}
		}
		if len(plats) > 0 {
			tools[toolName] = ManifestTool{
				Version:   ver,
				Platforms: plats,
			}
		}
	}

	if len(tools) == 0 {
		return nil, errors.New("runtime_deps upstream discovery returned zero tools")
	}

	p.saveVerified(b, spec.CachePrefix, verified)
	out := Manifest{
		Schema:      "opl_mirror_runtime_deps.v1",
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Tools:       tools,
	}
	return json.MarshalIndent(out, "", "  ")
}

func (p *Provider) ensureManifestCached(ctx context.Context, b providers.Backend, spec config.RouteSpec, mirrorOrigin string, force bool) (string, providers.EntryMeta, error) {
	relKey := filepath.Join(spec.CachePrefix, "manifest.json")
	dataPath, meta, fresh, stale := b.ReadFreshOrStale(relKey)
	if fresh && !force {
		return dataPath, meta, nil
	}
	err := b.DoSingleFlight(relKey, func() error {
		if !force {
			if _, m, nowFresh, _ := b.ReadFreshOrStale(relKey); nowFresh {
				meta = m
				return nil
			}
		}
		raw, berr := p.buildManifest(ctx, b, spec, mirrorOrigin)
		if berr != nil {
			return berr
		}
		sum := sha256.Sum256(raw)
		newMeta := providers.EntryMeta{
			ContentType: "application/json",
			ETag:        `"` + hex.EncodeToString(sum[:]) + `"`,
			Tier:        "hot",
			CachedAt:    time.Now().Unix(),
			TTLSeconds:  int64(manifestTTL.Seconds()),
			Immutable:   false,
			Size:        int64(len(raw)),
		}
		if cerr := b.CommitBytes(relKey, raw, newMeta); cerr != nil {
			return cerr
		}
		meta = newMeta
		return nil
	})
	if err != nil {
		if stale {
			return dataPath, meta, nil
		}
		return "", providers.EntryMeta{}, err
	}
	dataPath, meta, _, _ = b.ReadFreshOrStale(relKey)
	return dataPath, meta, nil
}

func (p *Provider) ServeRoute(b providers.Backend, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	cleanRel := strings.TrimPrefix(path.Clean("/"+rel), "/")
	if cleanRel == "" || strings.Contains(cleanRel, "..") {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid runtime_deps path")
		return
	}
	if cleanRel == "manifest.json" {
		relKey := filepath.Join(spec.CachePrefix, "manifest.json")
		_, _, wasFresh, wasStale := b.ReadFreshOrStale(relKey)
		mirrorOrigin := publicBaseFromRequest(r)
		if !wasFresh && wasStale && b.EnableSWR() {
			dataPath, meta, _, _ := b.ReadFreshOrStale(relKey)
			b.ServeLocalFile(w, r, dataPath, meta, "STALE")
			b.SubmitBackground(func(bg context.Context) {
				tctx, cancel := context.WithTimeout(bg, 30*time.Second)
				defer cancel()
				_, _, _ = p.ensureManifestCached(tctx, b, spec, mirrorOrigin, true)
			})
			return
		}
		dataPath, meta, err := p.ensureManifestCached(r.Context(), b, spec, mirrorOrigin, false)
		if err != nil {
			providers.WriteJSONError(w, http.StatusBadGateway, "runtime_deps_failed", err.Error())
			return
		}
		status := "MISS"
		if wasFresh {
			status = "HIT"
		}
		b.ServeLocalFile(w, r, dataPath, meta, status)
		return
	}

	asset, ok := p.lookupVerified(b, spec.CachePrefix, cleanRel)
	if !ok {
		providers.WriteJSONError(w, http.StatusNotFound, "unverified_runtime_asset", "asset is not in verified runtime_deps manifest")
		return
	}
	cacheKey := filepath.Join(spec.CachePrefix, filepath.FromSlash(cleanRel))
	if asset.Buffered {
		b.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  asset.UpstreamURL,
			TTL:          blobTTL,
			Immutable:    asset.Immutable,
			ExpectedSHA:  asset.SHA256,
			TierOverride: "hot",
		})
		return
	}
	b.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
		CacheKey:        cacheKey,
		UpstreamURL:     asset.UpstreamURL,
		TTL:             blobTTL,
		Immutable:       asset.Immutable,
		ExpectedSHA:     asset.SHA256,
		ExpireImmutable: true,
	})
}

func (p *Provider) DiscoverPrewarmTargets(ctx context.Context, b providers.Backend, cr *config.CompiledRoute, forceRefresh bool) ([]providers.PrewarmTarget, bool, error) {
	spec := cr.Spec
	relKey := filepath.Join(spec.CachePrefix, "manifest.json")
	_, _, wasFresh, _ := b.ReadFreshOrStale(relKey)
	mirrorOrigin := (&url.URL{Scheme: "http", Host: "localhost"}).String()
	dataPath, _, err := p.ensureManifestCached(ctx, b, spec, mirrorOrigin, forceRefresh)
	if err != nil {
		return nil, wasFresh, err
	}
	raw, err := os.ReadFile(dataPath)
	if err != nil {
		return nil, wasFresh, err
	}
	var mf Manifest
	if err := json.Unmarshal(raw, &mf); err != nil {
		return nil, wasFresh, err
	}
	var targets []providers.PrewarmTarget
	addURL := func(rawURL string) {
		u, uerr := url.Parse(rawURL)
		if uerr == nil && strings.HasPrefix(u.Path, spec.Prefix) {
			targets = append(targets, providers.PrewarmTarget{CleanPath: u.Path})
		}
	}
	for _, tool := range mf.Tools {
		for _, bin := range tool.Platforms {
			addURL(bin.URL)
		}
		for _, metaURL := range tool.Metadata {
			addURL(metaURL)
		}
	}
	return targets, wasFresh && !forceRefresh, nil
}
