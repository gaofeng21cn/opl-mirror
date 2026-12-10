package runtimedeps

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

const (
	manifestTTL          = 15 * time.Minute
	immutableBlobTTL     = 30 * 24 * time.Hour
	defaultCodexNPMPkg   = "@openai/codex"
	defaultCaskName      = "antigravity-cli"
	mineruToolID         = "mineru-open-api"
	runtimeToolWorkers   = 4
	runtimeToolTimeout   = 8 * time.Second
	runtimeChecksumLimit = 1 << 20
)

var (
	codexTarballRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*-[0-9]+\.[0-9]+\.[0-9]+(?:-(?:darwin|linux|win32)-(?:arm64|x64))?\.tgz$`)
	codexVersionRe    = regexp.MustCompile(`^(?:latest|[0-9]+\.[0-9]+\.[0-9]+(?:-(?:darwin|linux|win32)-(?:arm64|x64))?)$`)
	agyPlatformRe     = regexp.MustCompile(`^(?:darwin|linux|win32)-(?:arm64|x64)$`)
	sha256HexRe       = regexp.MustCompile(`^[0-9a-f]{64}$`)
	agyAssetNameRe    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._%+-]{0,199}$`)
	toolAssetNameRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,199}$`)
	toolAssetTargetRe = regexp.MustCompile(`^(.+)-(aarch64|x86_64)-(apple-darwin|unknown-linux-(?:gnu|musl)|pc-windows-(?:msvc|gnullvm|gnu))\.(?:tar\.gz|tar\.xz|tgz|zip)$`)
	officeToolAssetRe = regexp.MustCompile(`^officecli-(mac|linux|win)-(arm64|x64)(?:\.exe)?$`)
	jqToolAssetRe     = regexp.MustCompile(`^jq-(macos|linux|windows)-(arm64|amd64)(?:\.exe)?$`)
	ghToolAssetRe     = regexp.MustCompile(`^gh_[0-9]+\.[0-9]+\.[0-9]+_(macOS|linux|windows)_(arm64|amd64)\.(?:zip|tar\.gz)$`)
	mineruVersionRe   = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*)?(?:\+[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*)?$`)
	bsdChecksumRe     = regexp.MustCompile(`^SHA256 \(([^)]+)\) = ([0-9A-Fa-f]{64})$`)
)

var codexPlatformTargets = []string{
	"darwin-arm64",
	"darwin-x64",
	"linux-arm64",
	"linux-x64",
	"win32-arm64",
	"win32-x64",
}

var defaultAllowedAgyHosts = map[string]bool{
	"edgedl.me.gvt1.com":     true,
	"dl.google.com":          true,
	"storage.googleapis.com": true,
	"antigravity.google":     true,
}

var defaultToolRepositories = map[string]string{
	"uv":        "astral-sh/uv",
	"officecli": "iOfficeAI/OfficeCLI",
	"rg":        "BurntSushi/ripgrep",
	"fd":        "sharkdp/fd",
	"jq":        "jqlang/jq",
	"rtk":       "rtk-ai/rtk",
	"xberg":     "xberg-io/xberg",
	"typst":     "typst/typst",
	"gh":        "cli/cli",
}

var runtimeToolOS = map[string]string{
	"apple-darwin": "darwin", "mac": "darwin", "macos": "darwin", "macOS": "darwin",
	"unknown-linux-gnu": "linux", "unknown-linux-musl": "linux", "linux": "linux",
	"pc-windows-msvc": "win32", "pc-windows-gnu": "win32", "pc-windows-gnullvm": "win32", "win": "win32", "windows": "win32",
}

var runtimeToolArch = map[string]string{
	"aarch64": "arm64", "arm64": "arm64", "x86_64": "x64", "x64": "x64", "amd64": "x64",
}

type CodexDistEntry struct {
	Version     string `json:"version"`
	URL         string `json:"url"`
	UpstreamURL string `json:"upstream_url"`
	Shasum      string `json:"shasum,omitempty"`
	Integrity   string `json:"integrity,omitempty"`
}

type CodexManifest struct {
	Version   string                    `json:"version"`
	Package   CodexDistEntry            `json:"package"`
	Platforms map[string]CodexDistEntry `json:"platforms"`
}

type AgyPlatformEntry struct {
	URL         string `json:"url"`
	UpstreamURL string `json:"upstream_url"`
	SHA256      string `json:"sha256"`
}

type AgyManifest struct {
	Version    string                      `json:"version"`
	RawVersion string                      `json:"raw_version,omitempty"`
	Platforms  map[string]AgyPlatformEntry `json:"platforms"`
}

type ToolPlatformEntry struct {
	URL         string `json:"url"`
	UpstreamURL string `json:"upstream_url,omitempty"`
	SHA256      string `json:"sha256"`
	Shasum      string `json:"shasum,omitempty"`
	Integrity   string `json:"integrity,omitempty"`
}

type ToolManifest struct {
	Version   string                       `json:"version"`
	Kind      string                       `json:"kind"`
	Package   *CodexDistEntry              `json:"package,omitempty"`
	Platforms map[string]ToolPlatformEntry `json:"platforms,omitempty"`
}

type Manifest struct {
	Schema      string                   `json:"schema"`
	GeneratedAt string                   `json:"generated_at"`
	CodexCLI    *CodexManifest           `json:"codex_cli,omitempty"`
	AgyCLI      *AgyManifest             `json:"agy_cli,omitempty"`
	Tools       map[string]*ToolManifest `json:"tools,omitempty"`
}

type verifiedURLRegistry struct {
	mu      sync.RWMutex
	file    string
	entries map[string]string
	loaded  bool
}

func (r *verifiedURLRegistry) ensureLoaded(filePath string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loaded && r.file == filePath {
		return
	}
	r.file = filePath
	if r.entries == nil {
		r.entries = make(map[string]string)
	}
	if raw, err := os.ReadFile(filePath); err == nil {
		var saved map[string]string
		if json.Unmarshal(raw, &saved) == nil {
			for k, v := range saved {
				if _, exists := r.entries[k]; !exists {
					r.entries[k] = v
				}
			}
		}
	}
	r.loaded = true
}

func (r *verifiedURLRegistry) recordAll(filePath string, additions map[string]string) {
	if len(additions) == 0 {
		return
	}
	r.ensureLoaded(filePath)
	r.mu.Lock()
	defer r.mu.Unlock()
	dirty := false
	for k, v := range additions {
		if prev, exists := r.entries[k]; !exists || prev != v {
			r.entries[k] = v
			dirty = true
		}
	}
	if !dirty {
		return
	}
	dir := filepath.Dir(filePath)
	if os.MkdirAll(dir, 0o750) != nil {
		return
	}
	tmp, err := os.CreateTemp(dir, ".tmp-registry-*")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	_ = tmp.Chmod(0o640)
	encErr := json.NewEncoder(tmp).Encode(r.entries)
	closeErr := tmp.Close()
	if encErr == nil && closeErr == nil {
		_ = os.Rename(tmpName, filePath)
	} else {
		_ = os.Remove(tmpName)
	}
}

func (r *verifiedURLRegistry) lookup(filePath, key string) (string, bool) {
	r.ensureLoaded(filePath)
	r.mu.RLock()
	u, ok := r.entries[key]
	r.mu.RUnlock()
	return u, ok
}

type Provider struct {
	agyReg  verifiedURLRegistry
	toolReg verifiedURLRegistry
}

func NewProvider() *Provider {
	return &Provider{}
}

func (p *Provider) Kind() string {
	return config.KindRuntimeDeps
}

func agyRegPath(b providers.Backend, spec config.RouteSpec) string {
	pfx := spec.CachePrefix
	if pfx == "" {
		pfx = "runtime-deps"
	}
	return filepath.Join(b.CacheDir(), pfx, "agy-verified-urls.json")
}

func toolRegPath(b providers.Backend, spec config.RouteSpec) string {
	pfx := spec.CachePrefix
	if pfx == "" {
		pfx = "runtime-deps"
	}
	return filepath.Join(b.CacheDir(), pfx, "tools-verified-urls.json")
}

func codexPkgName(spec config.RouteSpec) string {
	if s := strings.TrimSpace(spec.CodexNPMPackage); s != "" {
		return strings.Trim(s, "/")
	}
	return defaultCodexNPMPkg
}

func caskNameForSpec(spec config.RouteSpec) string {
	if s := strings.TrimSpace(spec.CaskName); s != "" {
		return strings.TrimSuffix(s, ".json")
	}
	return defaultCaskName
}

func toolRepoForSpec(spec config.RouteSpec, id string) string {
	if len(spec.ToolRepositories) > 0 {
		if repo := strings.TrimSpace(spec.ToolRepositories[id]); repo != "" {
			return repo
		}
	}
	return defaultToolRepositories[id]
}

func isValidCodexTarball(spec config.RouteSpec, asset string) bool {
	if !codexTarballRe.MatchString(asset) {
		return false
	}
	pkgBase := path.Base(codexPkgName(spec))
	return strings.HasPrefix(asset, pkgBase+"-")
}

func isAllowedAgyURL(spec config.RouteSpec, rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	if config.IsLoopbackHostname(host) || defaultAllowedAgyHosts[host] {
		return true
	}
	for _, customBase := range []string{spec.BrewCaskAPIBase, spec.AgyExtraManifestURL} {
		if customBase == "" {
			continue
		}
		if cu, cerr := url.Parse(customBase); cerr == nil && strings.EqualFold(cu.Hostname(), host) {
			return true
		}
	}
	for _, extraHost := range spec.AllowedAgyHosts {
		eh := strings.ToLower(strings.TrimSpace(extraHost))
		if eh != "" && (host == eh || strings.HasSuffix(host, "."+eh)) {
			return true
		}
	}
	return false
}

func allowedToolURL(u *url.URL, bases ...string) bool {
	if u == nil || u.User != nil || u.Host == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if config.IsLoopbackHostname(host) {
		return true
	}
	if u.Scheme == "https" && (u.Port() == "" || u.Port() == "443") {
		switch host {
		case "github.com", "objects.githubusercontent.com", "release-assets.githubusercontent.com", "registry.npmjs.org":
			return true
		}
	}
	for _, base := range bases {
		if base == "" {
			continue
		}
		origin, err := url.Parse(base)
		if err == nil && (u.Scheme == "https" || u.Scheme == "http") &&
			u.Scheme == origin.Scheme && strings.EqualFold(u.Host, origin.Host) {
			return true
		}
	}
	return false
}

func withRestrictedRedirectClient(ctx context.Context, b providers.Backend, allowed func(*url.URL) bool) context.Context {
	base := b.BaseHTTPClient()
	if base == nil {
		return ctx
	}
	cloned := *base
	prevCheck := cloned.CheckRedirect
	cloned.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if !allowed(req.URL) {
			return errors.New("runtime tool redirect to untrusted upstream")
		}
		if prevCheck != nil {
			return prevCheck(req, via)
		}
		if len(via) >= 10 {
			return errors.New("too many redirects")
		}
		return nil
	}
	return b.WithUpstreamClient(ctx, &cloned)
}

type npmVersionPayload struct {
	Version string `json:"version"`
	Dist    struct {
		Tarball   string `json:"tarball"`
		Shasum    string `json:"shasum"`
		Integrity string `json:"integrity"`
	} `json:"dist"`
}

func (p *Provider) fetchCodexManifest(ctx context.Context, b providers.Backend, spec config.RouteSpec) (*CodexManifest, error) {
	base := strings.TrimRight(spec.NPMRegistryBase, "/")
	if base == "" {
		return nil, errors.New("npm registry upstream not configured")
	}
	pkgName := codexPkgName(spec)
	routePrefix := spec.Prefix
	if routePrefix == "" {
		routePrefix = "/runtime-deps/"
	}
	var root npmVersionPayload
	if err := b.FetchSmallJSON(ctx, base+"/"+pkgName+"/latest", &root); err != nil {
		return nil, err
	}
	rootAsset := path.Base(root.Dist.Tarball)
	if !isValidCodexTarball(spec, rootAsset) {
		return nil, fmt.Errorf("unexpected codex root tarball %q", rootAsset)
	}

	platforms := make(map[string]CodexDistEntry, len(codexPlatformTargets))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, plat := range codexPlatformTargets {
		plat := plat
		wg.Add(1)
		go func() {
			defer wg.Done()
			platVer := root.Version + "-" + plat
			var pv npmVersionPayload
			if err := b.FetchSmallJSON(ctx, fmt.Sprintf("%s/%s/%s", base, pkgName, platVer), &pv); err != nil {
				return
			}
			asset := path.Base(pv.Dist.Tarball)
			if !isValidCodexTarball(spec, asset) {
				return
			}
			mu.Lock()
			platforms[plat] = CodexDistEntry{
				Version:     pv.Version,
				URL:         routePrefix + "codex/" + asset,
				UpstreamURL: pv.Dist.Tarball,
				Shasum:      pv.Dist.Shasum,
				Integrity:   pv.Dist.Integrity,
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	return &CodexManifest{
		Version: root.Version,
		Package: CodexDistEntry{
			Version:     root.Version,
			URL:         routePrefix + "codex/" + rootAsset,
			UpstreamURL: root.Dist.Tarball,
			Shasum:      root.Dist.Shasum,
			Integrity:   root.Dist.Integrity,
		},
		Platforms: platforms,
	}, nil
}

type brewCaskPayload struct {
	Version    string `json:"version"`
	URL        string `json:"url"`
	SHA256     string `json:"sha256"`
	Variations map[string]struct {
		Version string `json:"version"`
		URL     string `json:"url"`
		SHA256  string `json:"sha256"`
	} `json:"variations"`
}

type agyExtraPayload struct {
	Version   string `json:"version"`
	Platforms map[string]struct {
		URL    string `json:"url"`
		SHA256 string `json:"sha256"`
	} `json:"platforms"`
}

func inferAgyPlatform(variationKey, rawURL string) string {
	vk := strings.ToLower(strings.TrimSpace(variationKey))
	lu := strings.ToLower(rawURL)
	switch {
	case vk == "arm64_linux":
		return "linux-arm64"
	case vk == "x86_64_linux":
		return "linux-x64"
	case strings.HasPrefix(vk, "arm64_"):
		return "darwin-arm64"
	}
	hasLinux := strings.Contains(lu, "linux")
	hasWin := strings.Contains(lu, "windows") || strings.Contains(lu, "win32") || (strings.HasSuffix(lu, ".zip") && strings.Contains(lu, "win"))
	hasDarwin := strings.Contains(lu, "darwin") || strings.Contains(lu, "macos") || strings.Contains(lu, "mac-") || strings.Contains(lu, "/mac/")
	hasArm64 := strings.Contains(lu, "arm64") || strings.Contains(lu, "aarch64")
	hasX64 := strings.Contains(lu, "x86_64") || strings.Contains(lu, "amd64") || strings.Contains(lu, "x64")
	switch {
	case hasLinux && hasArm64:
		return "linux-arm64"
	case hasLinux && hasX64:
		return "linux-x64"
	case hasWin && hasArm64:
		return "win32-arm64"
	case hasWin && hasX64:
		return "win32-x64"
	case hasDarwin && hasArm64:
		return "darwin-arm64"
	case hasDarwin && hasX64:
		return "darwin-x64"
	}
	if vk != "" && !strings.Contains(vk, "linux") {
		return "darwin-x64"
	}
	if vk == "" {
		return "darwin-arm64"
	}
	return ""
}

func sanitizeAgyFilename(rawURL, platform string) string {
	if parsed, err := url.Parse(rawURL); err == nil {
		base := path.Base(parsed.Path)
		if agyAssetNameRe.MatchString(base) && base != "." && base != "/" {
			return base
		}
	}
	if strings.HasPrefix(platform, "win32-") {
		return "agy-" + platform + ".zip"
	}
	return "agy-" + platform + ".tar.gz"
}

func (p *Provider) fetchAgyManifest(ctx context.Context, b providers.Backend, spec config.RouteSpec) (*AgyManifest, map[string]string, error) {
	platforms := make(map[string]AgyPlatformEntry)
	additions := make(map[string]string)
	var cleanVersion, rawVersion string
	routePrefix := spec.Prefix
	if routePrefix == "" {
		routePrefix = "/runtime-deps/"
	}

	record := func(plat, rawURL, sha string) {
		sha = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(sha), "sha256:"))
		rawURL = strings.TrimSpace(rawURL)
		if !agyPlatformRe.MatchString(plat) || !sha256HexRe.MatchString(sha) || !isAllowedAgyURL(spec, rawURL) {
			return
		}
		if _, exists := platforms[plat]; exists {
			return
		}
		assetName := sanitizeAgyFilename(rawURL, plat)
		platforms[plat] = AgyPlatformEntry{
			URL:         fmt.Sprintf("%sagy/%s/%s/%s", routePrefix, plat, sha, assetName),
			UpstreamURL: rawURL,
			SHA256:      sha,
		}
		additions[plat+"/"+sha] = rawURL
	}

	if base := strings.TrimRight(spec.BrewCaskAPIBase, "/"); base != "" {
		caskName := caskNameForSpec(spec)
		var cask brewCaskPayload
		if err := b.FetchSmallJSON(ctx, base+"/"+caskName+".json", &cask); err == nil && cask.Version != "" {
			rawVersion = cask.Version
			cleanVersion = strings.SplitN(cask.Version, ",", 2)[0]
			if cask.URL != "" && cask.SHA256 != "" {
				record(inferAgyPlatform("", cask.URL), cask.URL, cask.SHA256)
			}
			for vk, v := range cask.Variations {
				u := v.URL
				if u == "" {
					u = cask.URL
				}
				sh := v.SHA256
				if sh == "" {
					sh = cask.SHA256
				}
				record(inferAgyPlatform(vk, u), u, sh)
			}
		}
	}

	if extraURL := strings.TrimSpace(spec.AgyExtraManifestURL); extraURL != "" {
		var extra agyExtraPayload
		if err := b.FetchSmallJSON(ctx, extraURL, &extra); err == nil {
			if cleanVersion == "" && extra.Version != "" {
				cleanVersion = extra.Version
				rawVersion = extra.Version
			}
			for plat, entry := range extra.Platforms {
				record(plat, entry.URL, entry.SHA256)
			}
		}
	}

	if cleanVersion == "" || len(platforms) == 0 {
		return nil, nil, errors.New("no verified agy platform artifacts resolved")
	}
	return &AgyManifest{
		Version:    cleanVersion,
		RawVersion: rawVersion,
		Platforms:  platforms,
	}, additions, nil
}

type githubToolAsset struct {
	Name   string `json:"name"`
	URL    string `json:"browser_download_url"`
	Digest string `json:"digest"`
}

type githubToolRelease struct {
	Tag        string            `json:"tag_name"`
	Draft      bool              `json:"draft"`
	Prerelease bool              `json:"prerelease"`
	Assets     []githubToolAsset `json:"assets"`
}

func isSafeToolAsset(name string) bool {
	return toolAssetNameRe.MatchString(name) && !strings.Contains(name, "..")
}

func toolAssetPlatform(id, name string) (platform string, priority int) {
	switch id {
	case "officecli":
		if m := officeToolAssetRe.FindStringSubmatch(name); m != nil {
			return runtimeToolOS[m[1]] + "-" + runtimeToolArch[m[2]], 0
		}
		return "", 0
	case "jq":
		if m := jqToolAssetRe.FindStringSubmatch(name); m != nil {
			return runtimeToolOS[m[1]] + "-" + runtimeToolArch[m[2]], 0
		}
		return "", 0
	case "gh":
		if m := ghToolAssetRe.FindStringSubmatch(name); m != nil {
			return runtimeToolOS[m[1]] + "-" + runtimeToolArch[m[2]], 0
		}
		return "", 0
	}
	m := toolAssetTargetRe.FindStringSubmatch(name)
	if m == nil {
		return "", 0
	}
	prefix, arch, target := m[1], m[2], m[3]
	switch id {
	case "rg":
		if prefix != "ripgrep" && !strings.HasPrefix(prefix, "ripgrep-") {
			return "", 0
		}
	case "fd":
		if prefix != "fd" && !strings.HasPrefix(prefix, "fd-v") {
			return "", 0
		}
	case "xberg":
		if prefix != "xberg-cli" && prefix != "xberg" {
			return "", 0
		}
	default:
		if prefix != id && !strings.HasPrefix(prefix, id+"-v") && !strings.HasPrefix(prefix, id+"-") {
			return "", 0
		}
	}
	if (id == "rtk" || id == "uv" || id == "typst") && prefix != id {
		return "", 0
	}
	if target == "unknown-linux-musl" || target == "pc-windows-gnu" || target == "pc-windows-gnullvm" {
		priority = 1
	}
	return runtimeToolOS[target] + "-" + runtimeToolArch[arch], priority
}

func fetchToolChecksums(ctx context.Context, b providers.Backend, targetURL, assetName string) map[string]string {
	sums := make(map[string]string)
	resp, err := b.OpenUpstream(ctx, targetURL, "", "", nil)
	if err != nil {
		return sums
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return sums
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, runtimeChecksumLimit+1))
	if err != nil || len(raw) > runtimeChecksumLimit {
		return sums
	}
	if sha := strings.ToLower(strings.TrimSpace(string(raw))); assetName != "" && sha256HexRe.MatchString(sha) {
		sums[assetName] = sha
		return sums
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		var name, sha string
		if m := bsdChecksumRe.FindStringSubmatch(line); m != nil {
			name, sha = m[1], m[2]
		} else if fields := strings.Fields(line); len(fields) == 2 {
			sha, name = fields[0], strings.TrimPrefix(fields[1], "*")
		}
		name = strings.TrimPrefix(name, "./")
		sha = strings.ToLower(sha)
		if isSafeToolAsset(name) && sha256HexRe.MatchString(sha) {
			sums[name] = sha
		}
	}
	return sums
}

func resolveGitHubToolAssets(ctx context.Context, b providers.Backend, spec config.RouteSpec, id string, releaseAssets []githubToolAsset, allowed func(*url.URL) bool) (map[string]ToolPlatformEntry, map[string]string) {
	assets := make(map[string]githubToolAsset)
	for _, asset := range releaseAssets {
		u, err := url.Parse(asset.URL)
		if err == nil && allowed(u) && isSafeToolAsset(asset.Name) {
			assets[asset.Name] = asset
		}
	}
	type candidate struct {
		asset    githubToolAsset
		platform string
		priority int
	}
	var candidates []candidate
	for name, asset := range assets {
		if plat, prio := toolAssetPlatform(id, name); plat != "" {
			candidates = append(candidates, candidate{asset, plat, prio})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].priority != candidates[j].priority {
			return candidates[i].priority < candidates[j].priority
		}
		return candidates[i].asset.Name < candidates[j].asset.Name
	})

	platforms := make(map[string]ToolPlatformEntry)
	entries := make(map[string]string)
	var sums map[string]string
	for _, cand := range candidates {
		asset, platform := cand.asset, cand.platform
		if _, found := platforms[platform]; found {
			continue
		}
		sha := strings.ToLower(strings.TrimPrefix(asset.Digest, "sha256:"))
		if asset.Digest == "" {
			if sidecar, ok := assets[asset.Name+".sha256"]; ok {
				sha = fetchToolChecksums(ctx, b, sidecar.URL, asset.Name)[asset.Name]
			}
			if sha == "" {
				if sums == nil {
					sums = make(map[string]string)
					for _, cname := range []string{"SHA256SUMS", "sha256.sum", "sha256sum.txt", "checksums.txt"} {
						if agg, ok := assets[cname]; ok {
							sums = fetchToolChecksums(ctx, b, agg.URL, "")
							break
						}
					}
				}
				sha = sums[asset.Name]
			}
		}
		if !sha256HexRe.MatchString(sha) || (asset.Digest != "" && !strings.HasPrefix(asset.Digest, "sha256:")) {
			continue
		}
		key := id + "/" + platform + "/" + sha
		platforms[platform] = ToolPlatformEntry{
			URL:         spec.Prefix + "tools/" + key + "/" + url.PathEscape(asset.Name),
			UpstreamURL: asset.URL,
			SHA256:      sha,
		}
		entries[key] = asset.URL
	}
	return platforms, entries
}

func fetchMineruTool(ctx context.Context, b providers.Backend, spec config.RouteSpec) *ToolManifest {
	npmBase := strings.TrimRight(spec.NPMRegistryBase, "/")
	if npmBase == "" {
		return nil
	}
	baseURL := npmBase + "/" + mineruToolID + "/"
	parsedBase, err := url.Parse(baseURL)
	if err != nil {
		return nil
	}
	ctx = withRestrictedRedirectClient(ctx, b, func(u *url.URL) bool {
		return u != nil && u.User == nil && u.Scheme == parsedBase.Scheme &&
			strings.EqualFold(u.Host, parsedBase.Host) && strings.HasPrefix(u.Path, parsedBase.Path) &&
			path.Clean(u.Path) == u.Path
	})
	var meta npmVersionPayload
	if err := b.FetchSmallJSON(ctx, baseURL+"latest", &meta); err != nil || !mineruVersionRe.MatchString(meta.Version) {
		return nil
	}
	asset := mineruToolID + "-" + meta.Version + ".tgz"
	upstream, err := url.Parse(meta.Dist.Tarball)
	canonical, _ := url.Parse(baseURL + "-/" + url.PathEscape(asset))
	if err != nil || canonical == nil || upstream.User != nil || upstream.Scheme != canonical.Scheme ||
		!strings.EqualFold(upstream.Host, canonical.Host) || upstream.Path != canonical.Path || !isSafeToolAsset(asset) {
		return nil
	}
	return &ToolManifest{
		Version: meta.Version,
		Kind:    "npm",
		Package: &CodexDistEntry{
			Version:     meta.Version,
			URL:         spec.Prefix + mineruToolID + "/" + url.PathEscape(asset),
			UpstreamURL: meta.Dist.Tarball,
			Shasum:      meta.Dist.Shasum,
			Integrity:   meta.Dist.Integrity,
		},
	}
}

func fetchGitHubTool(ctx context.Context, b providers.Backend, spec config.RouteSpec, id string) (*ToolManifest, map[string]string) {
	base := strings.TrimRight(spec.GitHubAPIBase, "/")
	if base == "" {
		base = config.DefaultHTTPSOrigin("api.github.com")
	}
	repo := toolRepoForSpec(spec, id)
	if repo == "" {
		return nil, nil
	}
	allowed := func(u *url.URL) bool {
		return allowedToolURL(u, base, spec.NPMRegistryBase)
	}
	ctx = withRestrictedRedirectClient(ctx, b, allowed)
	var release githubToolRelease
	if err := b.FetchSmallJSON(ctx, base+"/repos/"+repo+"/releases/latest", &release); err != nil ||
		release.Tag == "" || release.Draft || release.Prerelease {
		return nil, nil
	}
	platforms, entries := resolveGitHubToolAssets(ctx, b, spec, id, release.Assets, allowed)
	if id == "xberg" && spec.XbergDarwinRepository != "" {
		tag := "runtime-deps-xberg-" + release.Tag
		var darwin githubToolRelease
		endpoint := base + "/repos/" + spec.XbergDarwinRepository + "/releases/tags/" + url.PathEscape(tag)
		if err := b.FetchSmallJSON(ctx, endpoint, &darwin); err == nil &&
			darwin.Tag == tag && !darwin.Draft && !darwin.Prerelease {
			var archives []githubToolAsset
			for _, asset := range darwin.Assets {
				switch strings.TrimSuffix(asset.Name, ".sha256") {
				case "xberg-cli-aarch64-apple-darwin.tar.gz", "xberg-cli-x86_64-apple-darwin.tar.gz":
					archives = append(archives, asset)
				}
			}
			dPlats, dEntries := resolveGitHubToolAssets(ctx, b, spec, id, archives, allowed)
			for plat, entry := range dPlats {
				platforms[plat] = entry
			}
			for k, up := range dEntries {
				entries[k] = up
			}
		}
	}
	if len(platforms) == 0 {
		return nil, nil
	}
	ver := strings.TrimPrefix(strings.TrimPrefix(release.Tag, "jq-"), "v")
	return &ToolManifest{Version: ver, Kind: "github_release", Platforms: platforms}, entries
}

func fetchAllTools(ctx context.Context, b providers.Backend, spec config.RouteSpec) (map[string]*ToolManifest, map[string]string) {
	type resItem struct {
		id       string
		manifest *ToolManifest
		entries  map[string]string
	}
	jobs := make(chan string, len(spec.EnabledTools))
	seen := make(map[string]bool)
	for _, rawID := range spec.EnabledTools {
		id := strings.TrimSpace(rawID)
		if id == "" || id == "codex" || id == "agy" || seen[id] {
			continue
		}
		if id == mineruToolID || toolRepoForSpec(spec, id) != "" {
			jobs <- id
			seen[id] = true
		}
	}
	close(jobs)
	count := len(jobs)
	if count == 0 {
		return nil, nil
	}
	results := make(chan resItem, count)
	for range min(runtimeToolWorkers, count) {
		go func() {
			for id := range jobs {
				tctx, cancel := context.WithTimeout(ctx, runtimeToolTimeout)
				item := resItem{id: id}
				if id == mineruToolID {
					item.manifest = fetchMineruTool(tctx, b, spec)
				} else {
					item.manifest, item.entries = fetchGitHubTool(tctx, b, spec, id)
				}
				cancel()
				results <- item
			}
		}()
	}
	tools := make(map[string]*ToolManifest)
	entries := make(map[string]string)
	for range count {
		r := <-results
		if r.manifest != nil {
			tools[r.id] = r.manifest
			for k, v := range r.entries {
				entries[k] = v
			}
		}
	}
	return tools, entries
}

func (p *Provider) ensureManifest(ctx context.Context, b providers.Backend, spec config.RouteSpec, forceRefresh bool) (*Manifest, error) {
	cacheKey := filepath.Join(spec.CachePrefix, "manifest.json")
	if !forceRefresh {
		if dataPath, _, fresh, _ := b.ReadFreshOrStale(cacheKey); fresh {
			if raw, err := os.ReadFile(dataPath); err == nil {
				var parsed Manifest
				if json.Unmarshal(raw, &parsed) == nil {
					return &parsed, nil
				}
			}
		}
	}

	var built *Manifest
	err := b.DoSingleFlight(cacheKey, func() error {
		if !forceRefresh {
			if dataPath, _, nowFresh, _ := b.ReadFreshOrStale(cacheKey); nowFresh {
				if raw, err := os.ReadFile(dataPath); err == nil {
					var parsed Manifest
					if json.Unmarshal(raw, &parsed) == nil {
						built = &parsed
						return nil
					}
				}
			}
		}

		tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		var wg sync.WaitGroup
		var codexMan *CodexManifest
		var codexErr error
		var agyMan *AgyManifest
		var agyAdditions map[string]string
		var agyErr error
		var tools map[string]*ToolManifest
		var toolAdditions map[string]string

		wg.Add(3)
		go func() {
			defer wg.Done()
			if strings.TrimSpace(spec.NPMRegistryBase) != "" {
				codexMan, codexErr = p.fetchCodexManifest(tctx, b, spec)
			}
		}()
		go func() {
			defer wg.Done()
			if strings.TrimSpace(spec.BrewCaskAPIBase) != "" || strings.TrimSpace(spec.AgyExtraManifestURL) != "" {
				agyMan, agyAdditions, agyErr = p.fetchAgyManifest(tctx, b, spec)
			}
		}()
		go func() {
			defer wg.Done()
			tools, toolAdditions = fetchAllTools(tctx, b, spec)
		}()
		wg.Wait()

		if prevPath, _, _, hasPrev := b.ReadFreshOrStale(cacheKey); hasPrev {
			if rawPrev, rerr := os.ReadFile(prevPath); rerr == nil {
				var parsedPrev Manifest
				if json.Unmarshal(rawPrev, &parsedPrev) == nil {
					if codexMan == nil && parsedPrev.CodexCLI != nil {
						codexMan = parsedPrev.CodexCLI
					}
					if agyMan == nil && parsedPrev.AgyCLI != nil {
						agyMan = parsedPrev.AgyCLI
					}
					if len(parsedPrev.Tools) > 0 {
						if tools == nil {
							tools = make(map[string]*ToolManifest, len(parsedPrev.Tools))
						}
						for id, pt := range parsedPrev.Tools {
							if tools[id] == nil && pt != nil {
								tools[id] = pt
							}
						}
					}
				}
			}
		}

		if codexMan == nil && agyMan == nil && len(tools) == 0 {
			return fmt.Errorf("runtime_deps discovery failed: codex=%v; agy=%v", codexErr, agyErr)
		}
		p.agyReg.recordAll(agyRegPath(b, spec), agyAdditions)
		p.toolReg.recordAll(toolRegPath(b, spec), toolAdditions)

		mf := &Manifest{
			Schema:      "opl_runtime_deps_mirror_manifest.v1",
			GeneratedAt: time.Now().UTC().Format(time.RFC3339),
			CodexCLI:    codexMan,
			AgyCLI:      agyMan,
			Tools:       tools,
		}
		raw, merr := json.Marshal(mf)
		if merr != nil {
			return merr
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
		if cerr := b.CommitBytes(cacheKey, raw, newMeta); cerr != nil {
			return cerr
		}
		built = mf
		return nil
	})
	return built, err
}

func (p *Provider) ServeRoute(b providers.Backend, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	codexNPMPrefix := "npm/" + codexPkgName(spec) + "/"
	switch {
	case rel == "manifest.json":
		cacheKey := filepath.Join(spec.CachePrefix, "manifest.json")
		dataPath, meta, fresh, stale := b.ReadFreshOrStale(cacheKey)
		if fresh {
			b.ServeLocalFile(w, r, dataPath, meta, "HIT")
			return
		}
		if stale && b.EnableSWR() {
			b.ServeLocalFile(w, r, dataPath, meta, "STALE")
			b.SubmitBackground(func(bg context.Context) {
				tctx, cancel := context.WithTimeout(bg, 30*time.Second)
				defer cancel()
				_, _ = p.ensureManifest(tctx, b, spec, true)
			})
			return
		}
		if _, err := p.ensureManifest(r.Context(), b, spec, true); err == nil {
			dataPath, meta, _, _ = b.ReadFreshOrStale(cacheKey)
			b.ServeLocalFile(w, r, dataPath, meta, "MISS")
			return
		} else if stale {
			b.ServeLocalFile(w, r, dataPath, meta, "STALE")
			return
		} else {
			providers.WriteJSONError(w, http.StatusBadGateway, "runtime_deps_failed", err.Error())
			return
		}

	case strings.HasPrefix(rel, codexNPMPrefix):
		selector := strings.TrimPrefix(rel, codexNPMPrefix)
		if strings.TrimSpace(spec.NPMRegistryBase) == "" || !codexVersionRe.MatchString(selector) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid codex version selector")
			return
		}
		immutable := selector != "latest"
		ttl := 2 * time.Minute
		if immutable {
			ttl = immutableBlobTTL
		}
		upstreamURL := fmt.Sprintf("%s/%s/%s", strings.TrimRight(spec.NPMRegistryBase, "/"), codexPkgName(spec), selector)
		cacheKey := filepath.Join(spec.CachePrefix, "npm", "codex", selector+".json")
		b.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          ttl,
			Immutable:    immutable,
			ExtraHeaders: map[string]string{"Accept": "application/json"},
			TierOverride: spec.Tier,
		})

	case strings.HasPrefix(rel, "codex/"):
		asset := strings.TrimPrefix(rel, "codex/")
		if strings.TrimSpace(spec.NPMRegistryBase) == "" || !isValidCodexTarball(spec, asset) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid codex tarball name")
			return
		}
		upstreamURL := fmt.Sprintf("%s/%s/-/%s", strings.TrimRight(spec.NPMRegistryBase, "/"), codexPkgName(spec), asset)
		cacheKey := filepath.Join(spec.CachePrefix, "codex", asset)
		b.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          immutableBlobTTL,
			Immutable:    true,
			TierOverride: spec.Tier,
		})

	case strings.HasPrefix(rel, "agy/"):
		parts := strings.Split(strings.TrimPrefix(rel, "agy/"), "/")
		if len(parts) != 3 {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid agy archive path")
			return
		}
		platform, shaHex, assetName := parts[0], strings.ToLower(parts[1]), parts[2]
		if !agyPlatformRe.MatchString(platform) || !sha256HexRe.MatchString(shaHex) || !agyAssetNameRe.MatchString(assetName) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid agy archive parameters")
			return
		}
		upstreamURL, ok := p.agyReg.lookup(agyRegPath(b, spec), platform+"/"+shaHex)
		if !ok {
			if _, err := p.ensureManifest(r.Context(), b, spec, false); err == nil {
				upstreamURL, ok = p.agyReg.lookup(agyRegPath(b, spec), platform+"/"+shaHex)
			}
		}
		if !ok || !isAllowedAgyURL(spec, upstreamURL) {
			providers.WriteJSONError(w, http.StatusNotFound, "unregistered_agy_digest", "agy archive digest is not registered in trusted manifest")
			return
		}
		cacheKey := filepath.Join(spec.CachePrefix, "agy", "blobs", shaHex, assetName)
		b.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          immutableBlobTTL,
			Immutable:    true,
			ExpectedSHA:  shaHex,
			TierOverride: spec.Tier,
		})

	case strings.HasPrefix(rel, "tools/"):
		parts := strings.Split(strings.TrimPrefix(rel, "tools/"), "/")
		if len(parts) != 4 {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid runtime tool archive path")
			return
		}
		id, platform, sha, asset := parts[0], parts[1], strings.ToLower(parts[2]), parts[3]
		if toolRepoForSpec(spec, id) == "" || !agyPlatformRe.MatchString(platform) || !sha256HexRe.MatchString(sha) || !isSafeToolAsset(asset) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid runtime tool archive parameters")
			return
		}
		upstreamURL, ok := p.toolReg.lookup(toolRegPath(b, spec), id+"/"+platform+"/"+sha)
		if !ok {
			if _, err := p.ensureManifest(r.Context(), b, spec, false); err == nil {
				upstreamURL, ok = p.toolReg.lookup(toolRegPath(b, spec), id+"/"+platform+"/"+sha)
			}
		}
		allowed := func(u *url.URL) bool {
			return allowedToolURL(u, spec.GitHubAPIBase, spec.NPMRegistryBase)
		}
		parsedUp, err := url.Parse(upstreamURL)
		if !ok || err != nil || !allowed(parsedUp) {
			providers.WriteJSONError(w, http.StatusNotFound, "unregistered_tool_digest", "tool archive is not registered in trusted release metadata")
			return
		}
		r = r.WithContext(withRestrictedRedirectClient(r.Context(), b, allowed))
		cacheKey := filepath.Join(spec.CachePrefix, "tools", id, platform, sha)
		b.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
			CacheKey:        cacheKey,
			UpstreamURL:     upstreamURL,
			TTL:             immutableBlobTTL,
			Immutable:       true,
			ExpectedSHA:     sha,
			TierOverride:    spec.Tier,
			ExpireImmutable: true,
		})

	case strings.HasPrefix(rel, "npm/"+mineruToolID+"/"):
		selector := strings.TrimPrefix(rel, "npm/"+mineruToolID+"/")
		if strings.TrimSpace(spec.NPMRegistryBase) == "" || (selector != "latest" && !mineruVersionRe.MatchString(selector)) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid MinerU npm selector")
			return
		}
		ttl := 2 * time.Minute
		immutable := selector != "latest"
		if immutable {
			ttl = immutableBlobTTL
		}
		upstreamURL := strings.TrimRight(spec.NPMRegistryBase, "/") + "/" + mineruToolID + "/" + url.PathEscape(selector)
		cacheKey := filepath.Join(spec.CachePrefix, "npm", mineruToolID, selector+".json")
		b.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          ttl,
			Immutable:    immutable,
			ExtraHeaders: map[string]string{"Accept": "application/json"},
			TierOverride: spec.Tier,
		})

	case strings.HasPrefix(rel, mineruToolID+"/"):
		asset := strings.TrimPrefix(rel, mineruToolID+"/")
		ver := strings.TrimSuffix(strings.TrimPrefix(asset, mineruToolID+"-"), ".tgz")
		if strings.TrimSpace(spec.NPMRegistryBase) == "" || !isSafeToolAsset(asset) || asset != mineruToolID+"-"+ver+".tgz" || !mineruVersionRe.MatchString(ver) {
			providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid MinerU npm tarball name")
			return
		}
		upstreamURL := strings.TrimRight(spec.NPMRegistryBase, "/") + "/" + mineruToolID + "/-/" + url.PathEscape(asset)
		cacheKey := filepath.Join(spec.CachePrefix, mineruToolID, asset)
		b.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          immutableBlobTTL,
			Immutable:    true,
			TierOverride: spec.Tier,
		})

	default:
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "runtime-deps route not found")
	}
}

func (p *Provider) DiscoverPrewarmTargets(ctx context.Context, b providers.Backend, cr *config.CompiledRoute, forceRefresh bool) ([]providers.PrewarmTarget, bool, error) {
	spec := cr.Spec
	cacheKey := filepath.Join(spec.CachePrefix, "manifest.json")
	_, _, wasFresh, _ := b.ReadFreshOrStale(cacheKey)
	man, err := p.ensureManifest(ctx, b, spec, forceRefresh)
	if err != nil || man == nil {
		return nil, wasFresh, err
	}

	pfx := spec.Prefix
	codexPkg := codexPkgName(spec)
	var items []providers.PrewarmTarget

	if man.CodexCLI != nil {
		items = append(items, providers.PrewarmTarget{CleanPath: pfx + "npm/" + codexPkg + "/latest", ForceMutable: true, Optional: true})
		if man.CodexCLI.Version != "" {
			items = append(items, providers.PrewarmTarget{CleanPath: pfx + "npm/" + codexPkg + "/" + man.CodexCLI.Version, Optional: true})
		}
		if man.CodexCLI.Package.URL != "" {
			items = append(items, providers.PrewarmTarget{CleanPath: man.CodexCLI.Package.URL})
		}
		platKeys := make([]string, 0, len(man.CodexCLI.Platforms))
		for k := range man.CodexCLI.Platforms {
			platKeys = append(platKeys, k)
		}
		sort.Strings(platKeys)
		for _, plat := range platKeys {
			entry := man.CodexCLI.Platforms[plat]
			if entry.Version != "" {
				items = append(items, providers.PrewarmTarget{CleanPath: pfx + "npm/" + codexPkg + "/" + entry.Version, Optional: true})
			}
			if entry.URL != "" {
				items = append(items, providers.PrewarmTarget{CleanPath: entry.URL})
			}
		}
	}

	if man.AgyCLI != nil {
		platKeys := make([]string, 0, len(man.AgyCLI.Platforms))
		for k := range man.AgyCLI.Platforms {
			platKeys = append(platKeys, k)
		}
		sort.Strings(platKeys)
		for _, plat := range platKeys {
			entry := man.AgyCLI.Platforms[plat]
			if entry.URL != "" {
				items = append(items, providers.PrewarmTarget{CleanPath: entry.URL})
			}
		}
	}

	if len(man.Tools) > 0 {
		toolIDs := make([]string, 0, len(man.Tools))
		for id := range man.Tools {
			toolIDs = append(toolIDs, id)
		}
		sort.Strings(toolIDs)
		primaryPlats := []string{"darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "win32-x64"}
		for _, id := range toolIDs {
			tm := man.Tools[id]
			if tm == nil {
				continue
			}
			if tm.Package != nil && tm.Package.URL != "" {
				items = append(items, providers.PrewarmTarget{CleanPath: tm.Package.URL, Optional: true})
			}
			for _, plat := range primaryPlats {
				if entry, ok := tm.Platforms[plat]; ok && entry.URL != "" {
					items = append(items, providers.PrewarmTarget{CleanPath: entry.URL, Optional: true})
				}
			}
		}
	}
	return items, wasFresh && !forceRefresh, nil
}
