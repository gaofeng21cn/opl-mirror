package config

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

//go:embed default_routes.json
var embeddedDefaultRoutes []byte

const (
	SchemaV1          = "opl_dl_routes.v1"
	SchemaDLCacheV2   = "dl_cache_routes.v2"
	SchemaV2          = "opl_mirror_routes.v2"
	KindRawTree       = "raw_tree"
	KindOCIPublic     = "oci_public"
	KindGitHubRelease = "github_release"
	KindChannels      = "opl_channels"
	KindChannelsAlias = "channels"
	KindRuntimeDeps   = "runtime_deps"
	KindTemplate      = "template"
)

var (
	RouteIDRe             = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,127}$`)
	SingleSegmentRe       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$`)
	TemplatePlaceholderRe = regexp.MustCompile(`\$\{([A-Za-z0-9_]+)\}`)
)

type SiteConfig struct {
	PublicOrigin    string `json:"public_origin,omitempty"`
	RootRedirectURL string `json:"root_redirect_url,omitempty"`
	GitHubAPIBase   string `json:"github_api_base,omitempty"`
	GitHubWebBase   string `json:"github_web_base,omitempty"`
	DefaultOwner    string `json:"default_owner,omitempty"`
	UserAgent       string `json:"user_agent,omitempty"`
	LegacyHeaders   *bool  `json:"legacy_headers,omitempty"`
}

type DirectDownloadSpec struct {
	ID            string   `json:"id"`
	Aliases       []string `json:"aliases,omitempty"`
	Product       string   `json:"product"`
	Owner         string   `json:"owner,omitempty"`
	Repo          string   `json:"repo"`
	RoutePrefix   string   `json:"route_prefix"`
	TagPrefix     string   `json:"tag_prefix,omitempty"`
	UseAtomFeed   bool     `json:"use_atom_feed,omitempty"`
	Prewarm       *bool    `json:"prewarm,omitempty"`
	AssetPatterns []string `json:"asset_patterns"`
}

type PrewarmConfig struct {
	Workers int               `json:"workers,omitempty"`
	Tasks   []PrewarmTaskSpec `json:"tasks,omitempty"`
}

type PrewarmTaskSpec struct {
	Kind             string   `json:"kind"`
	Paths            []string `json:"paths,omitempty"`
	Path             string   `json:"path,omitempty"`
	SourcePath       string   `json:"source_path,omitempty"`
	VersionRegex     string   `json:"version_regex,omitempty"`
	DefaultVersion   string   `json:"default_version,omitempty"`
	ExtractRegex     string   `json:"extract_regex,omitempty"`
	TargetTemplates  []string `json:"target_templates,omitempty"`
	SnapshotPrefix   string   `json:"snapshot_prefix,omitempty"`
	ArchivePrefixes  []string `json:"archive_prefixes,omitempty"`
	AssetPrefix      string   `json:"asset_prefix,omitempty"`
	TriggerRepo      string   `json:"trigger_repo,omitempty"`
	CommitAPIPath    string   `json:"commit_api_path,omitempty"`
	Repos            []string `json:"repos,omitempty"`
	APIPathTemplate  string   `json:"api_path_template,omitempty"`
	AtomRepos        []string `json:"atom_repos,omitempty"`
	AtomPathTemplate string   `json:"atom_path_template,omitempty"`
	ReleaseAPIPath   string   `json:"release_api_path,omitempty"`
	RoutePrefix      string   `json:"route_prefix,omitempty"`
	ExtraManifests   []string `json:"extra_manifests,omitempty"`
	AssetRegex       string   `json:"asset_regex,omitempty"`
}

type File struct {
	Schema          string               `json:"schema"`
	Site            SiteConfig           `json:"site,omitempty"`
	DirectDownloads []DirectDownloadSpec `json:"direct_downloads,omitempty"`
	Prewarm         PrewarmConfig        `json:"prewarm,omitempty"`
	Routes          []RouteSpec          `json:"routes"`
}

type RouteSpec struct {
	ID      string `json:"id"`
	Product string `json:"product"`
	Kind    string `json:"kind"`

	Prefix      string `json:"prefix,omitempty"`
	TokenPath   string `json:"token_path,omitempty"`
	CachePrefix string `json:"cache_prefix,omitempty"`

	UpstreamBase string `json:"upstream_base,omitempty"`
	Owner        string `json:"owner,omitempty"`

	// raw_tree fields
	ExactPaths          []string `json:"exact_paths,omitempty"`
	AllowedPrefixes     []string `json:"allowed_prefixes,omitempty"`
	ImmutableRegex      string   `json:"immutable_regex,omitempty"`
	ImmutableTTLSeconds int64    `json:"immutable_ttl_seconds,omitempty"`
	ShortTTLPaths       []string `json:"short_ttl_paths,omitempty"`
	ShortTTLSeconds     int64    `json:"short_ttl_seconds,omitempty"`
	DefaultTTLSeconds   int64    `json:"default_ttl_seconds,omitempty"`

	// oci_public fields
	AllowedRepoRegex   string   `json:"allowed_repo_regex,omitempty"`
	ForbiddenPrefixes  []string `json:"forbidden_prefixes,omitempty"`
	ManifestTTLSeconds int64    `json:"manifest_ttl_seconds,omitempty"`

	// github_release fields
	TagRegex                  string `json:"tag_regex,omitempty"`
	LatestVersionedAssetRegex string `json:"latest_versioned_asset_regex,omitempty"`
	LatestTTLSeconds          int64  `json:"latest_ttl_seconds,omitempty"`
	HeavyTTLSeconds           int64  `json:"heavy_ttl_seconds,omitempty"`
	BypassNightly             bool   `json:"bypass_nightly,omitempty"`
	CalverMigrationMaxMajor   int    `json:"calver_migration_max_major,omitempty"`

	// channels / opl_channels fields
	StableTTLSeconds   int64  `json:"stable_ttl_seconds,omitempty"`
	CanaryTTLSeconds   int64  `json:"canary_ttl_seconds,omitempty"`
	SnapshotTTLSeconds int64  `json:"snapshot_ttl_seconds,omitempty"`
	LocalDir           string `json:"local_dir,omitempty"`
	ExpectedSchema     string `json:"expected_schema,omitempty"`

	// runtime_deps fields
	GitHubAPIBase         string            `json:"github_api_base,omitempty"`
	EnabledTools          []string          `json:"enabled_tools,omitempty"`
	ToolRepositories      map[string]string `json:"tool_repositories,omitempty"`
	CodexNPMPackage       string            `json:"codex_npm_package,omitempty"`
	CaskName              string            `json:"cask_name,omitempty"`
	XbergDarwinRepository string            `json:"xberg_darwin_repository,omitempty"`
	NPMRegistryBase       string            `json:"npm_registry_base,omitempty"`
	BrewCaskAPIBase       string            `json:"brew_cask_api_base,omitempty"`
	AgyExtraManifestURL   string            `json:"agy_extra_manifest_url,omitempty"`
	AllowedAgyHosts       []string          `json:"allowed_agy_hosts,omitempty"`

	// template fields
	Match         string            `json:"match,omitempty"`
	Upstream      string            `json:"upstream,omitempty"`
	CacheKey      string            `json:"cache_key,omitempty"`
	VersionFamily string            `json:"version_family,omitempty"`
	Mode          string            `json:"mode,omitempty"`
	TTLSeconds    int64             `json:"ttl_seconds,omitempty"`
	Immutable     bool              `json:"immutable,omitempty"`
	Tier          string            `json:"tier,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
	ReplaceFrom   string            `json:"replace_from,omitempty"`
	ReplaceTo     string            `json:"replace_to,omitempty"`
}

type Upstreams struct {
	CatalogBase           string
	GHCRBase              string
	DSHPluginsBase        string
	AppReleasesBase       string
	FrameworkReleasesBase string
	NPMRegistryBase       string
	BrewCaskAPIBase       string
	AgyExtraManifestURL   string
	ChannelsBase          string
	LocalChannelsDir      string
	AllowedAgyHosts       []string
}

func FirstNonEmptyEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func DefaultUpstreamsFromEnv() Upstreams {
	return Upstreams{
		AgyExtraManifestURL: FirstNonEmptyEnv("OPL_MIRROR_AGY_EXTRA_MANIFEST_URL", "DL_CACHE_AGY_EXTRA_MANIFEST_URL", "OPL_DL_AGY_EXTRA_MANIFEST_URL"),
		ChannelsBase:        FirstNonEmptyEnv("OPL_MIRROR_CHANNELS_BASE_URL", "DL_CACHE_CHANNELS_BASE_URL", "OPL_DL_CHANNELS_BASE_URL"),
		LocalChannelsDir:    FirstNonEmptyEnv("OPL_MIRROR_LOCAL_CHANNELS_DIR", "DL_CACHE_LOCAL_CHANNELS_DIR", "OPL_DL_LOCAL_CHANNELS_DIR"),
	}
}

func DefaultHTTPSOrigin(host string) string {
	return (&url.URL{Scheme: "https", Host: host}).String()
}

func DefaultEmbedded() (File, error) {
	var cfg File
	if err := json.Unmarshal(embeddedDefaultRoutes, &cfg); err != nil {
		return cfg, fmt.Errorf("decode embedded default_routes.json: %w", err)
	}
	return cfg, nil
}

func LoadFile(filePath string) (File, error) {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return File{}, err
	}
	var cfg File
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return File{}, fmt.Errorf("decode routes file %s: %w", filePath, err)
	}
	return cfg, nil
}

func NormalizeKind(kind string) string {
	if kind == KindChannelsAlias {
		return KindChannels
	}
	return kind
}

func ApplyUpstreams(cfg *File, up Upstreams) {
	for i := range cfg.Routes {
		r := &cfg.Routes[i]
		kind := NormalizeKind(r.Kind)
		switch {
		case kind == KindRawTree && r.CachePrefix == "catalog":
			if up.CatalogBase != "" {
				r.UpstreamBase = up.CatalogBase
			}
		case kind == KindOCIPublic:
			if up.GHCRBase != "" {
				r.UpstreamBase = up.GHCRBase
			}
		case kind == KindGitHubRelease && (r.CachePrefix == "app-releases" || r.CachePrefix == "releases"):
			if up.AppReleasesBase != "" {
				r.UpstreamBase = up.AppReleasesBase
			}
		case kind == KindGitHubRelease && r.CachePrefix == "framework-releases":
			if up.FrameworkReleasesBase != "" {
				r.UpstreamBase = up.FrameworkReleasesBase
			}
		case kind == KindTemplate && r.CachePrefix == "dsh-plugins":
			if up.DSHPluginsBase != "" {
				r.Upstream = strings.TrimRight(up.DSHPluginsBase, "/") + "/${asset}"
			}
		case kind == KindChannels:
			if up.ChannelsBase != "" {
				r.UpstreamBase = up.ChannelsBase
			}
			if up.LocalChannelsDir != "" {
				r.LocalDir = up.LocalChannelsDir
			}
		case kind == KindRuntimeDeps:
			if up.NPMRegistryBase != "" {
				r.NPMRegistryBase = up.NPMRegistryBase
			}
			if up.BrewCaskAPIBase != "" {
				r.BrewCaskAPIBase = up.BrewCaskAPIBase
			}
			if up.AgyExtraManifestURL != "" {
				r.AgyExtraManifestURL = up.AgyExtraManifestURL
			}
			if len(up.AllowedAgyHosts) > 0 {
				r.AllowedAgyHosts = append([]string(nil), up.AllowedAgyHosts...)
			}
		}
	}
}

func ExpandTemplate(tmpl string, vars map[string]string) string {
	return TemplatePlaceholderRe.ReplaceAllStringFunc(tmpl, func(tok string) string {
		name := tok[2 : len(tok)-1]
		return vars[name]
	})
}

func IsSafeCapturedValue(v string) bool {
	if v == "" || strings.Contains(v, "..") || strings.ContainsRune(v, '/') || strings.ContainsRune(v, '\\') || strings.ContainsAny(v, " \t\r\n\x00") {
		return false
	}
	return true
}

func IsSafeRawTreeRelPath(spec RouteSpec, rel string) bool {
	if rel == "" || strings.HasPrefix(rel, "/") || strings.Contains(rel, "..") {
		return false
	}
	for _, ex := range spec.ExactPaths {
		if rel == ex {
			return true
		}
	}
	for _, prefix := range spec.AllowedPrefixes {
		if strings.HasPrefix(rel, prefix) {
			return true
		}
	}
	return false
}

func (cc *CompiledConfig) ResolveCacheKeyForURLPath(urlPath string) (string, bool) {
	if cc == nil {
		return "", false
	}
	cleanPath := path.Clean(urlPath)
	if !strings.HasPrefix(cleanPath, "/") {
		cleanPath = "/" + cleanPath
	}
	for _, cr := range cc.Routes {
		spec := cr.Spec
		switch NormalizeKind(spec.Kind) {
		case KindRawTree:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				if IsSafeRawTreeRelPath(spec, rel) {
					return filepath.Join(spec.CachePrefix, filepath.FromSlash(rel)), true
				}
			}
		case KindGitHubRelease:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rest := strings.TrimPrefix(cleanPath, spec.Prefix)
				trimmed := strings.TrimPrefix(rest, "download/")
				if strings.HasPrefix(trimmed, "latest/download/") {
					trimmed = "latest/" + strings.TrimPrefix(trimmed, "latest/download/")
				}
				parts := strings.Split(trimmed, "/")
				if len(parts) == 2 && SingleSegmentRe.MatchString(parts[1]) {
					tag, asset := parts[0], parts[1]
					if tag == "latest" && cr.LatestVersionedAssetRe != nil {
						if m := cr.LatestVersionedAssetRe.FindStringSubmatch(asset); len(m) == 2 {
							tag = "v" + m[1]
						}
					}
					if tag == "latest" || cr.TagRe.MatchString(tag) {
						return filepath.Join(spec.CachePrefix, tag, asset), true
					}
				}
			}
		case KindChannels:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				cachePrefix := spec.CachePrefix
				if cachePrefix == "" {
					cachePrefix = "channels"
				}
				return filepath.Join(cachePrefix, filepath.FromSlash(rel)), true
			}
		case KindRuntimeDeps:
			if cleanPath == spec.Prefix+"manifest.json" {
				return filepath.Join(spec.CachePrefix, "manifest.json"), true
			}
		case KindTemplate:
			if m := cr.MatchRe.FindStringSubmatch(cleanPath); m != nil {
				vars := make(map[string]string, len(cr.CaptureNames))
				valid := true
				for idx, name := range cr.CaptureNames {
					if name == "" {
						continue
					}
					if !IsSafeCapturedValue(m[idx]) {
						valid = false
						break
					}
					vars[name] = m[idx]
				}
				if valid {
					return filepath.FromSlash(path.Clean(ExpandTemplate(spec.CacheKey, vars))), true
				}
			}
		}
	}
	return "", false
}
