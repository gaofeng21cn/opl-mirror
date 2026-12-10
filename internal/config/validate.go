package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const (
	schemeHTTPS = "https" + "://"
	schemeHTTP  = "http" + "://"
)

type CompiledRoute struct {
	Spec RouteSpec

	// raw_tree
	ExactSet       map[string]bool
	ShortTTLSet    map[string]bool
	ImmutableRegex *regexp.Regexp

	// oci_public
	AllowedRepoRe *regexp.Regexp

	// github_release
	TagRe                  *regexp.Regexp
	LatestVersionedAssetRe *regexp.Regexp

	// template
	MatchRe      *regexp.Regexp
	CaptureNames []string
}

type CompiledDirectDownload struct {
	ID            string
	Product       string
	Owner         string
	Repo          string
	RoutePrefix   string
	TagPrefix     string
	UseAtomFeed   bool
	Prewarm       bool
	AssetPatterns []*regexp.Regexp
}

type CompiledPrewarmTask struct {
	Spec      PrewarmTaskSpec
	VersionRe *regexp.Regexp
	ExtractRe *regexp.Regexp
	AssetRe   *regexp.Regexp
}

type CachePrefixBinding struct {
	Prefix  string
	Product string
	Tier    string
}

type TemplateVersionMatcher struct {
	Re             *regexp.Regexp
	FamilyBase     string
	VerIdx         int
	AssetTarball   bool
	AssetIdx       int
	GroupIdxs      []int
	CalverMaxMajor int
}

type CompiledConfig struct {
	Source               string
	Site                 SiteConfig
	Routes               []*CompiledRoute
	Products             []string
	ByProd               map[string][]string
	Prefixes             []CachePrefixBinding
	ReleaseTrackCaps     map[string]int
	RuntimeCachePrefixes []string
	VersionMatchers      []TemplateVersionMatcher
	DirectDownloads      map[string]CompiledDirectDownload
	DirectDownloadOrder  []string
	PrewarmWorkers       int
	PrewarmTasks         []CompiledPrewarmTask
}

func (cc *CompiledConfig) SiteUserAgent() string {
	if cc != nil && strings.TrimSpace(cc.Site.UserAgent) != "" {
		return strings.TrimSpace(cc.Site.UserAgent)
	}
	return "opl-mirror"
}

func (cc *CompiledConfig) EmitLegacyHeaders() bool {
	if cc == nil || cc.Site.LegacyHeaders == nil {
		return true
	}
	return *cc.Site.LegacyHeaders
}

func (cc *CompiledConfig) ProductAndTierForRel(rel string) (product string, tierOverride string) {
	if cc == nil {
		return "other", ""
	}
	slash := strings.TrimPrefix(filepath.ToSlash(rel), "/")
	for _, b := range cc.Prefixes {
		if slash == b.Prefix || strings.HasPrefix(slash, b.Prefix+"/") {
			return b.Product, b.Tier
		}
	}
	return "other", ""
}

func IsLoopbackHostname(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func IsAllowedUpstreamTemplateURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("empty upstream url")
	}
	var rest string
	var isHTTP bool
	switch {
	case strings.HasPrefix(trimmed, schemeHTTPS):
		rest = strings.TrimPrefix(trimmed, schemeHTTPS)
	case strings.HasPrefix(trimmed, schemeHTTP):
		rest = strings.TrimPrefix(trimmed, schemeHTTP)
		isHTTP = true
	default:
		return fmt.Errorf("upstream %q must start with %s (or loopback %s)", raw, schemeHTTPS, schemeHTTP)
	}
	authority := rest
	if idx := strings.IndexByte(rest, '/'); idx >= 0 {
		authority = rest[:idx]
	}
	if authority == "" || strings.Contains(authority, "${") || strings.ContainsAny(authority, "@ \t\r\n") {
		return fmt.Errorf("upstream %q must have a fixed literal authority without placeholders", raw)
	}
	sample := TemplatePlaceholderRe.ReplaceAllString(trimmed, "sample")
	parsed, err := url.Parse(sample)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil {
		return fmt.Errorf("invalid upstream url template %q", raw)
	}
	if isHTTP && !IsLoopbackHostname(parsed.Hostname()) {
		return fmt.Errorf("plain http upstream %q is only permitted for loopback hosts", raw)
	}
	return nil
}

func isSafeCachePrefix(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "..") || strings.ContainsRune(p, '\\') || strings.ContainsAny(p, " \t\r\n") {
		return false
	}
	return true
}

func validateTemplatePlaceholders(tmpl string, captures map[string]bool) error {
	for _, m := range TemplatePlaceholderRe.FindAllStringSubmatch(tmpl, -1) {
		if !captures[m[1]] {
			return fmt.Errorf("references undefined capture %q", m[1])
		}
	}
	return nil
}

func isVersionCaptureName(name string) bool {
	switch name {
	case "ver", "version", "tag", "ref", "rev":
		return true
	default:
		return false
	}
}

func compileTemplateVersionMatcher(spec RouteSpec, productCalverCaps map[string]int) (TemplateVersionMatcher, bool) {
	isExpandedFeed := strings.Contains(spec.CacheKey, "/expanded_assets/")
	if !spec.Immutable && spec.ImmutableRegex == "" && !isExpandedFeed {
		return TemplateVersionMatcher{}, false
	}
	locs := TemplatePlaceholderRe.FindAllStringSubmatchIndex(spec.CacheKey, -1)
	if len(locs) == 0 {
		return TemplateVersionMatcher{}, false
	}

	var b strings.Builder
	b.WriteByte('^')
	cursor := 0
	verSubIdx := 0
	assetSubIdx := 0
	var groupIdxs []int
	verCharPos := -1

	for idx, loc := range locs {
		b.WriteString(regexp.QuoteMeta(spec.CacheKey[cursor:loc[0]]))
		name := spec.CacheKey[loc[2]:loc[3]]
		b.WriteString(`([^/]+)`)
		subIdx := idx + 1
		switch {
		case verSubIdx == 0 && isVersionCaptureName(name):
			verSubIdx = subIdx
			verCharPos = loc[0]
		case name == "asset" || name == "file":
			assetSubIdx = subIdx
		default:
			if verSubIdx == 0 {
				groupIdxs = append(groupIdxs, subIdx)
			}
		}
		cursor = loc[1]
	}
	b.WriteString(regexp.QuoteMeta(spec.CacheKey[cursor:]))
	b.WriteByte('$')

	re, err := regexp.Compile(b.String())
	if err != nil {
		return TemplateVersionMatcher{}, false
	}
	if verSubIdx > 0 {
		fam := strings.TrimSpace(spec.VersionFamily)
		if fam == "" {
			rawPrefix := strings.Trim(spec.CacheKey[:verCharPos], "/")
			if rawPrefix == "" {
				rawPrefix = spec.CachePrefix
			}
			fam = "tmpl:" + rawPrefix
		}
		return TemplateVersionMatcher{
			Re:             re,
			FamilyBase:     fam,
			VerIdx:         verSubIdx,
			GroupIdxs:      groupIdxs,
			CalverMaxMajor: productCalverCaps[spec.Product],
		}, true
	}
	if assetSubIdx > 0 && (spec.Immutable || strings.Contains(spec.ImmutableRegex, "tgz")) {
		fam := strings.TrimSpace(spec.VersionFamily)
		if fam == "" {
			fam = spec.CachePrefix
		}
		return TemplateVersionMatcher{
			Re:           re,
			FamilyBase:   fam,
			AssetTarball: true,
			AssetIdx:     assetSubIdx,
			GroupIdxs:    groupIdxs,
		}, true
	}
	return TemplateVersionMatcher{}, false
}

func SynthesizeDefaultPrewarmTasks(cfg File) []PrewarmTaskSpec {
	var tasks []PrewarmTaskSpec
	var staticPaths []string
	hasRuntime := false
	for _, r := range cfg.Routes {
		switch NormalizeKind(r.Kind) {
		case KindRawTree:
			candidates := r.ShortTTLPaths
			if len(candidates) == 0 {
				candidates = r.ExactPaths
			}
			for _, p := range candidates {
				staticPaths = append(staticPaths, r.Prefix+strings.TrimPrefix(p, "/"))
			}
		case KindChannels:
			tasks = append(tasks, PrewarmTaskSpec{
				Kind:           "channel_manifest",
				Path:           r.Prefix + "stable/manifest.json",
				SnapshotPrefix: r.Prefix + "snapshots/",
			})
			staticPaths = append(staticPaths, r.Prefix+"canary/manifest.json")
		case KindRuntimeDeps:
			hasRuntime = true
		}
	}
	if len(staticPaths) > 0 {
		tasks = append([]PrewarmTaskSpec{{Kind: "static", Paths: staticPaths}}, tasks...)
	}
	if hasRuntime {
		tasks = append(tasks, PrewarmTaskSpec{Kind: "runtime_deps"})
	}
	if len(cfg.DirectDownloads) > 0 {
		tasks = append(tasks, PrewarmTaskSpec{Kind: "direct_downloads"})
	}
	return tasks
}

func compilePrewarmTasks(rawTasks []PrewarmTaskSpec) ([]CompiledPrewarmTask, error) {
	out := make([]CompiledPrewarmTask, 0, len(rawTasks))
	for i, t := range rawTasks {
		ct := CompiledPrewarmTask{Spec: t}
		if t.VersionRegex != "" {
			re, err := regexp.Compile(t.VersionRegex)
			if err != nil {
				return nil, fmt.Errorf("prewarm task #%d (%s) invalid version_regex: %w", i, t.Kind, err)
			}
			ct.VersionRe = re
		}
		if t.ExtractRegex != "" {
			re, err := regexp.Compile(t.ExtractRegex)
			if err != nil {
				return nil, fmt.Errorf("prewarm task #%d (%s) invalid extract_regex: %w", i, t.Kind, err)
			}
			ct.ExtractRe = re
		}
		if t.AssetRegex != "" {
			re, err := regexp.Compile(t.AssetRegex)
			if err != nil {
				return nil, fmt.Errorf("prewarm task #%d (%s) invalid asset_regex: %w", i, t.Kind, err)
			}
			ct.AssetRe = re
		}
		out = append(out, ct)
	}
	return out, nil
}

func Compile(cfg File, source string) (*CompiledConfig, error) {
	if cfg.Schema != SchemaV1 && cfg.Schema != SchemaDLCacheV2 && cfg.Schema != SchemaV2 {
		return nil, fmt.Errorf("unsupported routes schema %q (want %q, %q, or %q)", cfg.Schema, SchemaV2, SchemaDLCacheV2, SchemaV1)
	}
	if len(cfg.Routes) == 0 {
		return nil, errors.New("routes list cannot be empty")
	}

	seenID := make(map[string]bool, len(cfg.Routes))
	byProd := make(map[string][]string)
	var compiled []*CompiledRoute
	var prefixes []CachePrefixBinding
	releaseTrackCaps := make(map[string]int)
	productCalverCaps := make(map[string]int)
	var runtimeCachePrefixes []string

	for _, spec := range cfg.Routes {
		if !RouteIDRe.MatchString(spec.ID) {
			return nil, fmt.Errorf("invalid route id %q", spec.ID)
		}
		if seenID[spec.ID] {
			return nil, fmt.Errorf("duplicate route id %q", spec.ID)
		}
		seenID[spec.ID] = true

		if !RouteIDRe.MatchString(spec.Product) {
			return nil, fmt.Errorf("route %q has invalid product %q", spec.ID, spec.Product)
		}
		if !isSafeCachePrefix(spec.CachePrefix) {
			return nil, fmt.Errorf("route %q has invalid cache_prefix %q", spec.ID, spec.CachePrefix)
		}
		if spec.Tier != "" && spec.Tier != "hot" && spec.Tier != "heavy" {
			return nil, fmt.Errorf("route %q has invalid tier %q", spec.ID, spec.Tier)
		}

		normKind := NormalizeKind(spec.Kind)
		spec.Kind = normKind
		cr := &CompiledRoute{Spec: spec}

		switch normKind {
		case KindRawTree:
			if !strings.HasPrefix(spec.Prefix, "/") || !strings.HasSuffix(spec.Prefix, "/") {
				return nil, fmt.Errorf("route %q prefix %q must start and end with '/'", spec.ID, spec.Prefix)
			}
			if err := IsAllowedUpstreamTemplateURL(spec.UpstreamBase); err != nil {
				return nil, fmt.Errorf("route %q: %w", spec.ID, err)
			}
			cr.ExactSet = make(map[string]bool, len(spec.ExactPaths))
			for _, p := range spec.ExactPaths {
				cr.ExactSet[p] = true
			}
			cr.ShortTTLSet = make(map[string]bool, len(spec.ShortTTLPaths))
			for _, p := range spec.ShortTTLPaths {
				cr.ShortTTLSet[p] = true
			}
			if spec.ImmutableRegex != "" {
				re, err := regexp.Compile(spec.ImmutableRegex)
				if err != nil {
					return nil, fmt.Errorf("route %q invalid immutable_regex: %w", spec.ID, err)
				}
				cr.ImmutableRegex = re
			}

		case KindOCIPublic:
			if !strings.HasPrefix(spec.Prefix, "/") || !strings.HasSuffix(spec.Prefix, "/") {
				return nil, fmt.Errorf("route %q prefix %q must start and end with '/'", spec.ID, spec.Prefix)
			}
			if err := IsAllowedUpstreamTemplateURL(spec.UpstreamBase); err != nil {
				return nil, fmt.Errorf("route %q: %w", spec.ID, err)
			}
			if spec.Owner == "" || strings.ContainsAny(spec.Owner, "/\\ ") {
				return nil, fmt.Errorf("route %q has invalid owner %q", spec.ID, spec.Owner)
			}
			re, err := regexp.Compile(spec.AllowedRepoRegex)
			if err != nil {
				return nil, fmt.Errorf("route %q invalid allowed_repo_regex: %w", spec.ID, err)
			}
			cr.AllowedRepoRe = re

		case KindGitHubRelease:
			if !strings.HasPrefix(spec.Prefix, "/") || !strings.HasSuffix(spec.Prefix, "/") {
				return nil, fmt.Errorf("route %q prefix %q must start and end with '/'", spec.ID, spec.Prefix)
			}
			if err := IsAllowedUpstreamTemplateURL(spec.UpstreamBase); err != nil {
				return nil, fmt.Errorf("route %q: %w", spec.ID, err)
			}
			re, err := regexp.Compile(spec.TagRegex)
			if err != nil {
				return nil, fmt.Errorf("route %q invalid tag_regex: %w", spec.ID, err)
			}
			cr.TagRe = re
			if spec.LatestVersionedAssetRegex != "" {
				lre, err := regexp.Compile(spec.LatestVersionedAssetRegex)
				if err != nil {
					return nil, fmt.Errorf("route %q invalid latest_versioned_asset_regex: %w", spec.ID, err)
				}
				cr.LatestVersionedAssetRe = lre
			}
			releaseTrackCaps[spec.CachePrefix] = spec.CalverMigrationMaxMajor
			if spec.CalverMigrationMaxMajor > productCalverCaps[spec.Product] {
				productCalverCaps[spec.Product] = spec.CalverMigrationMaxMajor
			}

		case KindChannels:
			if !strings.HasPrefix(spec.Prefix, "/") || !strings.HasSuffix(spec.Prefix, "/") {
				return nil, fmt.Errorf("route %q prefix %q must start and end with '/'", spec.ID, spec.Prefix)
			}
			if spec.UpstreamBase != "" {
				if err := IsAllowedUpstreamTemplateURL(spec.UpstreamBase); err != nil {
					return nil, fmt.Errorf("route %q: %w", spec.ID, err)
				}
			}

		case KindRuntimeDeps:
			if !strings.HasPrefix(spec.Prefix, "/") || !strings.HasSuffix(spec.Prefix, "/") {
				return nil, fmt.Errorf("route %q prefix %q must start and end with '/'", spec.ID, spec.Prefix)
			}
			if spec.GitHubAPIBase == "" {
				if strings.TrimSpace(cfg.Site.GitHubAPIBase) != "" {
					cr.Spec.GitHubAPIBase = strings.TrimSpace(cfg.Site.GitHubAPIBase)
				} else {
					cr.Spec.GitHubAPIBase = DefaultHTTPSOrigin("api.github.com")
				}
			} else if err := IsAllowedUpstreamTemplateURL(spec.GitHubAPIBase); err != nil {
				return nil, fmt.Errorf("route %q github_api_base: %w", spec.ID, err)
			}
			if spec.NPMRegistryBase != "" {
				if err := IsAllowedUpstreamTemplateURL(spec.NPMRegistryBase); err != nil {
					return nil, fmt.Errorf("route %q npm_registry_base: %w", spec.ID, err)
				}
			}
			if spec.BrewCaskAPIBase != "" {
				if err := IsAllowedUpstreamTemplateURL(spec.BrewCaskAPIBase); err != nil {
					return nil, fmt.Errorf("route %q brew_cask_api_base: %w", spec.ID, err)
				}
			}
			if spec.AgyExtraManifestURL != "" {
				if err := IsAllowedUpstreamTemplateURL(spec.AgyExtraManifestURL); err != nil {
					return nil, fmt.Errorf("route %q agy_extra_manifest_url: %w", spec.ID, err)
				}
			}
			runtimeCachePrefixes = append(runtimeCachePrefixes, spec.CachePrefix)

		case KindTemplate:
			if !strings.HasPrefix(spec.Match, "^/") || !strings.HasSuffix(spec.Match, "$") {
				return nil, fmt.Errorf("route %q match %q must be anchored with '^/' and '$'", spec.ID, spec.Match)
			}
			re, err := regexp.Compile(spec.Match)
			if err != nil {
				return nil, fmt.Errorf("route %q invalid match regex: %w", spec.ID, err)
			}
			cr.MatchRe = re
			cr.CaptureNames = re.SubexpNames()
			captureSet := make(map[string]bool, len(cr.CaptureNames))
			for _, name := range cr.CaptureNames {
				if name != "" {
					captureSet[name] = true
				}
			}
			if err := IsAllowedUpstreamTemplateURL(spec.Upstream); err != nil {
				return nil, fmt.Errorf("route %q: %w", spec.ID, err)
			}
			if err := validateTemplatePlaceholders(spec.Upstream, captureSet); err != nil {
				return nil, fmt.Errorf("route %q upstream: %w", spec.ID, err)
			}
			if spec.CacheKey == "" || strings.HasPrefix(spec.CacheKey, "/") || strings.Contains(spec.CacheKey, "..") || strings.ContainsRune(spec.CacheKey, '\\') {
				return nil, fmt.Errorf("route %q invalid cache_key %q", spec.ID, spec.CacheKey)
			}
			if err := validateTemplatePlaceholders(spec.CacheKey, captureSet); err != nil {
				return nil, fmt.Errorf("route %q cache_key: %w", spec.ID, err)
			}
			if spec.Mode != "buffered" && spec.Mode != "stream" {
				return nil, fmt.Errorf("route %q invalid mode %q (want buffered or stream)", spec.ID, spec.Mode)
			}
			if spec.ReplaceFrom != "" || spec.ReplaceTo != "" {
				if spec.Mode != "buffered" {
					return nil, fmt.Errorf("route %q replace_from/replace_to is only permitted in buffered mode", spec.ID)
				}
				if spec.ReplaceFrom == "" {
					return nil, fmt.Errorf("route %q replace_from cannot be empty when replace_to is set", spec.ID)
				}
			}
			if spec.TTLSeconds < 0 {
				return nil, fmt.Errorf("route %q ttl_seconds must be >= 0", spec.ID)
			}
			if spec.ImmutableRegex != "" {
				ire, err := regexp.Compile(spec.ImmutableRegex)
				if err != nil {
					return nil, fmt.Errorf("route %q invalid immutable_regex: %w", spec.ID, err)
				}
				cr.ImmutableRegex = ire
			}

		default:
			return nil, fmt.Errorf("route %q has unsupported kind %q", spec.ID, spec.Kind)
		}

		compiled = append(compiled, cr)
		byProd[spec.Product] = append(byProd[spec.Product], spec.ID)
		prefixes = append(prefixes, CachePrefixBinding{
			Prefix:  spec.CachePrefix,
			Product: spec.Product,
			Tier:    spec.Tier,
		})
	}

	var versionMatchers []TemplateVersionMatcher
	for _, cr := range compiled {
		if cr.Spec.Kind == KindTemplate {
			if vm, ok := compileTemplateVersionMatcher(cr.Spec, productCalverCaps); ok {
				versionMatchers = append(versionMatchers, vm)
			}
		}
	}

	directDownloads := make(map[string]CompiledDirectDownload, len(cfg.DirectDownloads))
	directDownloadOrder := make([]string, 0, len(cfg.DirectDownloads))
	for _, dc := range cfg.DirectDownloads {
		id := strings.TrimSpace(dc.ID)
		if !SingleSegmentRe.MatchString(id) {
			return nil, fmt.Errorf("invalid direct_downloads id %q", dc.ID)
		}
		if !RouteIDRe.MatchString(dc.Product) {
			return nil, fmt.Errorf("direct_downloads %q has invalid product %q", id, dc.Product)
		}
		if strings.TrimSpace(dc.Repo) == "" || !strings.HasPrefix(dc.RoutePrefix, "/") {
			return nil, fmt.Errorf("direct_downloads %q requires repo and '/' route_prefix", id)
		}
		if len(dc.AssetPatterns) == 0 {
			return nil, fmt.Errorf("direct_downloads %q requires at least one asset_pattern", id)
		}
		pats := make([]*regexp.Regexp, 0, len(dc.AssetPatterns))
		for _, rawPat := range dc.AssetPatterns {
			re, err := regexp.Compile(rawPat)
			if err != nil {
				return nil, fmt.Errorf("direct_downloads %q invalid asset_pattern %q: %w", id, rawPat, err)
			}
			pats = append(pats, re)
		}
		doPrewarm := true
		if dc.Prewarm != nil {
			doPrewarm = *dc.Prewarm
		}
		compiledDD := CompiledDirectDownload{
			ID:            id,
			Product:       dc.Product,
			Owner:         strings.TrimSpace(dc.Owner),
			Repo:          strings.TrimSpace(dc.Repo),
			RoutePrefix:   strings.TrimRight(dc.RoutePrefix, "/"),
			TagPrefix:     strings.TrimSpace(dc.TagPrefix),
			UseAtomFeed:   dc.UseAtomFeed,
			Prewarm:       doPrewarm,
			AssetPatterns: pats,
		}
		directDownloads[id] = compiledDD
		directDownloadOrder = append(directDownloadOrder, id)
		for _, alias := range dc.Aliases {
			alias = strings.TrimSpace(alias)
			if alias != "" && SingleSegmentRe.MatchString(alias) {
				directDownloads[alias] = compiledDD
			}
		}
	}

	rawTasks := cfg.Prewarm.Tasks
	if len(rawTasks) == 0 {
		rawTasks = SynthesizeDefaultPrewarmTasks(cfg)
	}
	prewarmTasks, err := compilePrewarmTasks(rawTasks)
	if err != nil {
		return nil, err
	}

	sort.Slice(prefixes, func(i, j int) bool {
		return len(prefixes[i].Prefix) > len(prefixes[j].Prefix)
	})
	products := make([]string, 0, len(byProd))
	for p := range byProd {
		products = append(products, p)
	}
	sort.Strings(products)

	return &CompiledConfig{
		Source:               source,
		Site:                 cfg.Site,
		Routes:               compiled,
		Products:             products,
		ByProd:               byProd,
		Prefixes:             prefixes,
		ReleaseTrackCaps:     releaseTrackCaps,
		RuntimeCachePrefixes: runtimeCachePrefixes,
		VersionMatchers:      versionMatchers,
		DirectDownloads:      directDownloads,
		DirectDownloadOrder:  directDownloadOrder,
		PrewarmWorkers:       cfg.Prewarm.Workers,
		PrewarmTasks:         prewarmTasks,
	}, nil
}
