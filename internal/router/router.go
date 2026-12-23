package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/providers/runtimedeps"
)

var ociDigestRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

const ociManifestAcceptHeader = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json, */*;q=0.5"

type Router struct {
	store     *cache.Store
	mu        sync.RWMutex
	providers map[string]providers.Provider
}

func New(store *cache.Store, extraProviders ...providers.Provider) *Router {
	rt := &Router{
		store:     store,
		providers: make(map[string]providers.Provider),
	}
	rt.RegisterProvider(runtimedeps.NewProvider())
	for _, ep := range extraProviders {
		rt.RegisterProvider(ep)
	}
	return rt
}

func (rt *Router) RegisterProvider(p providers.Provider) {
	if p == nil || p.Kind() == "" {
		return
	}
	rt.mu.Lock()
	rt.providers[p.Kind()] = p
	rt.mu.Unlock()
}

func (rt *Router) getProvider(kind string) (providers.Provider, bool) {
	rt.mu.RLock()
	p, ok := rt.providers[kind]
	rt.mu.RUnlock()
	return p, ok
}

func (rt *Router) MatchProduct(cc *config.CompiledConfig, rawPath string) string {
	if cc == nil {
		return ""
	}
	cleanPath := path.Clean(rawPath)
	if !strings.HasPrefix(cleanPath, "/") {
		cleanPath = "/" + cleanPath
	}
	if strings.HasPrefix(cleanPath, "/download/") {
		id := strings.TrimPrefix(cleanPath, "/download/")
		if dd, ok := cc.DirectDownloads[id]; ok {
			return dd.Product
		}
		return ""
	}
	for _, cr := range cc.Routes {
		spec := cr.Spec
		switch spec.Kind {
		case config.KindOCIPublic:
			if (spec.TokenPath != "" && cleanPath == spec.TokenPath) || strings.HasPrefix(cleanPath, spec.Prefix) {
				return spec.Product
			}
		case config.KindRawTree, config.KindGitHubRelease, config.KindChannels, config.KindRuntimeDeps:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				return spec.Product
			}
		case config.KindTemplate:
			if cr.MatchRe != nil && cr.MatchRe.MatchString(cleanPath) {
				return spec.Product
			}
		default:
			if spec.Prefix != "" && strings.HasPrefix(cleanPath, spec.Prefix) {
				return spec.Product
			}
		}
	}
	return ""
}

func (rt *Router) DiscoverProviderPrewarmTargets(ctx context.Context, cc *config.CompiledConfig, kind string, forceRefresh bool) ([]providers.PrewarmTarget, error) {
	if cc == nil {
		return nil, nil
	}
	p, ok := rt.getProvider(kind)
	if !ok {
		return nil, nil
	}
	var all []providers.PrewarmTarget
	for _, cr := range cc.Routes {
		if cr.Spec.Kind != kind {
			continue
		}
		targets, _, err := p.DiscoverPrewarmTargets(ctx, rt.store, cr, forceRefresh)
		if err != nil {
			return all, err
		}
		all = append(all, targets...)
	}
	return all, nil
}

func (rt *Router) ServeRoute(cc *config.CompiledConfig, w http.ResponseWriter, r *http.Request) bool {
	if cc == nil {
		return false
	}
	rawPath := r.URL.Path
	if strings.Contains(rawPath, "..") {
		providers.WriteJSONError(w, http.StatusBadRequest, "invalid_path", "path traversal is not allowed")
		return true
	}
	cleanPath := path.Clean(rawPath)
	if !strings.HasPrefix(cleanPath, "/") {
		cleanPath = "/" + cleanPath
	}

	if ServeDirectDownload(rt.store, cc, w, r) {
		return true
	}

	for _, cr := range cc.Routes {
		spec := cr.Spec
		switch spec.Kind {
		case config.KindRawTree:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				rt.serveRawTree(w, r, cr, rel)
				return true
			}
		case config.KindOCIPublic:
			if spec.TokenPath != "" && cleanPath == spec.TokenPath {
				rt.serveOCIToken(w, r)
				return true
			}
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				rt.serveOCIPublic(w, r, cr, rel)
				return true
			}
		case config.KindGitHubRelease:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				rt.serveGitHubRelease(cc, w, r, cr, rel)
				return true
			}
		case config.KindChannels:
			if strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				ServeChannelsRoute(rt.store, w, r, cr, rel)
				return true
			}
		case config.KindTemplate:
			if cr.MatchRe != nil {
				if m := cr.MatchRe.FindStringSubmatch(cleanPath); m != nil {
					rt.serveTemplateRoute(cc, w, r, cr, cleanPath, m)
					return true
				}
			}
		default:
			if p, ok := rt.getProvider(spec.Kind); ok && spec.Prefix != "" && strings.HasPrefix(cleanPath, spec.Prefix) {
				rel := strings.TrimPrefix(cleanPath, spec.Prefix)
				p.ServeRoute(rt.store, w, r, cr, rel)
				return true
			}
		}
	}
	return false
}

func (rt *Router) serveRawTree(w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	if !config.IsSafeRawTreeRelPath(spec, rel) {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "path is not in raw_tree allowlist")
		return
	}
	immutable := cr.ImmutableRegex != nil && cr.ImmutableRegex.MatchString(rel)
	var ttlSec int64
	switch {
	case immutable:
		ttlSec = spec.ImmutableTTLSeconds
		if ttlSec <= 0 {
			ttlSec = int64(cache.HeavyBinaryTTL.Seconds())
		}
	case cr.ShortTTLSet[rel]:
		ttlSec = spec.ShortTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 300
		}
	default:
		ttlSec = spec.DefaultTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 1800
		}
	}
	cacheKey := filepath.Join(spec.CachePrefix, filepath.FromSlash(rel))
	upstreamURL := strings.TrimRight(spec.UpstreamBase, "/") + "/" + rel
	ttl := time.Duration(ttlSec) * time.Second

	if cache.IsLargeReleaseAsset(rel) || strings.HasSuffix(rel, ".tgz") {
		rt.store.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
			CacheKey:        cacheKey,
			UpstreamURL:     upstreamURL,
			TTL:             ttl,
			Immutable:       immutable,
			TierOverride:    spec.Tier,
			ExpireImmutable: true,
		})
		return
	}
	rt.store.ServeCachedBuffered(w, r, providers.BufferedRequest{
		CacheKey:     cacheKey,
		UpstreamURL:  upstreamURL,
		TTL:          ttl,
		Immutable:    immutable,
		TierOverride: spec.Tier,
	})
}

func (rt *Router) serveOCIToken(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
	rt.store.SetCacheStatusHeaders(w.Header(), "TOKEN")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"token":        "anonymous-edge-proxy",
		"access_token": "anonymous-edge-proxy",
		"expires_in":   300,
	})
}

func (rt *Router) serveOCIPublic(w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
	if rel == "" {
		w.WriteHeader(http.StatusOK)
		return
	}

	prefixOwner := spec.Owner + "/"
	if !strings.HasPrefix(rel, prefixOwner) {
		providers.WriteJSONError(w, http.StatusNotFound, "oci_not_allowed", "repository owner is not permitted")
		return
	}
	afterOwner := strings.TrimPrefix(rel, prefixOwner)

	var repoPath, kindSeg, ref string
	if idx := strings.Index(afterOwner, "/manifests/"); idx > 0 {
		repoPath = afterOwner[:idx]
		kindSeg = "manifests"
		ref = afterOwner[idx+len("/manifests/"):]
	} else if idx := strings.Index(afterOwner, "/blobs/"); idx > 0 {
		repoPath = afterOwner[:idx]
		kindSeg = "blobs"
		ref = afterOwner[idx+len("/blobs/"):]
	} else {
		providers.WriteJSONError(w, http.StatusNotFound, "oci_invalid_path", "unsupported OCI v2 endpoint")
		return
	}

	for _, fb := range spec.ForbiddenPrefixes {
		if fb != "" && strings.HasPrefix(repoPath, fb) {
			providers.WriteJSONError(w, http.StatusForbidden, "oci_forbidden_repo", "repository is excluded from public mirror")
			return
		}
	}
	if !cr.AllowedRepoRe.MatchString(repoPath) || strings.Contains(ref, "/") || ref == "" {
		providers.WriteJSONError(w, http.StatusNotFound, "oci_not_allowed", "repository or reference not allowed")
		return
	}

	fullRepo := spec.Owner + "/" + repoPath
	upstreamURL := fmt.Sprintf("%s/v2/%s/%s/%s", strings.TrimRight(spec.UpstreamBase, "/"), fullRepo, kindSeg, ref)

	if kindSeg == "manifests" {
		isDigest := ociDigestRe.MatchString(ref)
		ttlSec := spec.ManifestTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 300
		}
		if isDigest {
			ttlSec = int64(cache.HeavyBinaryTTL.Seconds())
		}
		expectedSHA := ""
		if isDigest {
			expectedSHA = strings.TrimPrefix(ref, "sha256:")
		}
		safeRef := strings.ReplaceAll(ref, ":", "_")
		cacheKey := filepath.Join(spec.CachePrefix, filepath.FromSlash(repoPath), "manifests", safeRef+".json")
		acceptHdr := r.Header.Get("Accept")
		if acceptHdr == "" {
			acceptHdr = ociManifestAcceptHeader
		}
		rt.store.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			FullRepo:     fullRepo,
			TTL:          time.Duration(ttlSec) * time.Second,
			Immutable:    isDigest,
			ExpectedSHA:  expectedSHA,
			ExtraHeaders: map[string]string{"Accept": acceptHdr},
			TierOverride: "hot",
		})
		return
	}

	if !ociDigestRe.MatchString(ref) {
		providers.WriteJSONError(w, http.StatusBadRequest, "oci_invalid_digest", "blob digest must be sha256:<64hex>")
		return
	}
	shaHex := strings.TrimPrefix(ref, "sha256:")
	cacheKey := filepath.Join(spec.CachePrefix, filepath.FromSlash(repoPath), "blobs", shaHex)
	rt.store.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
		CacheKey:        cacheKey,
		UpstreamURL:     upstreamURL,
		FullRepo:        fullRepo,
		TTL:             cache.HeavyBinaryTTL,
		Immutable:       true,
		ExpectedSHA:     shaHex,
		TierOverride:    spec.Tier,
		ExpireImmutable: true,
	})
}

func extractCanonicalGitHubReleaseDownloadPrefix(upstreamBase string) string {
	u, err := url.Parse(strings.TrimRight(upstreamBase, "/"))
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) >= 3 && parts[len(parts)-1] == "releases" {
		owner := parts[len(parts)-3]
		repo := parts[len(parts)-2]
		if owner != "" && repo != "" {
			return config.DefaultHTTPSOrigin("github.com") + "/" + owner + "/" + repo + "/releases/download/"
		}
	}
	return ""
}

func rewriteSparkleAppcast(raw []byte, upstreamBase, mirrorRouteBase string) []byte {
	upDownload := strings.TrimRight(upstreamBase, "/") + "/download/"
	out := bytes.ReplaceAll(raw, []byte(upDownload), []byte(mirrorRouteBase))
	if ghCanonical := extractCanonicalGitHubReleaseDownloadPrefix(upstreamBase); ghCanonical != "" && ghCanonical != upDownload {
		out = bytes.ReplaceAll(out, []byte(ghCanonical), []byte(mirrorRouteBase))
	}
	return out
}

func (rt *Router) serveSparkleAppcast(cc *config.CompiledConfig, w http.ResponseWriter, r *http.Request, spec config.RouteSpec, tag, upstreamURL string, ttl time.Duration) {
	rawKey := filepath.Join(spec.CachePrefix, tag, "appcast.upstream.xml")
	_, prevMeta, wasFresh, wasStale := rt.store.ReadFreshOrStale(rawKey)
	mirrorRouteBase := rt.store.PublicMirrorBaseForConfig(cc, r) + spec.Prefix

	serveRewritten := func(raw []byte, statusHdr string) {
		rewritten := rewriteSparkleAppcast(raw, spec.UpstreamBase, mirrorRouteBase)
		sum := sha256.Sum256(rewritten)
		etag := `"` + hex.EncodeToString(sum[:]) + `"`
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", fmt.Sprintf("public, max-age=%d", int64(ttl.Seconds())))
		if cache.MatchesIfNoneMatch(r.Header.Get("If-None-Match"), etag) {
			rt.store.SetCacheStatusHeaders(w.Header(), statusHdr)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		rt.store.SetCacheStatusHeaders(w.Header(), statusHdr)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(rewritten)
		}
	}

	_, isPrewarm := cache.PrewarmOptionsFromContext(r.Context())
	if !isPrewarm && wasFresh {
		if raw, err := os.ReadFile(filepath.Join(rt.store.CacheDir(), rawKey)); err == nil {
			serveRewritten(raw, "HIT")
			return
		}
	}
	if !isPrewarm && !wasFresh && wasStale && rt.store.EnableSWR() {
		if raw, err := os.ReadFile(filepath.Join(rt.store.CacheDir(), rawKey)); err == nil {
			serveRewritten(raw, "STALE")
			client := rt.store.UpstreamClient(r.Context())
			rt.store.SubmitBackground(func(bg context.Context) {
				tctx, cancel := context.WithTimeout(bg, 30*time.Second)
				defer cancel()
				if client != rt.store.BaseHTTPClient() {
					tctx = rt.store.WithUpstreamClient(tctx, client)
				}
				_, _, _, _ = rt.store.FetchAndCacheBuffered(tctx, providers.BufferedRequest{
					CacheKey:     rawKey,
					UpstreamURL:  upstreamURL,
					TTL:          ttl,
					TierOverride: "hot",
				})
			})
			return
		}
	}

	fallback, _, fetchStatus, err := rt.store.FetchAndCacheBuffered(r.Context(), providers.BufferedRequest{
		CacheKey:     rawKey,
		UpstreamURL:  upstreamURL,
		TTL:          ttl,
		TierOverride: "hot",
	})
	if err == nil {
		if isPrewarm {
			action := "FETCHED"
			cacheSt := "MISS"
			if fetchStatus == http.StatusNotModified || (wasFresh && prevMeta.Size > 0) {
				action = "RENEWED"
				cacheSt = "HIT"
			}
			w.Header().Set("X-Prewarm-Action", action)
			rt.store.SetCacheStatusHeaders(w.Header(), cacheSt)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		raw := fallback
		statusHdr := "MISS"
		if raw == nil {
			raw, _ = os.ReadFile(filepath.Join(rt.store.CacheDir(), rawKey))
			if fetchStatus == http.StatusNotModified {
				statusHdr = "HIT"
			}
		} else {
			statusHdr = "BYPASS-LOW-DISK"
		}
		serveRewritten(raw, statusHdr)
		return
	}
	if wasStale && !isPrewarm {
		if raw, rerr := os.ReadFile(filepath.Join(rt.store.CacheDir(), rawKey)); rerr == nil {
			serveRewritten(raw, "STALE")
			return
		}
	}
	if fetchStatus == http.StatusNotFound {
		providers.WriteJSONError(w, http.StatusNotFound, "upstream_not_found", "appcast not found")
		return
	}
	providers.WriteJSONError(w, http.StatusBadGateway, "upstream_failed", err.Error())
}

func (rt *Router) serveGitHubRelease(cc *config.CompiledConfig, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	trimmed := strings.TrimPrefix(rel, "download/")
	if strings.HasPrefix(trimmed, "latest/download/") {
		trimmed = "latest/" + strings.TrimPrefix(trimmed, "latest/download/")
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 || parts[0] == "" || !config.SingleSegmentRe.MatchString(parts[1]) {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid release asset path")
		return
	}
	reqTag, asset := parts[0], parts[1]
	if reqTag != "latest" && !cr.TagRe.MatchString(reqTag) {
		providers.WriteJSONError(w, http.StatusNotFound, "invalid_tag", "release tag does not match route policy")
		return
	}

	var upstreamURL string
	if reqTag == "latest" {
		upstreamURL = fmt.Sprintf("%s/latest/download/%s", strings.TrimRight(spec.UpstreamBase, "/"), asset)
	} else {
		upstreamURL = fmt.Sprintf("%s/download/%s/%s", strings.TrimRight(spec.UpstreamBase, "/"), reqTag, asset)
	}

	cacheTag := reqTag
	if reqTag == "latest" && cr.LatestVersionedAssetRe != nil {
		if m := cr.LatestVersionedAssetRe.FindStringSubmatch(asset); len(m) == 2 && m[1] != "" {
			cand := m[1]
			if !strings.HasPrefix(cand, "v") && cr.TagRe.MatchString("v"+cand) {
				cand = "v" + cand
			}
			if cr.TagRe.MatchString(cand) {
				cacheTag = cand
			}
		}
	}

	latestTTL := spec.LatestTTLSeconds
	if latestTTL <= 0 {
		latestTTL = 300
	}
	heavyTTL := spec.HeavyTTLSeconds
	if heavyTTL <= 0 {
		heavyTTL = int64(cache.HeavyBinaryTTL.Seconds())
	}

	if asset == "appcast.xml" {
		rt.serveSparkleAppcast(cc, w, r, spec, cacheTag, upstreamURL, time.Duration(latestTTL)*time.Second)
		return
	}

	cacheKey := filepath.Join(spec.CachePrefix, cacheTag, asset)
	isNightly := strings.Contains(strings.ToLower(cacheTag), "nightly")

	if cache.IsMutableReleaseManifest(asset) || (cacheTag == "latest" && !cache.IsLargeReleaseAsset(asset)) {
		rt.store.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          time.Duration(latestTTL) * time.Second,
			Immutable:    false,
			TierOverride: "hot",
		})
		return
	}

	immutable := cacheTag != "latest" && !isNightly
	ttl := time.Duration(heavyTTL) * time.Second
	if !immutable {
		ttl = time.Duration(latestTTL) * time.Second
	}
	rt.store.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
		CacheKey:        cacheKey,
		UpstreamURL:     upstreamURL,
		TTL:             ttl,
		Immutable:       immutable,
		SkipDiskCache:   isNightly && spec.BypassNightly,
		TierOverride:    spec.Tier,
		ExpireImmutable: true,
	})
}

func (rt *Router) serveTemplateRoute(cc *config.CompiledConfig, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, cleanPath string, submatches []string) {
	spec := cr.Spec
	vars := make(map[string]string, len(cr.CaptureNames)+1)
	for idx, name := range cr.CaptureNames {
		if name == "" {
			continue
		}
		val := submatches[idx]
		if !config.IsSafeCapturedValue(val) {
			providers.WriteJSONError(w, http.StatusBadRequest, "invalid_capture", "unsafe captured path segment")
			return
		}
		vars[name] = val
	}

	upstreamURL := config.ExpandTemplate(spec.Upstream, vars)
	cacheKey := filepath.FromSlash(path.Clean(config.ExpandTemplate(spec.CacheKey, vars)))
	immutable := spec.Immutable || (cr.ImmutableRegex != nil && cr.ImmutableRegex.MatchString(cleanPath))
	ttlSec := spec.TTLSeconds
	if immutable {
		if spec.ImmutableTTLSeconds > 0 {
			ttlSec = spec.ImmutableTTLSeconds
		} else if !spec.Immutable {
			ttlSec = int64(cache.HeavyBinaryTTL.Seconds())
		}
	}
	if ttlSec <= 0 {
		if immutable {
			ttlSec = int64(cache.HeavyBinaryTTL.Seconds())
		} else {
			ttlSec = 300
		}
	}

	varsWithOrigin := make(map[string]string, len(vars)+1)
	for k, v := range vars {
		varsWithOrigin[k] = v
	}
	varsWithOrigin["PUBLIC_ORIGIN"] = rt.store.PublicMirrorBaseForConfig(cc, r)

	var headers map[string]string
	if len(spec.Headers) > 0 {
		headers = make(map[string]string, len(spec.Headers))
		for k, v := range spec.Headers {
			headers[k] = config.ExpandTemplate(v, varsWithOrigin)
		}
	}

	if spec.Mode == "buffered" {
		replaceFrom := config.ExpandTemplate(spec.ReplaceFrom, varsWithOrigin)
		replaceTo := config.ExpandTemplate(spec.ReplaceTo, varsWithOrigin)
		rt.store.ServeCachedBuffered(w, r, providers.BufferedRequest{
			CacheKey:     cacheKey,
			UpstreamURL:  upstreamURL,
			TTL:          time.Duration(ttlSec) * time.Second,
			Immutable:    immutable,
			ExtraHeaders: headers,
			TierOverride: spec.Tier,
			ReplaceFrom:  replaceFrom,
			ReplaceTo:    replaceTo,
		})
		return
	}

	rt.store.ServeCachedStreamOrRange(w, r, providers.StreamRequest{
		CacheKey:        cacheKey,
		UpstreamURL:     upstreamURL,
		TTL:             time.Duration(ttlSec) * time.Second,
		Immutable:       immutable,
		TierOverride:    spec.Tier,
		ExpireImmutable: true,
	})
}
