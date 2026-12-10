package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

const directDownloadDiscoveryTTL = 2 * time.Minute

var (
	atomTagLinkRe       = regexp.MustCompile(`/releases/tag/([A-Za-z0-9._-]+)`)
	expandedAssetHrefRe = regexp.MustCompile(`href="[^"]*/releases/download/([^/"'<>]+)/([^/"'<>?]+)"`)
)

type ghReleaseDoc struct {
	TagName    string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
	Assets     []struct {
		Name string `json:"name"`
	} `json:"assets"`
}

func matchDirectDownloadAsset(dd config.CompiledDirectDownload, names []string) string {
	for _, pat := range dd.AssetPatterns {
		for _, name := range names {
			if pat.MatchString(name) {
				return name
			}
		}
	}
	return ""
}

func extractOwnerFromReleasesBase(rawBase, repo string) string {
	u, err := url.Parse(strings.TrimSpace(rawBase))
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) >= 3 && parts[len(parts)-1] == "releases" && (repo == "" || parts[len(parts)-2] == repo) {
		return parts[len(parts)-3]
	}
	return ""
}

func resolveGitHubBases(rt *config.CompiledConfig, dd config.CompiledDirectDownload) (apiBase, webRepoBase, owner string) {
	var webBase, defaultOwner string
	if rt != nil {
		apiBase = strings.TrimRight(strings.TrimSpace(rt.Site.GitHubAPIBase), "/")
		webBase = strings.TrimRight(strings.TrimSpace(rt.Site.GitHubWebBase), "/")
		defaultOwner = strings.TrimSpace(rt.Site.DefaultOwner)
	}
	if apiBase == "" {
		apiBase = config.DefaultHTTPSOrigin("api.github.com")
	}
	if webBase == "" {
		webBase = config.DefaultHTTPSOrigin("github.com")
	}

	owner = strings.TrimSpace(dd.Owner)
	normPrefix := strings.TrimRight(dd.RoutePrefix, "/")
	if rt != nil {
		for _, cr := range rt.Routes {
			if cr.Spec.Kind != config.KindGitHubRelease {
				continue
			}
			if strings.TrimRight(cr.Spec.Prefix, "/") == normPrefix || cr.Spec.Product == dd.Product {
				if owner == "" {
					owner = extractOwnerFromReleasesBase(cr.Spec.UpstreamBase, dd.Repo)
				}
				if webRepoBase == "" && strings.HasSuffix(strings.TrimRight(cr.Spec.UpstreamBase, "/"), "/"+dd.Repo+"/releases") {
					webRepoBase = strings.TrimSuffix(strings.TrimRight(cr.Spec.UpstreamBase, "/"), "/releases")
				}
			}
		}
	}
	if owner == "" {
		owner = defaultOwner
	}
	if webRepoBase == "" && owner != "" {
		webRepoBase = fmt.Sprintf("%s/%s/%s", webBase, owner, dd.Repo)
	}
	return apiBase, webRepoBase, owner
}

func resolveViaAtomFeed(ctx context.Context, st *cache.Store, webRepoBase string, dd config.CompiledDirectDownload) (string, error) {
	if webRepoBase == "" {
		return "", errors.New("missing web repository base for atom feed")
	}
	atomURL := webRepoBase + "/releases.atom"
	atomKey := filepath.Join("feeds", dd.Repo, "releases.atom")
	atomBytes, err := st.ReadCachedOrFetchBufferedBytes(ctx, atomKey, atomURL, directDownloadDiscoveryTTL, map[string]string{
		"Accept": "application/atom+xml, application/xml, text/xml",
	})
	if err != nil {
		return "", err
	}
	seenTags := make(map[string]bool)
	var candidateTags []string
	for _, m := range atomTagLinkRe.FindAllStringSubmatch(string(atomBytes), 25) {
		tag := m[1]
		if seenTags[tag] {
			continue
		}
		if dd.TagPrefix != "" && !strings.HasPrefix(tag, dd.TagPrefix) {
			continue
		}
		seenTags[tag] = true
		candidateTags = append(candidateTags, tag)
		if len(candidateTags) >= 5 {
			break
		}
	}
	for _, tag := range candidateTags {
		expURL := webRepoBase + "/releases/expanded_assets/" + tag
		expKey := filepath.Join("feeds", dd.Repo, "expanded_assets", tag+".html")
		expBytes, eerr := st.ReadCachedOrFetchBufferedBytes(ctx, expKey, expURL, directDownloadDiscoveryTTL, map[string]string{
			"Accept": "text/html",
		})
		if eerr != nil {
			continue
		}
		var assetNames []string
		for _, hm := range expandedAssetHrefRe.FindAllStringSubmatch(string(expBytes), -1) {
			if hm[1] == tag {
				assetNames = append(assetNames, hm[2])
			}
		}
		if chosen := matchDirectDownloadAsset(dd, assetNames); chosen != "" {
			return dd.RoutePrefix + "/" + tag + "/" + chosen, nil
		}
	}
	return "", fmt.Errorf("no matching release asset found in atom feed for %s", dd.ID)
}

func ResolveDirectDownloadPath(ctx context.Context, st *cache.Store, rt *config.CompiledConfig, dd config.CompiledDirectDownload) (string, error) {
	apiBase, webRepoBase, owner := resolveGitHubBases(rt, dd)
	if owner == "" {
		return "", errors.New("direct_download owner is not configured")
	}

	if !dd.UseAtomFeed {
		headers := map[string]string{
			"Accept":               "application/vnd.github+json",
			"X-GitHub-Api-Version": "2022-11-28",
			"User-Agent":           rt.SiteUserAgent(),
		}
		if dd.TagPrefix == "" {
			apiURL := fmt.Sprintf("%s/repos/%s/%s/releases/latest", apiBase, owner, dd.Repo)
			cacheKey := filepath.Join("github-api", "releases", dd.Repo, "latest.json")
			if raw, err := st.ReadCachedOrFetchBufferedBytes(ctx, cacheKey, apiURL, directDownloadDiscoveryTTL, headers); err == nil {
				var doc ghReleaseDoc
				if json.Unmarshal(raw, &doc) == nil && doc.TagName != "" && !doc.Draft {
					names := make([]string, 0, len(doc.Assets))
					for _, a := range doc.Assets {
						names = append(names, a.Name)
					}
					if chosen := matchDirectDownloadAsset(dd, names); chosen != "" {
						return dd.RoutePrefix + "/" + doc.TagName + "/" + chosen, nil
					}
				}
			}
		}

		// Fallback 1: zero-rate-limit GitHub Atom feed + expanded_assets across top 5 recent release tags
		if resolved, err := resolveViaAtomFeed(ctx, st, webRepoBase, dd); err == nil && resolved != "" {
			return resolved, nil
		}

		// Fallback 2: GitHub REST releases list (covers custom API bases or >5 multi-track tags)
		listURL := fmt.Sprintf("%s/repos/%s/%s/releases?per_page=15", apiBase, owner, dd.Repo)
		listKey := filepath.Join("github-api", "releases", dd.Repo, "list.json")
		if raw, err := st.ReadCachedOrFetchBufferedBytes(ctx, listKey, listURL, directDownloadDiscoveryTTL, headers); err == nil {
			var list []ghReleaseDoc
			if json.Unmarshal(raw, &list) == nil {
				for _, doc := range list {
					if doc.Draft || doc.TagName == "" {
						continue
					}
					if dd.TagPrefix != "" && !strings.HasPrefix(doc.TagName, dd.TagPrefix) {
						continue
					}
					names := make([]string, 0, len(doc.Assets))
					for _, a := range doc.Assets {
						names = append(names, a.Name)
					}
					if chosen := matchDirectDownloadAsset(dd, names); chosen != "" {
						return dd.RoutePrefix + "/" + doc.TagName + "/" + chosen, nil
					}
				}
			}
		}
		return "", fmt.Errorf("no matching release asset found for %s", dd.ID)
	}

	return resolveViaAtomFeed(ctx, st, webRepoBase, dd)
}

func ServeDirectDownload(st *cache.Store, rt *config.CompiledConfig, w http.ResponseWriter, r *http.Request) bool {
	clean := path.Clean(r.URL.Path)
	if !strings.HasPrefix(clean, "/download/") {
		return false
	}
	id := strings.TrimPrefix(clean, "/download/")
	if id == "" || strings.Contains(id, "/") {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "invalid download id")
		return true
	}
	if rt == nil {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "unknown download id")
		return true
	}
	dd, ok := rt.DirectDownloads[id]
	if !ok {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "unknown download id")
		return true
	}
	targetPath, err := ResolveDirectDownloadPath(r.Context(), st, rt, dd)
	if err != nil {
		providers.WriteJSONError(w, http.StatusBadGateway, "download_resolve_failed", err.Error())
		return true
	}
	targetURL := st.PublicMirrorBaseForConfig(rt, r) + targetPath
	w.Header().Set("Cache-Control", "public, max-age=120")
	st.SetCacheStatusHeaders(w.Header(), "REDIRECT")
	http.Redirect(w, r, targetURL, http.StatusFound)
	return true
}
