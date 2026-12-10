package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

const directDownloadDiscoveryTTL = 5 * time.Minute

var (
	atomTagLinkRe       = regexp.MustCompile(`/releases/tag/([^"'<>?\s]+)`)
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

func resolveGitHubBases(rt *config.CompiledConfig) (apiBase, webBase, defaultOwner string) {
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
	return apiBase, webBase, defaultOwner
}

func ResolveDirectDownloadPath(ctx context.Context, st *cache.Store, rt *config.CompiledConfig, dd config.CompiledDirectDownload) (string, error) {
	apiBase, webBase, defaultOwner := resolveGitHubBases(rt)
	owner := dd.Owner
	if owner == "" {
		owner = defaultOwner
	}
	if owner == "" {
		return "", errors.New("direct_download owner is not configured")
	}

	if dd.UseAtomFeed {
		atomURL := fmt.Sprintf("%s/%s/%s/releases.atom", webBase, owner, dd.Repo)
		atomKey := filepath.Join("_direct-downloads", owner, dd.Repo, "releases.atom")
		atomBytes, err := st.ReadCachedOrFetchBufferedBytes(ctx, atomKey, atomURL, directDownloadDiscoveryTTL, nil)
		if err != nil {
			return "", err
		}
		matches := atomTagLinkRe.FindAllStringSubmatch(string(atomBytes), 25)
		var chosenTag string
		for _, m := range matches {
			tag := m[1]
			if dd.TagPrefix == "" || strings.HasPrefix(tag, dd.TagPrefix) {
				chosenTag = tag
				break
			}
		}
		if chosenTag == "" {
			return "", fmt.Errorf("no release tag matching prefix %q in atom feed", dd.TagPrefix)
		}
		expURL := fmt.Sprintf("%s/%s/%s/releases/expanded_assets/%s", webBase, owner, dd.Repo, chosenTag)
		expKey := filepath.Join("_direct-downloads", owner, dd.Repo, "expanded_assets", chosenTag+".html")
		expBytes, err := st.ReadCachedOrFetchBufferedBytes(ctx, expKey, expURL, directDownloadDiscoveryTTL, nil)
		if err != nil {
			return "", err
		}
		hrefs := expandedAssetHrefRe.FindAllStringSubmatch(string(expBytes), -1)
		var assetNames []string
		for _, hm := range hrefs {
			if hm[1] == chosenTag {
				assetNames = append(assetNames, hm[2])
			}
		}
		chosenAsset := matchDirectDownloadAsset(dd, assetNames)
		if chosenAsset == "" {
			return "", fmt.Errorf("no matching asset found for %s@%s", dd.Repo, chosenTag)
		}
		return dd.RoutePrefix + "/" + chosenTag + "/" + chosenAsset, nil
	}

	headers := map[string]string{
		"Accept":     "application/vnd.github+json",
		"User-Agent": rt.SiteUserAgent(),
	}
	if dd.TagPrefix == "" {
		apiURL := fmt.Sprintf("%s/repos/%s/%s/releases/latest", apiBase, owner, dd.Repo)
		cacheKey := filepath.Join("_direct-downloads", owner, dd.Repo, "latest.json")
		raw, err := st.ReadCachedOrFetchBufferedBytes(ctx, cacheKey, apiURL, directDownloadDiscoveryTTL, headers)
		if err != nil {
			return "", err
		}
		var doc ghReleaseDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			return "", err
		}
		if doc.TagName == "" {
			return "", errors.New("empty tag_name in latest release")
		}
		names := make([]string, 0, len(doc.Assets))
		for _, a := range doc.Assets {
			names = append(names, a.Name)
		}
		chosen := matchDirectDownloadAsset(dd, names)
		if chosen == "" {
			return "", fmt.Errorf("no asset matched for %s@%s", dd.ID, doc.TagName)
		}
		return dd.RoutePrefix + "/" + doc.TagName + "/" + chosen, nil
	}

	apiURL := fmt.Sprintf("%s/repos/%s/%s/releases?per_page=15", apiBase, owner, dd.Repo)
	cacheKey := filepath.Join("_direct-downloads", owner, dd.Repo, "releases-list.json")
	raw, err := st.ReadCachedOrFetchBufferedBytes(ctx, cacheKey, apiURL, directDownloadDiscoveryTTL, headers)
	if err != nil {
		return "", err
	}
	var list []ghReleaseDoc
	if err := json.Unmarshal(raw, &list); err != nil {
		return "", err
	}
	for _, doc := range list {
		if doc.Draft || !strings.HasPrefix(doc.TagName, dd.TagPrefix) {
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
	return "", fmt.Errorf("no matching release found for %s (prefix %q)", dd.ID, dd.TagPrefix)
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
	w.Header().Set("Cache-Control", "no-store")
	st.SetCacheStatusHeaders(w.Header(), "REDIRECT")
	http.Redirect(w, r, targetURL, http.StatusFound)
	return true
}
