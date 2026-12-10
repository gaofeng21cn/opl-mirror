package prewarm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/router"
)

var (
	atomFeedTagExtractRe = regexp.MustCompile(`/releases/tag/([^"'<>?\s]+)`)
	appcastEnclosureRe   = regexp.MustCompile(`enclosure[^>]+url="([^"]+)"`)
	gitCommitSHARe       = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

type targetCollector struct {
	order []string
	byKey map[string]providers.PrewarmTarget
}

func newTargetCollector() *targetCollector {
	return &targetCollector{
		byKey: make(map[string]providers.PrewarmTarget),
	}
}

func (tc *targetCollector) add(cleanPath string, forceMutable, optional bool) {
	p := strings.TrimSpace(cleanPath)
	if p == "" {
		return
	}
	if u, err := url.Parse(p); err == nil && u.Scheme != "" {
		p = u.Path
	}
	p = path.Clean(p)
	if !strings.HasPrefix(p, "/") || strings.Contains(p, "..") {
		return
	}
	if existing, ok := tc.byKey[p]; ok {
		existing.ForceMutable = existing.ForceMutable || forceMutable
		existing.Optional = existing.Optional && optional
		tc.byKey[p] = existing
		return
	}
	tc.order = append(tc.order, p)
	tc.byKey[p] = providers.PrewarmTarget{
		CleanPath:    p,
		ForceMutable: forceMutable,
		Optional:     optional,
	}
}

func (tc *targetCollector) list() []providers.PrewarmTarget {
	out := make([]providers.PrewarmTarget, 0, len(tc.order))
	for _, k := range tc.order {
		out = append(out, tc.byKey[k])
	}
	return out
}

func (c *Coordinator) warmAndReadCachedBytes(ctx context.Context, cc *config.CompiledConfig, urlPath string, forceMutable bool) ([]byte, targetOutcome, bool) {
	clean := path.Clean(urlPath)
	if !strings.HasPrefix(clean, "/") {
		clean = "/" + clean
	}
	out := c.warmSinglePath(ctx, cc, providers.PrewarmTarget{CleanPath: clean, ForceMutable: forceMutable}, forceMutable)
	if out.errMsg != "" {
		return nil, out, false
	}
	relKey, ok := cc.ResolveCacheKeyForURLPath(clean)
	if !ok {
		return nil, out, false
	}
	raw, err := os.ReadFile(filepath.Join(c.store.CacheDir(), relKey))
	if err != nil {
		return nil, out, false
	}
	return raw, out, true
}

func collectStringsFromJSON(v any, fn func(s string)) {
	switch val := v.(type) {
	case string:
		fn(val)
	case []any:
		for _, item := range val {
			collectStringsFromJSON(item, fn)
		}
	case map[string]any:
		for _, item := range val {
			collectStringsFromJSON(item, fn)
		}
	}
}

// collectChannelMirrorPointers discovers structured release pointers in channel manifests
// such as {"mirror_base_path": "/app-releases/v1.0.2", "archive_asset": "opl-studio-android-1.0.2-linux-arm64.tar.zst"}
// so large mobile/desktop runtime archives are proactively warmed before clients run Range speed probes.
func collectChannelMirrorPointers(v any, fn func(joinedPath string)) {
	switch val := v.(type) {
	case []any:
		for _, item := range val {
			collectChannelMirrorPointers(item, fn)
		}
	case map[string]any:
		if rawBase, ok := val["mirror_base_path"].(string); ok {
			base := strings.TrimRight(strings.TrimSpace(rawBase), "/")
			if strings.HasPrefix(base, "/") && !strings.Contains(base, "..") {
				for k, fieldVal := range val {
					if k == "asset" || strings.HasSuffix(k, "_asset") {
						if assetName, ok := fieldVal.(string); ok {
							assetName = strings.TrimSpace(assetName)
							if config.SingleSegmentRe.MatchString(assetName) {
								fn(base + "/" + assetName)
							}
						}
					}
				}
			}
		}
		for _, item := range val {
			collectChannelMirrorPointers(item, fn)
		}
	}
}

func toMirrorPathWithPrefix(raw, prefix string) string {
	s := strings.TrimSpace(raw)
	if s == "" || prefix == "" {
		return ""
	}
	if strings.HasPrefix(s, "http") {
		if u, err := url.Parse(s); err == nil {
			s = u.Path
		}
	}
	if strings.HasPrefix(s, prefix) {
		return s
	}
	cleanPrefix := strings.TrimRight(prefix, "/") + "/"
	rel := strings.TrimPrefix(s, "/")
	trimmedPrefix := strings.Trim(prefix, "/") + "/"
	if strings.HasPrefix(rel, trimmedPrefix) {
		return "/" + rel
	}
	if !strings.Contains(rel, "://") && !strings.HasPrefix(s, "/") {
		return cleanPrefix + rel
	}
	return ""
}

func (c *Coordinator) discoverAllTargets(ctx context.Context, cc *config.CompiledConfig, forceMutable bool) ([]providers.PrewarmTarget, []targetOutcome, error) {
	if cc == nil {
		return nil, nil, nil
	}
	tc := newTargetCollector()
	var outcomes []targetOutcome
	var firstErr error

	for _, ct := range cc.PrewarmTasks {
		spec := ct.Spec
		switch spec.Kind {
		case "static":
			for _, p := range spec.Paths {
				tc.add(p, forceMutable, false)
			}

		case "text_version_template", "regex_version_matrix":
			isOptional := spec.Kind == "regex_version_matrix"
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.SourcePath, forceMutable)
			outcomes = append(outcomes, out)
			ver := strings.TrimSpace(spec.DefaultVersion)
			if ok && ct.VersionRe != nil {
				if m := ct.VersionRe.FindSubmatch(raw); len(m) >= 2 {
					ver = string(m[1])
				} else if len(m) == 1 {
					ver = string(m[0])
				}
			}
			if ver != "" {
				vars := map[string]string{
					"version": ver,
					"ver":     ver,
					"tag":     "v" + strings.TrimPrefix(ver, "v"),
				}
				for _, tmpl := range spec.TargetTemplates {
					tc.add(config.ExpandTemplate(tmpl, vars), false, isOptional)
				}
			}

		case "regex_extract_templates":
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.SourcePath, forceMutable)
			outcomes = append(outcomes, out)
			if !ok || ct.ExtractRe == nil {
				continue
			}
			names := ct.ExtractRe.SubexpNames()
			matches := ct.ExtractRe.FindAllStringSubmatch(string(raw), -1)
			for _, m := range matches {
				vars := map[string]string{"match": m[0]}
				for idx, sub := range m {
					vars[strconv.Itoa(idx)] = sub
					if idx < len(names) && names[idx] != "" {
						vars[names[idx]] = sub
					}
				}
				for _, tmpl := range spec.TargetTemplates {
					expanded := config.ExpandTemplate(tmpl, vars)
					for idx := len(m) - 1; idx >= 1; idx-- {
						expanded = strings.ReplaceAll(expanded, "$"+strconv.Itoa(idx), m[idx])
					}
					tc.add(expanded, false, false)
				}
			}

		case "json_path_scan":
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.Path, forceMutable)
			outcomes = append(outcomes, out)
			if !ok || ct.ExtractRe == nil {
				continue
			}
			for _, m := range ct.ExtractRe.FindAllStringSubmatch(string(raw), 64) {
				if len(m) >= 2 && strings.HasPrefix(m[1], "/") && !strings.Contains(m[1], "..") {
					tc.add(m[1], false, true)
				}
			}

		case "github_commit_archive":
			if spec.CommitAPIPath == "" {
				continue
			}
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.CommitAPIPath, forceMutable)
			outcomes = append(outcomes, out)
			if !ok {
				continue
			}
			var payload struct {
				SHA string `json:"sha"`
			}
			if json.Unmarshal(raw, &payload) != nil {
				continue
			}
			sha := strings.ToLower(strings.TrimSpace(payload.SHA))
			if !gitCommitSHARe.MatchString(sha) {
				continue
			}
			vars := map[string]string{"sha": sha, "ref": sha}
			for _, tmpl := range spec.TargetTemplates {
				tc.add(config.ExpandTemplate(tmpl, vars), false, true)
			}

		case "channel_manifest":
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.Path, forceMutable)
			outcomes = append(outcomes, out)
			if !ok {
				continue
			}
			var doc map[string]any
			if json.Unmarshal(raw, &doc) != nil {
				continue
			}
			snapPfx := strings.TrimRight(spec.SnapshotPrefix, "/")
			if snapPfx == "" && spec.Path != "" {
				snapPfx = path.Dir(path.Dir(spec.Path)) + "/snapshots"
			}
			if snapID, ok := doc["snapshot_id"].(string); ok && config.SingleSegmentRe.MatchString(snapID) && snapPfx != "" {
				tc.add(snapPfx+"/"+snapID+".json", false, true)
			}
			if snapID, ok := doc["snapshot"].(string); ok && config.SingleSegmentRe.MatchString(snapID) && snapPfx != "" {
				tc.add(snapPfx+"/"+snapID+"/manifest.json", false, true)
			}
			collectChannelMirrorPointers(doc, func(joinedPath string) {
				if _, matched := cc.ResolveCacheKeyForURLPath(joinedPath); matched {
					tc.add(joinedPath, false, true)
				}
			})
			collectStringsFromJSON(doc, func(s string) {
				for _, ap := range spec.ArchivePrefixes {
					if strings.HasPrefix(s, ap) {
						tc.add(s, false, true)
					} else if strings.HasPrefix(strings.TrimPrefix(s, "/"), strings.Trim(ap, "/")+"/") {
						tc.add("/"+strings.TrimPrefix(s, "/"), false, true)
					}
				}
			})

		case "json_catalog":
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.Path, forceMutable)
			outcomes = append(outcomes, out)
			if !ok {
				continue
			}
			var doc any
			if json.Unmarshal(raw, &doc) != nil {
				continue
			}
			collectStringsFromJSON(doc, func(s string) {
				if strings.HasSuffix(s, ".json") || strings.HasSuffix(s, ".tar.gz") || strings.HasSuffix(s, ".tgz") || strings.HasSuffix(s, ".oplpack") || strings.HasSuffix(s, ".zip") {
					if mp := toMirrorPathWithPrefix(s, spec.AssetPrefix); mp != "" {
						tc.add(mp, false, true)
					}
				}
			})

		case "dsh_plugins_manifest", "plugins_manifest", "plugin_feed":
			if spec.CommitAPIPath != "" {
				_, out, _ := c.warmAndReadCachedBytes(ctx, cc, spec.CommitAPIPath, forceMutable)
				outcomes = append(outcomes, out)
			}
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.Path, forceMutable)
			outcomes = append(outcomes, out)
			if !ok {
				continue
			}
			assetPfx := spec.AssetPrefix
			if assetPfx == "" && spec.Path != "" {
				assetPfx = path.Dir(spec.Path) + "/"
			}
			var feed struct {
				Plugins map[string][]struct {
					Version    string `json:"version"`
					TarballURL string `json:"tarballUrl"`
				} `json:"plugins"`
			}
			if json.Unmarshal(raw, &feed) == nil && len(feed.Plugins) > 0 {
				names := make([]string, 0, len(feed.Plugins))
				for k := range feed.Plugins {
					names = append(names, k)
				}
				sort.Strings(names)
				for _, pkgName := range names {
					entries := feed.Plugins[pkgName]
					if len(entries) == 0 {
						continue
					}
					bestIdx := 0
					for i := 1; i < len(entries); i++ {
						if cache.CompareVersionStrings(entries[i].Version, entries[bestIdx].Version) > 0 {
							bestIdx = i
						}
					}
					u := strings.TrimSpace(entries[bestIdx].TarballURL)
					if u != "" {
						asset := path.Base(u)
						if strings.HasSuffix(asset, ".tgz") && config.SingleSegmentRe.MatchString(asset) {
							tc.add(strings.TrimRight(assetPfx, "/")+"/"+asset, false, true)
						}
					}
				}
				continue
			}
			var doc any
			if json.Unmarshal(raw, &doc) != nil {
				continue
			}
			collectStringsFromJSON(doc, func(s string) {
				if strings.HasSuffix(s, ".tgz") || strings.HasSuffix(s, ".tar.gz") || strings.HasSuffix(s, ".zip") {
					if mp := toMirrorPathWithPrefix(s, assetPfx); mp != "" {
						tc.add(mp, false, true)
					}
				}
			})

		case "github_releases_api", "github_releases":
			for _, repo := range spec.Repos {
				if spec.APIPathTemplate != "" {
					p := strings.ReplaceAll(spec.APIPathTemplate, "${repo}", repo)
					tc.add(p, forceMutable, true)
				}
			}
			for _, repo := range spec.AtomRepos {
				if spec.AtomPathTemplate != "" {
					atomPath := strings.ReplaceAll(spec.AtomPathTemplate, "${repo}", repo)
					tc.add(atomPath, true, true)
				}
			}

		case "github_atom_expanded":
			for _, repo := range spec.AtomRepos {
				atomPath := strings.ReplaceAll(spec.AtomPathTemplate, "${repo}", repo)
				raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, atomPath, forceMutable)
				outcomes = append(outcomes, out)
				if !ok || spec.Path == "" {
					continue
				}
				if m := atomFeedTagExtractRe.FindSubmatch(raw); len(m) == 2 {
					tag := string(m[1])
					expPath := strings.ReplaceAll(spec.Path, "${repo}", repo)
					expPath = strings.ReplaceAll(expPath, "${tag}", tag)
					tc.add(expPath, false, true)
				}
			}

		case "github_release_assets", "electron_release_assets":
			routePrefix := strings.TrimRight(spec.RoutePrefix, "/")
			if spec.ReleaseAPIPath == "" || routePrefix == "" {
				continue
			}
			raw, out, ok := c.warmAndReadCachedBytes(ctx, cc, spec.ReleaseAPIPath, forceMutable)
			outcomes = append(outcomes, out)
			if !ok {
				continue
			}
			var relDoc struct {
				TagName string `json:"tag_name"`
				Draft   bool   `json:"draft"`
				Assets  []struct {
					Name string `json:"name"`
				} `json:"assets"`
			}
			if json.Unmarshal(raw, &relDoc) != nil || relDoc.TagName == "" || relDoc.Draft {
				continue
			}
			extraSet := make(map[string]bool, len(spec.ExtraManifests))
			for _, em := range spec.ExtraManifests {
				extraSet[em] = true
			}
			for _, a := range relDoc.Assets {
				name := a.Name
				if name == "" {
					continue
				}
				isUpdaterMeta := cache.IsMutableReleaseManifest(name) || strings.HasSuffix(name, ".blockmap") || extraSet[name]
				isMatchedBundle := ct.AssetRe != nil && ct.AssetRe.MatchString(name)
				if isUpdaterMeta || isMatchedBundle {
					tc.add(routePrefix+"/"+relDoc.TagName+"/"+name, cache.IsMutableReleaseManifest(name), true)
				}
			}

		case "sparkle_appcast":
			for _, acPath := range spec.Paths {
				rawXML, out, ok := c.warmAndReadCachedBytes(ctx, cc, acPath, true)
				if out.status != http.StatusNotFound {
					outcomes = append(outcomes, out)
				}
				if !ok {
					continue
				}
				for _, m := range appcastEnclosureRe.FindAllStringSubmatch(string(rawXML), 8) {
					if u, perr := url.Parse(strings.TrimSpace(m[1])); perr == nil && strings.HasPrefix(u.Path, "/") {
						tc.add(u.Path, false, true)
					}
				}
			}

		case "runtime_deps":
			provTargets, err := c.router.DiscoverProviderPrewarmTargets(ctx, cc, config.KindRuntimeDeps, forceMutable)
			if err != nil && firstErr == nil {
				firstErr = err
			}
			for _, pt := range provTargets {
				tc.add(pt.CleanPath, pt.ForceMutable, pt.Optional)
			}

		case "direct_downloads":
			for _, id := range cc.DirectDownloadOrder {
				dd, ok := cc.DirectDownloads[id]
				if !ok || !dd.Prewarm {
					continue
				}
				targetPath, err := router.ResolveDirectDownloadPath(ctx, c.store, cc, dd)
				if err != nil {
					if firstErr == nil {
						firstErr = err
					}
					continue
				}
				tc.add(targetPath, false, true)
			}
		}
	}

	return tc.list(), outcomes, firstErr
}
