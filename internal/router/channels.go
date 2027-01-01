package router

import (
	"encoding/json"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
)

func isValidChannelRelPath(rel string) (kind string, ok bool) {
	switch rel {
	case "stable/manifest.json":
		return "stable", true
	case "canary/manifest.json":
		return "canary", true
	}
	if strings.HasPrefix(rel, "snapshots/") {
		rest := strings.TrimPrefix(rel, "snapshots/")
		if strings.HasSuffix(rest, "/manifest.json") {
			snapID := strings.TrimSuffix(rest, "/manifest.json")
			if config.SingleSegmentRe.MatchString(snapID) {
				return "snapshot", true
			}
		}
		if strings.HasSuffix(rest, ".json") && !strings.Contains(rest, "/") {
			snapID := strings.TrimSuffix(rest, ".json")
			if config.SingleSegmentRe.MatchString(snapID) {
				return "snapshot", true
			}
		}
	}
	return "", false
}

func validateExpectedChannelSchema(raw []byte, expected string) bool {
	if strings.TrimSpace(expected) == "" {
		return true
	}
	var doc struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return false
	}
	return doc.Schema == expected
}

func ServeChannelsRoute(st *cache.Store, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string) {
	spec := cr.Spec
	cleanRel := strings.TrimPrefix(path.Clean("/"+rel), "/")
	chanKind, ok := isValidChannelRelPath(cleanRel)
	if !ok {
		providers.WriteJSONError(w, http.StatusNotFound, "not_found", "unknown channel manifest path")
		return
	}

	var ttlSec int64
	immutable := false
	switch chanKind {
	case "stable":
		ttlSec = spec.StableTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 300
		}
	case "canary":
		ttlSec = spec.CanaryTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 60
		}
	case "snapshot":
		ttlSec = spec.SnapshotTTLSeconds
		if ttlSec <= 0 {
			ttlSec = 86400
		}
		immutable = true
	}

	if localDir := strings.TrimSpace(spec.LocalDir); localDir != "" {
		localPath := filepath.Join(localDir, filepath.FromSlash(cleanRel))
		raw, err := os.ReadFile(localPath)
		if err == nil {
			if !validateExpectedChannelSchema(raw, spec.ExpectedSchema) {
				providers.WriteJSONError(w, http.StatusBadGateway, "invalid_channel_schema", "channel manifest schema mismatch")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			st.SetCacheStatusHeaders(w.Header(), "HIT-LOCAL")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(raw)
			}
			return
		}
		if strings.TrimSpace(spec.UpstreamBase) == "" {
			providers.WriteJSONError(w, http.StatusNotFound, "channel_not_found", "channel manifest not found")
			return
		}
	}

	if strings.TrimSpace(spec.UpstreamBase) == "" {
		providers.WriteJSONError(w, http.StatusServiceUnavailable, "channels_unconfigured", "channels upstream is not configured")
		return
	}

	cachePrefix := spec.CachePrefix
	if cachePrefix == "" {
		cachePrefix = "channels"
	}
	upstreamURL := strings.TrimRight(spec.UpstreamBase, "/") + "/" + cleanRel
	cacheKey := filepath.Join(cachePrefix, filepath.FromSlash(cleanRel))

	var validateBody func([]byte) error
	if expectedSchema := strings.TrimSpace(spec.ExpectedSchema); expectedSchema != "" {
		validateBody = func(raw []byte) error {
			if !validateExpectedChannelSchema(raw, expectedSchema) {
				return &providers.PayloadValidationError{
					Code:    "invalid_channel_schema",
					Message: "channel manifest schema mismatch",
				}
			}
			return nil
		}
	}

	st.ServeCachedBuffered(w, r, providers.BufferedRequest{
		CacheKey:     cacheKey,
		UpstreamURL:  upstreamURL,
		TTL:          time.Duration(ttlSec) * time.Second,
		Immutable:    immutable,
		TierOverride: "hot",
		ValidateBody: validateBody,
	})
}
