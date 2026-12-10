package cache

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"opl-mirror/internal/providers"
)

func MatchesIfNoneMatch(headerVal, etag string) bool {
	if headerVal == "" || etag == "" {
		return false
	}
	trimmed := strings.TrimSpace(headerVal)
	if trimmed == "*" {
		return true
	}
	for _, candidate := range strings.Split(trimmed, ",") {
		c := strings.TrimSpace(candidate)
		if c == etag || strings.TrimPrefix(c, "W/") == strings.TrimPrefix(etag, "W/") {
			return true
		}
	}
	return false
}

func (s *Store) SetCacheStatusHeaders(h http.Header, status string) {
	h.Set("X-Cache-Status", status)
	if s.CurrentConfig().EmitLegacyHeaders() {
		h.Set("X-OPL-Cache", status)
	}
}

func (s *Store) touchLRU(dataPath string) {
	info, err := os.Stat(dataPath)
	if err != nil {
		return
	}
	now := time.Now()
	if now.Sub(info.ModTime()) > lruTouchInterval {
		if os.Chtimes(dataPath, now, now) == nil {
			s.indexMu.Lock()
			if entry, ok := s.index[dataPath]; ok {
				entry.dataModTime = now
				s.index[dataPath] = entry
			}
			s.indexMu.Unlock()
		}
	}
}

func (s *Store) ServeLocalFile(w http.ResponseWriter, r *http.Request, dataPath string, meta providers.EntryMeta, statusHeader string) {
	f, err := os.Open(dataPath)
	if err != nil {
		s.DeleteIndexForDataPath(dataPath)
		providers.WriteJSONError(w, http.StatusInternalServerError, "cache_read_failed", "unable to open cached file")
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		providers.WriteJSONError(w, http.StatusInternalServerError, "cache_stat_failed", "unable to stat cached file")
		return
	}
	s.touchLRU(dataPath)
	if meta.ContentType != "" {
		w.Header().Set("Content-Type", meta.ContentType)
	}
	if meta.DockerContentDigest != "" {
		w.Header().Set("Docker-Content-Digest", meta.DockerContentDigest)
	}
	if meta.ETag != "" {
		w.Header().Set("ETag", meta.ETag)
		if MatchesIfNoneMatch(r.Header.Get("If-None-Match"), meta.ETag) {
			s.SetCacheStatusHeaders(w.Header(), statusHeader)
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if meta.Immutable {
		if meta.TTLSeconds > 0 {
			w.Header().Set("Cache-Control", fmt.Sprintf("public, max-age=%d, immutable", meta.TTLSeconds))
		} else {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		}
	} else {
		w.Header().Set("Cache-Control", fmt.Sprintf("public, max-age=%d", meta.TTLSeconds))
	}
	s.SetCacheStatusHeaders(w.Header(), statusHeader)

	if accelPrefix := strings.TrimSpace(s.AccelRedirectPrefix()); accelPrefix != "" {
		if rel, rerr := filepath.Rel(s.cacheDir, dataPath); rerr == nil && !strings.HasPrefix(rel, "..") {
			w.Header().Set("X-Accel-Redirect", strings.TrimRight(accelPrefix, "/")+"/"+filepath.ToSlash(rel))
			w.WriteHeader(http.StatusOK)
			return
		}
	}
	http.ServeContent(w, r, filepath.Base(dataPath), info.ModTime(), f)
}
