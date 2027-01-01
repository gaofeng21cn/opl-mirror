package providers

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"opl-mirror/internal/config"
)

type EntryMeta struct {
	ContentType         string `json:"content_type,omitempty"`
	DockerContentDigest string `json:"docker_content_digest,omitempty"`
	ETag                string `json:"etag,omitempty"`
	UpstreamETag        string `json:"upstream_etag,omitempty"`
	Tier                string `json:"tier,omitempty"`
	CachedAt            int64  `json:"cached_at"`
	TTLSeconds          int64  `json:"ttl_seconds"`
	Immutable           bool   `json:"immutable"`
	Size                int64  `json:"size"`
	ExpireImmutable     bool   `json:"expire_immutable,omitempty"`
}

type PayloadValidationError struct {
	Code    string
	Message string
}

func (e *PayloadValidationError) Error() string {
	return e.Message
}

type BufferedRequest struct {
	CacheKey     string
	UpstreamURL  string
	FullRepo     string
	TTL          time.Duration
	Immutable    bool
	ExpectedSHA  string
	ExtraHeaders map[string]string
	TierOverride string
	ReplaceFrom  string
	ReplaceTo    string
	ValidateBody func([]byte) error
}

type StreamRequest struct {
	CacheKey        string
	UpstreamURL     string
	FullRepo        string
	TTL             time.Duration
	Immutable       bool
	ExpectedSHA     string
	SkipDiskCache   bool
	TierOverride    string
	ExpireImmutable bool
}

type PrewarmTarget struct {
	CleanPath    string
	ForceMutable bool
	Optional     bool
}

type Backend interface {
	CacheDir() string
	EnableSWR() bool
	SubmitBackground(fn func(ctx context.Context)) bool
	ReadFreshOrStale(relKey string) (dataPath string, meta EntryMeta, fresh, stale bool)
	ServeLocalFile(w http.ResponseWriter, r *http.Request, dataPath string, meta EntryMeta, statusHeader string)
	ServeCachedBuffered(w http.ResponseWriter, r *http.Request, req BufferedRequest)
	ServeCachedStreamOrRange(w http.ResponseWriter, r *http.Request, req StreamRequest)
	CommitBytes(relKey string, body []byte, meta EntryMeta) error
	DoSingleFlight(key string, fn func() error) error
	FetchSmallJSON(ctx context.Context, targetURL string, out any) error
	OpenUpstream(ctx context.Context, upstreamURL, fullRepo, rangeHeader string, extraHeaders map[string]string) (*http.Response, error)
	BaseHTTPClient() *http.Client
	WithUpstreamClient(ctx context.Context, client *http.Client) context.Context
}

type Provider interface {
	Kind() string
	ServeRoute(b Backend, w http.ResponseWriter, r *http.Request, cr *config.CompiledRoute, rel string)
	DiscoverPrewarmTargets(ctx context.Context, b Backend, cr *config.CompiledRoute, forceRefresh bool) (targets []PrewarmTarget, wasFresh bool, err error)
}

func WriteJSONError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":   code,
		"message": message,
	})
}
