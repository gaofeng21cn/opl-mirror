package cache

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"opl-mirror/internal/providers"
)

func newSE013TestStore(t *testing.T) *Store {
	t.Helper()
	cfg := compileTestCacheConfig(t, "", false)
	dir := t.TempDir()
	st, err := NewStore(dir, Options{
		HotMaxBytes:     64 * 1024 * 1024,
		HeavyMaxBytes:   128 * 1024 * 1024,
		MinFreeBytes:    1024,
		FreeBytesFn:     func(string) (int64, error) { return 10 * 1024 * 1024 * 1024, nil },
		EnableRangeWarm: true,
	}, cfg)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestSE013TriggerBackgroundStreamWarmSingleFlightAndBoundedConcurrency(t *testing.T) {
	st := newSE013TestStore(t)

	var sameKeyHits atomic.Int32
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/same.bin" {
			sameKeyHits.Add(1)
			<-gate
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello-mirror-warm"))
	}))
	defer srv.Close()

	ctx := st.WithUpstreamClient(context.Background(), srv.Client())
	dataPath := filepath.Join(st.CacheDir(), "stream", "same.bin")
	req := providers.StreamRequest{
		CacheKey:    "stream/same.bin",
		UpstreamURL: srv.URL + "/same.bin",
		TTL:         time.Hour,
		Immutable:   true,
	}

	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st.triggerBackgroundStreamWarm(ctx, dataPath, req)
		}()
	}
	wg.Wait()
	close(gate)
	st.WaitBackground()

	if got := sameKeyHits.Load(); got != 1 {
		t.Fatalf("expected atomic pre-reservation to coalesce 24 concurrent warms into 1 upstream fetch, got %d", got)
	}
	if _, _, fresh, ok := st.ReadFreshOrStale(req.CacheKey); !ok || !fresh {
		t.Fatalf("expected warmed entry to be committed and fresh")
	}

	var active, peak atomic.Int32
	hold := make(chan struct{})
	boundedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := active.Add(1)
		for {
			old := peak.Load()
			if cur <= old || peak.CompareAndSwap(old, cur) {
				break
			}
		}
		<-hold
		active.Add(-1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("payload"))
	}))
	defer boundedSrv.Close()

	bctx := st.WithUpstreamClient(context.Background(), boundedSrv.Client())
	for i := 0; i < 12; i++ {
		key := filepath.Join("stream", "item-"+string(rune('a'+i)))
		st.triggerBackgroundStreamWarm(bctx, filepath.Join(st.CacheDir(), key), providers.StreamRequest{
			CacheKey:    key,
			UpstreamURL: boundedSrv.URL + "/" + key,
			TTL:         time.Hour,
		})
	}
	time.Sleep(40 * time.Millisecond)
	close(hold)
	st.WaitBackground()

	if p := peak.Load(); p > maxBackgroundStreamWarms || p < 1 {
		t.Fatalf("expected peak concurrent background warms in [1, %d], got %d", maxBackgroundStreamWarms, p)
	}
}

func TestSE013StreamIdleWatchdogAbortsStalledReadButAllowsActiveTransfer(t *testing.T) {
	st := newSE013TestStore(t)
	st.SetStreamIdleTimeout(80 * time.Millisecond)

	tr, ok := st.BaseHTTPClient().Transport.(*http.Transport)
	if !ok || tr.ResponseHeaderTimeout != 20*time.Second || tr.TLSHandshakeTimeout != 10*time.Second {
		t.Fatalf("unexpected transport deadlines: %+v", tr)
	}
	if st.MetadataClient(context.Background()).Timeout != metadataClientTimeout {
		t.Fatalf("expected 30s metadata client timeout, got %v", st.MetadataClient(context.Background()).Timeout)
	}

	unblockStall := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		if r.URL.Path == "/stalled" {
			_, _ = w.Write([]byte("part1"))
			if flusher != nil {
				flusher.Flush()
			}
			<-unblockStall
			return
		}
		for i := 0; i < 4; i++ {
			time.Sleep(35 * time.Millisecond)
			_, _ = w.Write([]byte("chunk"))
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()
	defer close(unblockStall)

	start := time.Now()
	rec := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodGet, "http://mirror.local/stalled", nil)
	httpReq = httpReq.WithContext(st.WithUpstreamClient(httpReq.Context(), srv.Client()))
	st.ServeCachedStreamOrRange(rec, httpReq, providers.StreamRequest{
		CacheKey:    "stream/stalled.bin",
		UpstreamURL: srv.URL + "/stalled",
		TTL:         time.Hour,
	})
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("stalled stream took too long to abort: %v", elapsed)
	}
	if _, _, _, cached := st.ReadFreshOrStale("stream/stalled.bin"); cached {
		t.Fatalf("truncated stalled stream must not commit to cache")
	}

	rec2 := httptest.NewRecorder()
	httpReq2 := httptest.NewRequest(http.MethodGet, "http://mirror.local/active", nil)
	httpReq2 = httpReq2.WithContext(st.WithUpstreamClient(httpReq2.Context(), srv.Client()))
	st.ServeCachedStreamOrRange(rec2, httpReq2, providers.StreamRequest{
		CacheKey:    "stream/active.bin",
		UpstreamURL: srv.URL + "/active",
		TTL:         time.Hour,
	})
	if rec2.Body.String() != "chunkchunkchunkchunk" {
		t.Fatalf("unexpected active stream body %q", rec2.Body.String())
	}
	if _, _, fresh, cached := st.ReadFreshOrStale("stream/active.bin"); !cached || !fresh {
		t.Fatalf("expected active chunked stream to commit fresh cache entry")
	}
}
