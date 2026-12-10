package guardrails

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type readerFromRecorder struct {
	hdr          http.Header
	code         int
	usedReadFrom bool
	buf          bytes.Buffer
}

func (r *readerFromRecorder) Header() http.Header {
	return r.hdr
}

func (r *readerFromRecorder) WriteHeader(statusCode int) {
	r.code = statusCode
}

func (r *readerFromRecorder) Write(p []byte) (int, error) {
	return r.buf.Write(p)
}

func (r *readerFromRecorder) ReadFrom(src io.Reader) (int64, error) {
	r.usedReadFrom = true
	return r.buf.ReadFrom(src)
}

func TestClientIPAndPerIPConnGuard(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "10.0.0.2:54321"
	req.Header.Set("X-Forwarded-For", "198.51.100.10, 10.0.0.1")
	req.Header.Set("X-Real-IP", "198.51.100.20")
	req.Header.Set("CF-Connecting-IP", "203.0.113.9")

	if got := ClientIPFromRequest(req); got != "203.0.113.9" {
		t.Fatalf("want CF-Connecting-IP 203.0.113.9, got %q", got)
	}
	req.Header.Del("CF-Connecting-IP")
	if got := ClientIPFromRequest(req); got != "198.51.100.20" {
		t.Fatalf("want X-Real-IP 198.51.100.20, got %q", got)
	}
	req.Header.Del("X-Real-IP")
	if got := ClientIPFromRequest(req); got != "198.51.100.10" {
		t.Fatalf("want X-Forwarded-For 198.51.100.10, got %q", got)
	}

	guard := NewPerIPConnGuard(2)
	rel1, ok1 := guard.Acquire("203.0.113.9")
	rel2, ok2 := guard.Acquire("203.0.113.9")
	if !ok1 || !ok2 {
		t.Fatal("expected first two acquisitions to succeed")
	}
	if _, ok3 := guard.Acquire("203.0.113.9"); ok3 {
		t.Fatal("expected 3rd concurrent connection from same IP to be rejected")
	}
	if relOther, okOther := guard.Acquire("203.0.113.10"); !okOther {
		t.Fatal("expected different IP to succeed")
	} else {
		relOther()
	}

	rel1()
	rel1() // idempotent release
	if rel3, ok3 := guard.Acquire("203.0.113.9"); !ok3 {
		t.Fatal("expected slot to reopen after release")
	} else {
		rel3()
	}
	rel2()
}

func TestThrottledResponseWriterZeroCopyAndRateLimit(t *testing.T) {
	rec := &readerFromRecorder{hdr: make(http.Header)}
	twUnthrottled := &ThrottledResponseWriter{
		W:       rec,
		Ctx:     context.Background(),
		Limiter: nil,
	}
	payload := bytes.Repeat([]byte("Z"), 96*1024)
	// Wrap bytes.NewReader so io.Copy exercises dst.ReadFrom instead of src.WriteTo.
	plainSrc := struct{ io.Reader }{bytes.NewReader(payload)}
	n, err := io.Copy(twUnthrottled, plainSrc)
	if err != nil || n != int64(len(payload)) {
		t.Fatalf("unthrottled copy failed: n=%d err=%v", n, err)
	}
	if !rec.usedReadFrom {
		t.Fatal("expected ThrottledResponseWriter with nil Limiter to delegate to underlying io.ReaderFrom")
	}

	// 8 Mbps = 1,000,000 B/s. Initial writer burst (64 KiB) + initial bucket burst (100 KB) = ~165.5 KB instant;
	// remaining ~162 KB of a 320 KiB stream requires ~162 ms of token refills.
	recThrottled := httptest.NewRecorder()
	limiter := NewEgressRateLimiter(8)
	twThrottled := &ThrottledResponseWriter{
		W:       recThrottled,
		Ctx:     context.Background(),
		Limiter: limiter,
	}
	largePayload := bytes.Repeat([]byte("A"), 320*1024)
	start := time.Now()
	written, err := io.Copy(twThrottled, struct{ io.Reader }{bytes.NewReader(largePayload)})
	elapsed := time.Since(start)
	if err != nil || written != int64(len(largePayload)) {
		t.Fatalf("throttled copy failed: written=%d err=%v", written, err)
	}
	if elapsed < 120*time.Millisecond {
		t.Fatalf("expected throttled stream to take >= 120ms, took %v", elapsed)
	}
}
