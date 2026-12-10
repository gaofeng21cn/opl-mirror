package guardrails

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	DefaultEgressLimitMbps = 140
	egressBurstBytes       = 64 * 1024
	streamChunkBytes       = 64 * 1024
)

var CopyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, streamChunkBytes)
		return &buf
	},
}

type EgressRateLimiter struct {
	mu           sync.Mutex
	bytesPerSec  float64
	burst        float64
	tokens       float64
	lastRefillAt time.Time
}

func NewEgressRateLimiter(mbps int) *EgressRateLimiter {
	if mbps <= 0 {
		return nil
	}
	bps := float64(mbps) * 1000 * 1000 / 8.0
	burst := max(float64(egressBurstBytes), bps*0.1)
	return &EgressRateLimiter{
		bytesPerSec:  bps,
		burst:        burst,
		tokens:       burst,
		lastRefillAt: time.Now(),
	}
}

func (l *EgressRateLimiter) WaitN(ctx context.Context, n int) error {
	if l == nil || n <= 0 {
		return nil
	}
	remaining := float64(n)
	for remaining > 0 {
		l.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(l.lastRefillAt).Seconds()
		if elapsed > 0 {
			l.tokens = min(l.burst, l.tokens+elapsed*l.bytesPerSec)
			l.lastRefillAt = now
		}
		step := min(remaining, l.burst)
		if l.tokens >= step {
			l.tokens -= step
			remaining -= step
			l.mu.Unlock()
			continue
		}
		deficit := step - l.tokens
		l.tokens = 0
		remaining -= step
		waitDur := time.Duration(deficit / l.bytesPerSec * float64(time.Second))
		l.lastRefillAt = now.Add(waitDur)
		l.mu.Unlock()

		if waitDur > 0 {
			timer := time.NewTimer(waitDur)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil
}

type ThrottledResponseWriter struct {
	W       http.ResponseWriter
	Ctx     context.Context
	Limiter *EgressRateLimiter
	sent    int64
}

func (tw *ThrottledResponseWriter) Header() http.Header {
	return tw.W.Header()
}

func (tw *ThrottledResponseWriter) WriteHeader(code int) {
	tw.W.WriteHeader(code)
}

func (tw *ThrottledResponseWriter) Write(p []byte) (int, error) {
	if tw.Limiter == nil {
		n, err := tw.W.Write(p)
		tw.sent += int64(n)
		return n, err
	}
	total := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > streamChunkBytes {
			chunk = p[:streamChunkBytes]
		}
		if tw.sent >= egressBurstBytes {
			if err := tw.Limiter.WaitN(tw.Ctx, len(chunk)); err != nil {
				return total, err
			}
		} else if tw.sent+int64(len(chunk)) > egressBurstBytes {
			over := int(tw.sent + int64(len(chunk)) - egressBurstBytes)
			if err := tw.Limiter.WaitN(tw.Ctx, over); err != nil {
				return total, err
			}
		}
		n, err := tw.W.Write(chunk)
		tw.sent += int64(n)
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func (tw *ThrottledResponseWriter) ReadFrom(src io.Reader) (int64, error) {
	if tw.Limiter == nil {
		if rf, ok := tw.W.(io.ReaderFrom); ok {
			n, err := rf.ReadFrom(src)
			tw.sent += n
			return n, err
		}
	}
	bufPtr := CopyBufPool.Get().(*[]byte)
	defer CopyBufPool.Put(bufPtr)
	buf := *bufPtr

	var total int64
	for {
		nr, rerr := src.Read(buf)
		if nr > 0 {
			nw, werr := tw.Write(buf[:nr])
			total += int64(nw)
			if werr != nil {
				return total, werr
			}
			if nr != nw {
				return total, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				return total, nil
			}
			return total, rerr
		}
	}
}

func (tw *ThrottledResponseWriter) Flush() {
	if fl, ok := tw.W.(http.Flusher); ok {
		fl.Flush()
	}
}
