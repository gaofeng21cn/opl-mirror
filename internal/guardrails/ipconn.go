package guardrails

import (
	"net"
	"net/http"
	"strings"
	"sync"
)

const DefaultMaxConnsPerIP = 8

type PerIPConnGuard struct {
	limit  int
	mu     sync.Mutex
	active map[string]int
}

func NewPerIPConnGuard(limit int) *PerIPConnGuard {
	if limit <= 0 {
		return nil
	}
	return &PerIPConnGuard{
		limit:  limit,
		active: make(map[string]int),
	}
}

func (g *PerIPConnGuard) Acquire(ip string) (release func(), ok bool) {
	if g == nil || g.limit <= 0 {
		return func() {}, true
	}
	if ip == "" {
		ip = "unknown"
	}
	g.mu.Lock()
	cur := g.active[ip]
	if cur >= g.limit {
		g.mu.Unlock()
		return nil, false
	}
	g.active[ip] = cur + 1
	g.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			next := g.active[ip] - 1
			if next <= 0 {
				delete(g.active, ip)
			} else {
				g.active[ip] = next
			}
			g.mu.Unlock()
		})
	}, true
}

func ClientIPFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if cf := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); cf != "" {
		if ip := net.ParseIP(cf); ip != nil {
			return ip.String()
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		if ip := net.ParseIP(xri); ip != nil {
			return ip.String()
		}
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first := strings.TrimSpace(strings.Split(xff, ",")[0])
		if ip := net.ParseIP(first); ip != nil {
			return ip.String()
		}
	}
	host := strings.TrimSpace(r.RemoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
		return ip.String()
	}
	return host
}
