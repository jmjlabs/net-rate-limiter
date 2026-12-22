package middleware

import (
	"encoding/json"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jmjlabs/net-rate-limiter/internal/limiter"
)

// KeyFunc extracts a rate-limiting partition key from an incoming HTTP request.
type KeyFunc func(r *http.Request) string

// Guard wraps an http.Handler with RFC-style RateLimit-* and Retry-After headers.
type Guard struct {
	engine       *limiter.Engine
	keyFn        KeyFunc
	trustForward bool
}

// NewGuard constructs an HTTP rate-limiting middleware around engine.
func NewGuard(engine *limiter.Engine, trustForwardedFor bool, keyFn KeyFunc) *Guard {
	g := &Guard{
		engine:       engine,
		trustForward: trustForwardedFor,
	}
	if keyFn != nil {
		g.keyFn = keyFn
	} else {
		g.keyFn = g.defaultClientKey
	}
	return g
}

// Wrap returns an http.Handler enforcing quotas before delegating to next.
func (g *Guard) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := g.keyFn(r)
		dec := g.engine.Allow(key)

		resetSec := int(math.Ceil(dec.ResetAfter.Seconds()))
		if resetSec < 0 {
			resetSec = 0
		}

		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(dec.Limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(dec.Remaining))
		w.Header().Set("X-RateLimit-Reset", strconv.Itoa(resetSec))

		if !dec.Allowed {
			retrySec := int(math.Ceil(dec.RetryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":               "too_many_requests",
				"algorithm":           string(g.engine.Algorithm()),
				"retry_after_seconds": retrySec,
				"retry_after_ms":      dec.RetryAfter.Milliseconds(),
			})
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (g *Guard) defaultClientKey(r *http.Request) string {
	if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
		return "key:" + apiKey
	}
	if g.trustForward {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			first := strings.TrimSpace(strings.Split(xff, ",")[0])
			if first != "" {
				return "ip:" + first
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return "ip:" + host
	}
	if r.RemoteAddr != "" {
		return "ip:" + r.RemoteAddr
	}
	return "ip:anonymous"
}

// StartJanitor periodically evicts idle per-key state until stopCh is closed.
func StartJanitor(engine *limiter.Engine, interval time.Duration, maxIdle time.Duration, stopCh <-chan struct{}) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			engine.EvictIdle(maxIdle)
		}
	}
}
