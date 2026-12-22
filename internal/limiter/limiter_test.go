package limiter_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jmjlabs/net-rate-limiter/internal/limiter"
	"github.com/jmjlabs/net-rate-limiter/internal/middleware"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestTokenBucketRefillAndBurst(t *testing.T) {
	clk := newFakeClock()
	eng, err := limiter.New(limiter.Config{
		Algorithm: limiter.TokenBucket,
		Limit:     2,
		Burst:     4,
		Window:    time.Second,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for i := 0; i < 4; i++ {
		if d := eng.Allow("client-a"); !d.Allowed {
			t.Fatalf("expected burst token %d allowed", i+1)
		}
	}
	blocked := eng.Allow("client-a")
	if blocked.Allowed || blocked.RetryAfter <= 0 {
		t.Fatalf("expected 5th burst request blocked with RetryAfter > 0, got %+v", blocked)
	}

	// Refill rate is 2 tokens/sec -> 500ms yields 1 token.
	clk.Advance(500 * time.Millisecond)
	if d := eng.Allow("client-a"); !d.Allowed {
		t.Fatalf("expected 1 refilled token after 500ms")
	}
	if d := eng.Allow("client-a"); d.Allowed {
		t.Fatalf("expected second immediate token blocked")
	}
}

func TestBoundarySpikeFixedVsSlidingAlgorithms(t *testing.T) {
	clk := newFakeClock()

	fixed, _ := limiter.New(limiter.Config{
		Algorithm: limiter.FixedWindow,
		Limit:     4,
		Window:    time.Second,
		Clock:     clk.Now,
	})
	slidingLog, _ := limiter.New(limiter.Config{
		Algorithm: limiter.SlidingWindowLog,
		Limit:     4,
		Window:    time.Second,
		Clock:     clk.Now,
	})
	slidingCtr, _ := limiter.New(limiter.Config{
		Algorithm: limiter.SlidingWindowCounter,
		Limit:     4,
		Window:    time.Second,
		Clock:     clk.Now,
	})

	// Move to 900ms inside window 0 and consume 4 requests.
	clk.Advance(900 * time.Millisecond)
	for i := 0; i < 4; i++ {
		if !fixed.Allow("k").Allowed || !slidingLog.Allow("k").Allowed || !slidingCtr.Allow("k").Allowed {
			t.Fatalf("initial 4 requests should pass at +900ms")
		}
	}

	// Cross boundary by +200ms (now at 1.1s -> 100ms into window 1).
	// Fixed window resets completely and allows a 2x boundary spike, while both sliding algorithms block!
	clk.Advance(200 * time.Millisecond)
	if !fixed.Allow("k").Allowed {
		t.Fatal("expected fixed window to reset at boundary")
	}
	if slidingLog.Allow("k").Allowed {
		t.Fatal("expected sliding window log to block boundary burst")
	}
	if slidingCtr.Allow("k").Allowed {
		t.Fatal("expected sliding window counter (prevWeight=0.9 * 4 = 3.6) to block boundary burst")
	}
}

func TestHTTPMiddlewareHeaders429AndEviction(t *testing.T) {
	clk := newFakeClock()
	eng, _ := limiter.New(limiter.Config{
		Algorithm: limiter.SlidingWindowLog,
		Limit:     2,
		Window:    10 * time.Second,
		Clock:     clk.Now,
	})

	guard := middleware.NewGuard(eng, true, nil)
	handler := guard.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	srv := httptest.NewServer(handler)
	defer srv.Close()

	client := &http.Client{Timeout: 2 * time.Second}
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/resource", nil)
		req.Header.Set("X-Forwarded-For", "198.51.100.77")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do %d: %v", i, err)
		}
		_ = resp.Body.Close()

		if i < 2 && resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on request %d, got %d", i+1, resp.StatusCode)
		}
		if i == 2 {
			if resp.StatusCode != http.StatusTooManyRequests {
				t.Fatalf("expected 429 on 3rd request, got %d", resp.StatusCode)
			}
			if resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-RateLimit-Limit") != "2" {
				t.Fatalf("missing rate limit headers: %v", resp.Header)
			}
		}
	}

	clk.Advance(30 * time.Second)
	evicted := eng.EvictIdle(15 * time.Second)
	if evicted != 1 || eng.Snapshot().TrackedKeys != 0 {
		t.Fatalf("expected 1 idle key evicted, got evicted=%d tracked=%d", evicted, eng.Snapshot().TrackedKeys)
	}
}
