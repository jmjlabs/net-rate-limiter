package demo

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/jmjlabs/net-rate-limiter/internal/limiter"
)

// Request describes a virtual-clock traffic simulation command.
type Request struct {
	Action    string `json:"action"`
	Algorithm string `json:"algorithm"`
	Limit     int    `json:"limit"`
	Burst     int    `json:"burst"`
	WindowMs  int    `json:"window_ms"`
	ClientKey string `json:"client_key"`
	Count     int    `json:"count"`
	AdvanceMs int    `json:"advance_ms"`
}

// StepResult captures a single simulated request outcome on the virtual timeline.
type StepResult struct {
	TimeOffsetMs int64  `json:"time_offset_ms"`
	Key          string `json:"key"`
	Allowed      bool   `json:"allowed"`
	Remaining    int    `json:"remaining"`
	RetryAfterMs int64  `json:"retry_after_ms"`
}

// Response returns timeline trace events and sharded engine telemetry.
type Response struct {
	Algorithm string          `json:"algorithm"`
	NowMs     int64           `json:"now_ms"`
	TraceLog  string          `json:"trace_log"`
	Events    []StepResult    `json:"events"`
	Metrics   limiter.Metrics `json:"metrics"`
}

// Engine wraps a virtual clock and sharded limiter.Engine for deterministic interactive demos.
type Engine struct {
	mu        sync.Mutex
	epoch     time.Time
	now       time.Time
	algo      limiter.Algorithm
	limit     int
	burst     int
	windowMs  int
	limEngine *limiter.Engine
}

// NewEngine initializes a Token Bucket simulator (Limit=5/s, Burst=5).
func NewEngine() *Engine {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	e := &Engine{
		epoch:    t0,
		now:      t0,
		algo:     limiter.TokenBucket,
		limit:    5,
		burst:    5,
		windowMs: 1000,
	}
	e.rebuildLocked()
	return e
}

func (e *Engine) rebuildLocked() {
	lim, err := limiter.New(limiter.Config{
		Algorithm: e.algo,
		Limit:     e.limit,
		Burst:     e.burst,
		Window:    time.Duration(e.windowMs) * time.Millisecond,
		Shards:    16,
		Clock: func() time.Time {
			return e.now
		},
	})
	if err == nil {
		e.limEngine = lim
	}
}

// DispatchJSON parses JSON commands from the WebAssembly browser UI.
func (e *Engine) DispatchJSON(raw string) string {
	var req Request
	_ = json.Unmarshal([]byte(raw), &req)
	res := e.Execute(req)
	out, _ := json.Marshal(res)
	return string(out)
}

// Execute advances virtual time, reconfigures algorithms, or fires request bursts.
func (e *Engine) Execute(req Request) Response {
	e.mu.Lock()
	defer e.mu.Unlock()

	reconfig := false
	if req.Algorithm != "" && limiter.Algorithm(req.Algorithm) != e.algo {
		e.algo = limiter.Algorithm(req.Algorithm)
		reconfig = true
	}
	if req.Limit > 0 && req.Limit != e.limit {
		e.limit = req.Limit
		reconfig = true
	}
	if req.Burst > 0 && req.Burst != e.burst {
		e.burst = req.Burst
		reconfig = true
	}
	if req.WindowMs > 0 && req.WindowMs != e.windowMs {
		e.windowMs = req.WindowMs
		reconfig = true
	}

	if req.Action == "reset" || reconfig {
		e.now = e.epoch
		e.rebuildLocked()
		if req.Action == "reset" {
			return Response{
				Algorithm: string(e.algo),
				NowMs:     0,
				TraceLog:  fmt.Sprintf("[reset] algorithm=%s limit=%d burst=%d window=%dms", e.algo, e.limit, e.burst, e.windowMs),
				Metrics:   e.limEngine.Snapshot(),
			}
		}
	}

	var trace strings.Builder
	var events []StepResult

	if req.Action == "boundary_demo" {
		e.now = e.epoch.Add(time.Duration(e.windowMs-100) * time.Millisecond)
		key := "tenant:edge-burst"
		fmt.Fprintf(&trace, "[boundary-test] algorithm=%s limit=%d window=%dms\n", e.algo, e.limit, e.windowMs)
		for i := 0; i < e.limit; i++ {
			d := e.limEngine.Allow(key)
			off := e.now.Sub(e.epoch).Milliseconds()
			events = append(events, StepResult{TimeOffsetMs: off, Key: key, Allowed: d.Allowed, Remaining: d.Remaining, RetryAfterMs: d.RetryAfter.Milliseconds()})
			fmt.Fprintf(&trace, "t=+%04dms | %s -> allowed=%v remaining=%d\n", off, key, d.Allowed, d.Remaining)
		}
		e.now = e.now.Add(200 * time.Millisecond)
		fmt.Fprintf(&trace, "--- crossed window boundary (+200ms -> t=+%04dms) ---\n", e.now.Sub(e.epoch).Milliseconds())
		for i := 0; i < 3; i++ {
			d := e.limEngine.Allow(key)
			off := e.now.Sub(e.epoch).Milliseconds()
			events = append(events, StepResult{TimeOffsetMs: off, Key: key, Allowed: d.Allowed, Remaining: d.Remaining, RetryAfterMs: d.RetryAfter.Milliseconds()})
			fmt.Fprintf(&trace, "t=+%04dms | %s -> allowed=%v remaining=%d retry_after=%dms\n", off, key, d.Allowed, d.Remaining, d.RetryAfter.Milliseconds())
		}
		return Response{
			Algorithm: string(e.algo),
			NowMs:     e.now.Sub(e.epoch).Milliseconds(),
			TraceLog:  strings.TrimSpace(trace.String()),
			Events:    events,
			Metrics:   e.limEngine.Snapshot(),
		}
	}

	if req.AdvanceMs > 0 {
		e.now = e.now.Add(time.Duration(req.AdvanceMs) * time.Millisecond)
		fmt.Fprintf(&trace, "[clock] advanced +%dms (now t=+%dms)\n", req.AdvanceMs, e.now.Sub(e.epoch).Milliseconds())
	}

	if req.Action == "evict" {
		removed := e.limEngine.EvictIdle(time.Duration(e.windowMs) * time.Millisecond)
		fmt.Fprintf(&trace, "[janitor] evicted %d idle key(s)", removed)
		return Response{
			Algorithm: string(e.algo),
			NowMs:     e.now.Sub(e.epoch).Milliseconds(),
			TraceLog:  strings.TrimSpace(trace.String()),
			Metrics:   e.limEngine.Snapshot(),
		}
	}

	count := req.Count
	if count <= 0 {
		if req.AdvanceMs > 0 {
			return Response{
				Algorithm: string(e.algo),
				NowMs:     e.now.Sub(e.epoch).Milliseconds(),
				TraceLog:  strings.TrimSpace(trace.String()),
				Metrics:   e.limEngine.Snapshot(),
			}
		}
		count = 1
	}
	if count > 30 {
		count = 30
	}
	key := strings.TrimSpace(req.ClientKey)
	if key == "" {
		key = "ip:203.0.113.42"
	}

	for i := 0; i < count; i++ {
		dec := e.limEngine.Allow(key)
		off := e.now.Sub(e.epoch).Milliseconds()
		events = append(events, StepResult{
			TimeOffsetMs: off,
			Key:          key,
			Allowed:      dec.Allowed,
			Remaining:    dec.Remaining,
			RetryAfterMs: dec.RetryAfter.Milliseconds(),
		})
		status := "200 OK"
		if !dec.Allowed {
			status = fmt.Sprintf("429 Too Many Requests (Retry-After: %dms)", dec.RetryAfter.Milliseconds())
		}
		fmt.Fprintf(&trace, "t=+%04dms | key=%s | %s | X-RateLimit-Remaining=%d\n", off, key, status, dec.Remaining)
	}

	return Response{
		Algorithm: string(e.algo),
		NowMs:     e.now.Sub(e.epoch).Milliseconds(),
		TraceLog:  strings.TrimSpace(trace.String()),
		Events:    events,
		Metrics:   e.limEngine.Snapshot(),
	}
}

// RunCLI compares Fixed Window vs. Sliding Window Counter boundary behavior and Token Bucket refill.
func RunCLI(w io.Writer) error {
	eng := NewEngine()
	_, _ = fmt.Fprintln(w, "=== net-rate-limiter Multi-Algorithm Quota & Boundary Demonstration ===")

	r1 := eng.Execute(Request{Algorithm: "token-bucket", Limit: 4, Burst: 4, WindowMs: 1000, Count: 6})
	_, _ = fmt.Fprintf(w, "\n--- 1. Token Bucket Burst (Limit=4/s, Burst=4, 6 Requests) ---\n%s\n", r1.TraceLog)

	r2 := eng.Execute(Request{AdvanceMs: 500, Count: 3})
	_, _ = fmt.Fprintf(w, "\n--- 2. Token Bucket Partial Refill (+500ms -> +2 Tokens) ---\n%s\n", r2.TraceLog)

	r3 := eng.Execute(Request{Action: "boundary_demo", Algorithm: "fixed-window", Limit: 4, WindowMs: 1000})
	_, _ = fmt.Fprintf(w, "\n--- 3. Fixed Window Boundary Burst (Permits 2x Edge Spike) ---\n%s\n", r3.TraceLog)

	r4 := eng.Execute(Request{Action: "boundary_demo", Algorithm: "sliding-counter", Limit: 4, WindowMs: 1000})
	_, _ = fmt.Fprintf(w, "\n--- 4. Sliding Window Counter Boundary Defense (Blocks Edge Spike) ---\n%s\n", r4.TraceLog)

	return nil
}
