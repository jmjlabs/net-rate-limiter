package limiter

import (
	"errors"
	"hash/fnv"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Algorithm identifies a supported rate-limiting algorithm.
type Algorithm string

// Supported rate-limiting algorithm constants.
const (
	TokenBucket          Algorithm = "token-bucket"
	FixedWindow          Algorithm = "fixed-window"
	SlidingWindowLog     Algorithm = "sliding-log"
	SlidingWindowCounter Algorithm = "sliding-counter"
)

// Clock abstracts time retrieval for deterministic testing and simulation.
type Clock func() time.Time

// Config defines rate-limiting parameters across sharded per-key state machines.
type Config struct {
	Algorithm Algorithm
	Limit     int
	Burst     int
	Window    time.Duration
	Shards    int
	Clock     Clock
}

// Decision describes the outcome of a single rate-limit evaluation.
type Decision struct {
	Allowed    bool          `json:"allowed"`
	Limit      int           `json:"limit"`
	Remaining  int           `json:"remaining"`
	ResetAfter time.Duration `json:"reset_after_ns"`
	RetryAfter time.Duration `json:"retry_after_ns"`
}

// Metrics exports cumulative allowed, rejected, and evicted key counts.
type Metrics struct {
	AllowedTotal  uint64 `json:"allowed_total"`
	RejectedTotal uint64 `json:"rejected_total"`
	EvictedKeys   uint64 `json:"evicted_keys"`
	TrackedKeys   int    `json:"tracked_keys"`
}

type keyState struct {
	lastSeen time.Time

	// Token bucket state
	tokens     float64
	lastRefill time.Time

	// Fixed & sliding window counter state
	currWindow int64
	currCount  int
	prevCount  int

	// Sliding window log state
	timestamps []time.Time
}

type shard struct {
	mu   sync.Mutex
	keys map[string]*keyState
}

// Engine evaluates per-key traffic quotas across sharded lock stripes.
type Engine struct {
	cfg    Config
	clock  Clock
	shards []shard

	allowedTotal  atomic.Uint64
	rejectedTotal atomic.Uint64
	evictedKeys   atomic.Uint64
}

// New validates Config and initializes a sharded rate-limiter Engine.
func New(cfg Config) (*Engine, error) {
	switch cfg.Algorithm {
	case "", TokenBucket:
		cfg.Algorithm = TokenBucket
	case FixedWindow, SlidingWindowLog, SlidingWindowCounter:
	default:
		return nil, errors.New("unsupported rate-limiter algorithm")
	}
	if cfg.Limit <= 0 {
		return nil, errors.New("Limit must be positive")
	}
	if cfg.Burst <= 0 {
		cfg.Burst = cfg.Limit
	}
	if cfg.Window <= 0 {
		cfg.Window = time.Second
	}
	if cfg.Shards <= 0 {
		cfg.Shards = 32
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	shards := make([]shard, cfg.Shards)
	for i := range shards {
		shards[i].keys = make(map[string]*keyState)
	}

	return &Engine{
		cfg:    cfg,
		clock:  clk,
		shards: shards,
	}, nil
}

// Algorithm returns the active rate-limiting algorithm identifier.
func (e *Engine) Algorithm() Algorithm {
	return e.cfg.Algorithm
}

// Allow evaluates whether a single unit of traffic for key is permitted right now.
func (e *Engine) Allow(key string) Decision {
	return e.AllowN(key, 1)
}

// AllowN evaluates whether n units of traffic for key are permitted at the current clock instant.
func (e *Engine) AllowN(key string, n int) Decision {
	if n <= 0 {
		n = 1
	}
	now := e.clock()
	sh := e.shardFor(key)

	sh.mu.Lock()
	st, exists := sh.keys[key]
	if !exists {
		st = &keyState{
			lastSeen:   now,
			tokens:     float64(e.cfg.Burst),
			lastRefill: now,
		}
		sh.keys[key] = st
	}
	st.lastSeen = now

	var dec Decision
	switch e.cfg.Algorithm {
	case FixedWindow:
		dec = e.evalFixedWindow(st, now, n)
	case SlidingWindowLog:
		dec = e.evalSlidingLog(st, now, n)
	case SlidingWindowCounter:
		dec = e.evalSlidingCounter(st, now, n)
	default:
		dec = e.evalTokenBucket(st, now, n)
	}
	sh.mu.Unlock()

	if dec.Allowed {
		e.allowedTotal.Add(1)
	} else {
		e.rejectedTotal.Add(1)
	}
	return dec
}

// EvictIdle removes key entries inactive for longer than maxIdle and returns the evicted count.
func (e *Engine) EvictIdle(maxIdle time.Duration) int {
	if maxIdle <= 0 {
		maxIdle = 2 * e.cfg.Window
	}
	cutoff := e.clock().Add(-maxIdle)
	removed := 0

	for i := range e.shards {
		sh := &e.shards[i]
		sh.mu.Lock()
		for k, st := range sh.keys {
			if st.lastSeen.Before(cutoff) {
				delete(sh.keys, k)
				removed++
			}
		}
		sh.mu.Unlock()
	}
	if removed > 0 {
		e.evictedKeys.Add(uint64(removed))
	}
	return removed
}

// Snapshot returns current engine telemetry counters.
func (e *Engine) Snapshot() Metrics {
	tracked := 0
	for i := range e.shards {
		sh := &e.shards[i]
		sh.mu.Lock()
		tracked += len(sh.keys)
		sh.mu.Unlock()
	}
	return Metrics{
		AllowedTotal:  e.allowedTotal.Load(),
		RejectedTotal: e.rejectedTotal.Load(),
		EvictedKeys:   e.evictedKeys.Load(),
		TrackedKeys:   tracked,
	}
}

func (e *Engine) shardFor(key string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	idx := int(h.Sum32() % uint32(len(e.shards)))
	return &e.shards[idx]
}

func (e *Engine) evalTokenBucket(st *keyState, now time.Time, n int) Decision {
	ratePerSec := float64(e.cfg.Limit) / e.cfg.Window.Seconds()
	capacity := float64(e.cfg.Burst)

	if now.After(st.lastRefill) {
		elapsed := now.Sub(st.lastRefill).Seconds()
		st.tokens = math.Min(capacity, st.tokens+(elapsed*ratePerSec))
		st.lastRefill = now
	}

	need := float64(n)
	if st.tokens >= need {
		st.tokens -= need
		rem := int(math.Floor(st.tokens))
		missing := capacity - st.tokens
		resetDur := time.Duration((missing / ratePerSec) * float64(time.Second))
		return Decision{
			Allowed:    true,
			Limit:      e.cfg.Burst,
			Remaining:  rem,
			ResetAfter: resetDur,
		}
	}

	deficit := need - st.tokens
	retryDur := time.Duration(math.Ceil((deficit/ratePerSec)*1000)) * time.Millisecond
	if retryDur <= 0 {
		retryDur = time.Millisecond
	}
	missing := capacity - st.tokens
	resetDur := time.Duration((missing / ratePerSec) * float64(time.Second))
	return Decision{
		Allowed:    false,
		Limit:      e.cfg.Burst,
		Remaining:  int(math.Floor(st.tokens)),
		ResetAfter: resetDur,
		RetryAfter: retryDur,
	}
}

func (e *Engine) evalFixedWindow(st *keyState, now time.Time, n int) Decision {
	winNs := e.cfg.Window.Nanoseconds()
	winIdx := now.UnixNano() / winNs
	winEnd := time.Unix(0, (winIdx+1)*winNs)
	resetAfter := winEnd.Sub(now)

	if st.currWindow != winIdx {
		st.currWindow = winIdx
		st.currCount = 0
	}

	if st.currCount+n <= e.cfg.Limit {
		st.currCount += n
		return Decision{
			Allowed:    true,
			Limit:      e.cfg.Limit,
			Remaining:  e.cfg.Limit - st.currCount,
			ResetAfter: resetAfter,
		}
	}

	rem := e.cfg.Limit - st.currCount
	if rem < 0 {
		rem = 0
	}
	return Decision{
		Allowed:    false,
		Limit:      e.cfg.Limit,
		Remaining:  rem,
		ResetAfter: resetAfter,
		RetryAfter: resetAfter,
	}
}

func (e *Engine) evalSlidingLog(st *keyState, now time.Time, n int) Decision {
	cutoff := now.Add(-e.cfg.Window)
	validIdx := 0
	for validIdx < len(st.timestamps) && !st.timestamps[validIdx].After(cutoff) {
		validIdx++
	}
	if validIdx > 0 {
		copy(st.timestamps, st.timestamps[validIdx:])
		st.timestamps = st.timestamps[:len(st.timestamps)-validIdx]
	}

	if len(st.timestamps)+n <= e.cfg.Limit {
		for i := 0; i < n; i++ {
			st.timestamps = append(st.timestamps, now)
		}
		reset := e.cfg.Window
		if len(st.timestamps) > 0 {
			reset = st.timestamps[0].Add(e.cfg.Window).Sub(now)
		}
		return Decision{
			Allowed:    true,
			Limit:      e.cfg.Limit,
			Remaining:  e.cfg.Limit - len(st.timestamps),
			ResetAfter: reset,
		}
	}

	retry := e.cfg.Window
	if len(st.timestamps) > 0 {
		retry = st.timestamps[0].Add(e.cfg.Window).Sub(now)
		if retry <= 0 {
			retry = time.Millisecond
		}
	}
	rem := e.cfg.Limit - len(st.timestamps)
	if rem < 0 {
		rem = 0
	}
	return Decision{
		Allowed:    false,
		Limit:      e.cfg.Limit,
		Remaining:  rem,
		ResetAfter: retry,
		RetryAfter: retry,
	}
}

func (e *Engine) evalSlidingCounter(st *keyState, now time.Time, n int) Decision {
	winNs := e.cfg.Window.Nanoseconds()
	winIdx := now.UnixNano() / winNs
	offsetNs := now.UnixNano() - (winIdx * winNs)
	elapsedRatio := float64(offsetNs) / float64(winNs)
	prevWeight := 1.0 - elapsedRatio

	if st.currWindow != winIdx {
		if st.currWindow == winIdx-1 {
			st.prevCount = st.currCount
		} else {
			st.prevCount = 0
		}
		st.currWindow = winIdx
		st.currCount = 0
	}

	estimated := (float64(st.prevCount) * prevWeight) + float64(st.currCount)
	nextEst := estimated + float64(n)
	resetAfter := time.Duration(float64(winNs) * (1.0 - elapsedRatio))

	if nextEst <= float64(e.cfg.Limit) {
		st.currCount += n
		rem := int(math.Floor(float64(e.cfg.Limit) - nextEst))
		if rem < 0 {
			rem = 0
		}
		return Decision{
			Allowed:    true,
			Limit:      e.cfg.Limit,
			Remaining:  rem,
			ResetAfter: resetAfter,
		}
	}

	if resetAfter <= 0 {
		resetAfter = time.Millisecond
	}
	return Decision{
		Allowed:    false,
		Limit:      e.cfg.Limit,
		Remaining:  0,
		ResetAfter: resetAfter,
		RetryAfter: resetAfter,
	}
}
