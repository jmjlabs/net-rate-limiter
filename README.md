# net-rate-limiter

High-concurrency HTTP reverse-proxy gateway and lock-striped rate-limiting engine in Go 1.27 implementing Token Bucket, Fixed Window, Sliding Window Log, and Sliding Window Counter quotas with `X-RateLimit-*` / `Retry-After` telemetry and a Go WebAssembly virtual-clock playground.

## System Intention & Functional Specification

`net-rate-limiter` enforces per-tenant and per-IP traffic quotas either as an embeddable Go package or as a standalone HTTP reverse-proxy admission gateway:

- **Four Canonical Quota Algorithms:** Supports continuous-refill `token-bucket` (decoupled sustained rate and burst capacity), low-overhead `fixed-window`, exact timestamp-ring `sliding-log`, and constant-space weighted `sliding-counter`.
- **FNV-1a Lock-Striped Sharding:** Partitions per-key state across configurable hash shards (`32` default) so concurrent evaluations for distinct tenants do not contend on a single global mutex.
- **RFC-Compliant HTTP Admission Gateway:** Emits `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `429 Too Many Requests` + `Retry-After` responses, keying on `X-API-Key`, optional `X-Forwarded-For`, or socket `RemoteAddr`.
- **Bounded Memory Lifecycle:** Background janitor sweeps evict idle tenant records past a configurable TTL window while exposing live operational metrics at `/__rl/metrics`.

## Architecture & Data Flow

```text
  HTTP Request (X-API-Key / IP)
               |
               v
 +--------------------------------------------------------+
 |                    net-rate-limiter                    |
 |                                                        |
 |  +--------------------+     +-----------------------+  |
 |  | middleware.Guard   |---->| FNV-1a Hash Partition |  |
 |  | Key Extractor      |     | (32 Lock-Striped Maps)|  |
 |  +--------------------+     +-----------+-----------+  |
 |                                         |              |
 |              +--------------------------+              |
 |              v                                         |
 |  +--------------------------------------------------+  |
 |  | Algorithm Evaluator (Injectable Monotonic Clock) |  |
 |  | - Token Bucket / Fixed Window                    |  |
 |  | - Sliding Window Log / Sliding Window Counter    |  |
 |  +----------------------+---------------------------+  |
 |                         |                              |
 |            +------------+------------+                 |
 |         [Allow]                   [Reject]             |
 |            |                         |                 |
 |            v                         v                 |
 |   Reverse Proxy / Handler     HTTP 429 + Retry-After   |
 +--------------------------------------------------------+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `cmd/net-rate-limiter/main.go` | CLI flag parsing, optional `httputil.ReverseProxy` upstream wiring, `/__rl/metrics` endpoint, idle janitor goroutine, and `-demo` CLI mode. |
| `internal/limiter/limiter.go` | Sharded per-key state storage, injectable `Clock`, four rate-limiting algorithms, idle TTL eviction, and atomic counters. |
| `internal/middleware/http.go` | `http.Handler` wrapper, `X-API-Key` / `X-Forwarded-For` key extraction, `X-RateLimit-*` / `Retry-After` headers, and structured JSON `429` payloads. |
| `internal/demo/demo.go` | Deterministic virtual-clock simulator demonstrating boundary spikes and token refill curves for `make demo` and the Go WASM UI. |
| `cmd/wasm-demo/main.go` | `GOOS=js GOARCH=wasm` bridge exporting interactive quota and clock controls to `web/`. |
| `internal/limiter/limiter_test.go` | Deterministic virtual-clock tests comparing `FixedWindow` vs. `SlidingWindow` boundary bursts, token refills, `429` headers, and idle eviction. |

## Design Decisions & Trade-offs

- **Sliding Window Counter vs. Sliding Window Log:** `sliding-log` achieves exact rolling-window enforcement by storing every accepted timestamp ($O(L)$ memory per active key for limit $L$), whereas `sliding-counter` interpolates the previous window's count weighted by $(1 - \text{elapsedRatio})$ plus the current window's count in $O(1)$ space per key—preventing `fixed-window`'s $2\times$ boundary burst without per-request slice growth.
- **Injectable `Clock` Function:** Passing `Clock func() time.Time` into `limiter.Config` allows sub-millisecond unit testing and interactive browser time-travel without real `time.Sleep` delays or flaky wall-clock assertions.
- **Opt-In `X-Forwarded-For` Trust:** Trusting `X-Forwarded-For` unconditionally on direct internet listeners lets clients spoof arbitrary headers to bypass IP quotas; `-trust-xff` defaults to `false` unless explicitly enabled behind a trusted ingress load balancer.

## Time & Space Complexity

*Note: Complexity reflects $K$ active keys distributed across $S$ hash shards with per-window quota $L$.*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| Token Bucket `AllowN` | $O(1)$ | $O(K)$ total ($O(1)$ per key) |
| Fixed Window `AllowN` | $O(1)$ | $O(K)$ total ($O(1)$ per key) |
| Sliding Window Counter `AllowN` | $O(1)$ | $O(K)$ total ($O(1)$ per key) |
| Sliding Window Log `AllowN` | $O(L)$ worst-case prune, $O(1)$ amortized | $O(K \cdot L)$ timestamp slices |
| Idle Key Eviction (`EvictIdle`) | $O(K + S)$ across shards | $O(1)$ auxiliary |

## Edge Cases Handled

- **Window Boundary Double-Burst Attack:** Verified at $t = 0.9W$ followed by $t = 1.1W$ where `fixed-window` resets while `sliding-log` and `sliding-counter` accurately throttle excess requests.
- **Fractional Token Refill Precision:** Token Bucket tracks floating-point token accumulation against elapsed nanoseconds and caps accumulation strictly at `Burst` capacity after long idle periods.
- **Sub-Second `Retry-After` Rounding:** Rounds fractional `Retry-After` durations upward (`math.Ceil`) to at least `1` second in standard HTTP headers while preserving exact millisecond retry hints in the JSON `429` body.
- **Unbounded Tenant Map Growth:** Periodic `EvictIdle` sweeps reclaim memory from ephemeral scanner IPs without blocking active shards simultaneously.

## Usage & Verification Commands

```bash
# Run formatting check, static analysis, and race-detector test suite
make lint
make test

# Run self-contained local CLI multi-algorithm comparison
make demo

# Build gateway binary and static GitHub Pages WASM playground (./dist)
make build
make build-pages

# Run as an HTTP rate-limiting reverse proxy in front of :9000
./bin/net-rate-limiter -listen :8085 -algorithm sliding-counter -limit 50 -window 1s -upstream http://127.0.0.1:9000
```

## Key Engineering Learnings

- **Lock Granularity Under Skewed Traffic:** Striping FNV-1a hashed keys across 32 independent mutexes substantially reduces cross-tenant lock contention while keeping per-key quota updates strictly linearizable without CAS retry storms.
- **Multi-Window Gap Handling in Sliding Counters:** When a key skips one or more full windows (`st.currWindow < winIdx - 1`), `prevCount` must reset to `0` rather than carrying stale counts from two windows ago into the weighted interpolation.
