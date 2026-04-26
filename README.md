# Distributed Rate Limiter in Go

A rate limiter built in Go using the **sliding window counter** algorithm. Designed from the ground up with distributed systems in mind — swappable storage backends, injectable clocks for deterministic testing, and atomic shared state as a first-class concern.

> **Status:** Phase 1 complete — pure algorithm, in-memory store, full test suite. Redis backend in progress.

---

## The Algorithm — Sliding Window Counter

### The Problem With Fixed Windows

A naive rate limiter divides time into fixed buckets and counts requests per bucket. The boundary is a blind spot:

```
window = 60s, limit = 100 req/min

11:59:00 ──────────────────── 12:00:00 ──────────────────── 12:01:00
         │  prev window       │        curr window          │
         │  100 requests      │        100 requests         │
         └────────────────────┴─────────────────────────────┘

A user sends 100 requests at 11:59:58 and 100 more at 12:00:02.
Both windows say "allowed" — but 200 requests happened in 4 seconds.
```

### The Fix — Weighted Estimation

Instead of resetting hard at the boundary, we estimate how much of the previous window overlaps with the current lookback:

```
                  true lookback (60 seconds from now)
                  ◄──────────────────────────────────►
                  │                                   │
──────────────────┼──────────────┬────────────────────┼──▶ time
                  │              │                    │
                  │◄─ overlap ──►│◄──── elapsed ─────►│
                  │   ratio=0.25 │                    now
                  │              │
               prev            CurrStart
               window
               boundary

overlap_ratio = (window - elapsed) / window
estimate      = PrevCount × ratio + CurrCount
decision      = estimate + 1 > limit  →  DENY
```

**Concrete example** — window=60s, limit=100, elapsed=45s:

```
PrevCount=80, CurrCount=40

ratio    = (60 - 45) / 60 = 0.25
estimate = 80 × 0.25 + 40 = 60

61 ≤ 100 → ALLOW   (correctly accounts for past traffic)
```

The approximation has a bounded ~1-2% error at window boundaries — acceptable for policy enforcement. This is the same approach used by Cloudflare in production.

---

## The Distributed Problem — Atomicity

In a single process, this is a struct behind a mutex. The moment you have multiple service instances sharing state, you have a race condition:

```
Instance A reads CurrCount=99  →  estimate=99  →  ALLOW
Instance B reads CurrCount=99  →  estimate=99  →  ALLOW  ← stale read
Instance A writes CurrCount=100
Instance B writes CurrCount=100  ← should be 101, limit exceeded
```

This is the same class of bug as non-atomic `i++` across threads in C. Read-modify-write on shared state is never safe without true atomicity.

**The solution: Redis Lua scripts.** Redis is single-threaded in its command execution. A Lua script runs entirely before any other command touches the data — architectural atomicity, one round trip, no retry loops. The equivalent of a hardware CAS at the Redis level.

This is what the `Store` interface is designed for — the in-memory store exists for testing and single-instance use, the Redis store encodes the Lua script atomicity as the production implementation.

---

## Architecture

The system is built in layers. Each layer depends only on interfaces, not concrete types — meaning any layer can be swapped or tested in isolation.

```
┌──────────────────────────────────────────────────────┐
│                    Client Layer                      │
│          HTTP/JSON              gRPC                 │
│        (demo/browser)      (service-to-service)      │
└──────────────────────┬───────────────────────────────┘
                       │
┌──────────────────────▼───────────────────────────────┐
│                   Limiter Layer          ✓ built     │
│   Allow(key string, limit Limit) (Result, error)     │
│   Stateless — all state lives in the store           │
└──────────────────────┬───────────────────────────────┘
                       │
┌──────────────────────▼───────────────────────────────┐
│                    Store Layer                       │
│   Store interface                        ✓ built     │
│                                                      │
│   memoryStore  →  map + sync.RWMutex    ✓ built     │
│   redisStore   →  Lua script atomicity  ⏳ next      │
└──────────────────────┬───────────────────────────────┘
                       │
┌──────────────────────▼───────────────────────────────┐
│               Observability Layer        ⏳ planned   │
│   Prometheus metrics · structured logging            │
└──────────────────────────────────────────────────────┘
```

The `Store` interface is the critical seam. Swapping `memoryStore` for `redisStore` requires zero changes to the algorithm or any layer above it.

---

## What Is Built — Phase 1

### Types

| Type | Kind | Purpose |
|---|---|---|
| `Limit` | struct | policy input — rate and window duration |
| `Result` | struct | decision output — allowed, remaining, reset/retry timing |
| `windowState` | struct (unexported) | internal per-key counter state |
| `Clock` | interface | time source — swappable for tests |
| `Store` | interface | state backend — swappable for Redis |
| `Limiter` | struct | wires clock + store + algorithm |

### Implementations

| Type | Implements | Notes |
|---|---|---|
| `realClock` | `Clock` | wraps `time.Now()` |
| `fakeClock` | `Clock` | controlled time for tests via `SetTime(t)` |
| `memoryStore` | `Store` | `map[string]windowState` + `sync.RWMutex` |

### Core Function

```go
func allow(state windowState, now time.Time, limit Limit) (Result, windowState)
```

Pure function — no side effects, no dependencies. Takes current state and time, returns a decision and updated state. The algorithm lives entirely here. `Limiter.Allow()` calls it after fetching state from the store and saves the result back.

---

## Testing Strategy

```
TestAllow_SingleRequest   first request on fresh key → allowed, remaining = Rate-1
TestAllow_OverLimit       Rate+1 requests in one window → last one denied, RetryAfter set
TestAllow_SeamCase        boundary burst fixed window misses → sliding window catches it
TestAllow_Concurrent      N goroutines hammer same key → total allowed never exceeds limit
```

All time-dependent tests use `fakeClock` — no `time.Sleep`, no flakiness. The seam case test is the most important: it constructs the exact scenario where a fixed window counter fails and asserts the sliding window handles it correctly.

---

## Key Design Decisions

| Decision | Reasoning |
|---|---|
| `Store` as an interface | Algorithm is completely decoupled from storage — unit tests need no Redis, production needs no code changes |
| `Clock` as an interface | Deterministic time control in tests without mocking frameworks |
| `int64` nanoseconds for timestamps | Matches `time.UnixNano()` and Redis integer storage — no translation layer |
| Pointer receivers on mutable types | `fakeClock` and `memoryStore` mutate fields — value receivers would silently operate on copies |
| `sync.RWMutex` over `sync.Mutex` | Multiple goroutines can read concurrently — only writes need exclusivity |
| Pure `allow()` function | Fully testable in isolation — no store, no clock, just inputs and outputs |

---

## Running

```bash
go test ./...
go test -v ./...      # verbose output
go test -bench=. ./...  # benchmarks
```

---

## References

- [Cloudflare: How we built rate limiting capable of scaling to millions of domains](https://blog.cloudflare.com/counting-things-a-lot-of-different-things/) — original motivation for the sliding window counter approximation
- [go-redis/redis_rate](https://github.com/go-redis/redis_rate) — production Go rate limiter (uses GCRA, a different algorithm worth comparing)
- [Redis Lua scripting](https://redis.io/docs/manual/programmability/lua-api/) — why Lua scripts are atomic
