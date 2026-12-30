# httplane

[![CI](https://github.com/LukasSelin/httplane/actions/workflows/ci.yml/badge.svg)](https://github.com/LukasSelin/httplane/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/LukasSelin/httplane.svg)](https://pkg.go.dev/github.com/LukasSelin/httplane)

**A channel-based, quota-aware HTTP request scheduler for Go.**

httplane helps Go applications coordinate HTTP requests from multiple workers while respecting external API rate limits.

Instead of letting every worker manage its own rate limits, workers submit requests to a shared scheduler. The scheduler controls when requests start and applies configured rolling-window and token-bucket limits.

## Install

```sh
go get github.com/LukasSelin/httplane
```

Requires Go 1.22 or later. httplane has no dependencies outside the standard library.

## Why?

When multiple workers interact with the same API, they can easily exceed its request limits.

httplane provides a central place to:

- Enforce multiple rate limits simultaneously.
- Order queued requests using caller-provided scheduling hints.
- Coordinate workers using Go channels.

## How it works

```text
 Worker 1 ──┐
 Worker 2 ──┼──> Scheduler ──> Rate Limiter ──> HTTP Client ──> API
 Worker 3 ──┘        |
                     ├── Ordered Queue
                     └── Rolling-Window Limits
```

A single scheduler instance owns quota state shared by its workers. Queued requests are ordered by the rules in [Scheduling order](#scheduling-order). Once a request start is admitted, the underlying HTTP request runs concurrently. `WithRateLimit` retains its rolling-window behavior. Token buckets start full and refill according to their configured capacity, refill count, and period. A valid `Retry-After` on a 429 applies a client-wide cooldown to subsequent requests. It is valid in the two forms of RFC 9110: a non-negative whole number of seconds in ASCII digits (`120`), or an HTTP-date in the future (`Wed, 21 Oct 2026 07:28:00 GMT`). Any other value, such as `1.5` or `5m`, is ignored. A cooldown longer than the cap is shortened to the cap, not ignored; the cap is 5 minutes by default and is set with `WithMaxRetryAfter`, where zero or a negative duration selects the default. The cap does not apply to `Pause`.

### Scheduling order

Queued requests are ranked by the first of these that differs:

1. **Priority**, highest first: `PriorityCritical`, `PriorityHigh`, `PriorityNormal`, `PriorityLow`, `PriorityBackground`. Set it with `WithPriority`. **A request without it runs at `PriorityBackground`, the lowest.** Waiting raises a request's priority over time; see `WithPriorityAging` below.
2. **Latest start time**, earliest first: the deadline (`WithDeadline`) minus the expected duration (`WithExpectedDuration`). Requests with a deadline go before those without one. An expected duration has no effect on its own.
3. **Value** (`WithValue`), highest first.
4. **Submission order**, oldest first.

A deadline only affects ordering. It does not cancel a request that misses it; use the context for that.

### Options and behavior

`NewClient` returns an error wrapping `ErrInvalidConfig`, and no client, if any rate limit, overflow window, token bucket, or burst pool has a zero or negative limit, capacity, refill, window, or period, or a negative guard. The error names every offending limit. A limit is never dropped silently, because that would leave the client enforcing less than was asked for.

`WithPriorityAging` controls how often a queued request gains one priority level. It defaults to 30 seconds. Pass zero or a negative duration to disable aging and keep strict priorities; with aging disabled, low-priority requests can wait indefinitely while higher-priority work fills the limit. Context cancellation still ends a wait. For example, `httplane.WithPriorityAging(5 * time.Minute)` promotes a waiting request once every five minutes.

`WithOnAdmit` observes each request as it is admitted, before the HTTP call starts. The callback runs on that request's goroutine, so callbacks for different requests may run concurrently and should be concurrency-safe. `Admission` includes the caller context, request, original priority, quota cost, and time spent waiting since `Do` was called. It is not called for requests canceled or rejected before admission.

`QueueLen` returns a snapshot of requests waiting for admission; in-flight requests are excluded. A canceled request can remain in the count until the scheduler next processes the queue. `Pause(d)` extends the client-wide cooldown from now, including one set by `Retry-After`. Requests already admitted continue, and queued requests retain their place. Non-positive durations and calls after `Close` have no effect.

`WithEstimatedQuotaCost` applies one integer cost uniformly to every configured rolling window and token bucket. Omitted or zero cost means one; negative costs return `ErrInvalidQuotaCost`, and costs larger than any configured limit or bucket capacity return `ErrQuotaCostExceedsLimit` before using queue capacity. Queue order remains based on the scheduling hints. If the highest ranked queued request cannot currently fit, the scheduler can start the first later request that fits; repeated arrivals can delay a large-cost request.

A token bucket's optional `Burst` pool is an alternative source of tokens within that one limit. Requests use the steady bucket first and use the pool only when the steady bucket cannot cover their full cost; costs are never split. Unlike a second `WithTokenBucket`, which is a separate conjunctive limit and requires tokens in both buckets, a burst pool adds capacity and refill allowance to its parent bucket. `ReserveBelow` keeps the pool for requests at or above that caller-set priority until the pool is full; aging does not change this reservation check. Because the default priority is the lowest, requests that should use a reserved pool need `WithPriority`. For example:

```go
httplane.WithTokenBucket("api", httplane.TokenBucket{
	Capacity: 2, Refill: 2, Period: time.Second,
	Burst: &httplane.BurstPool{Capacity: 30, Refill: 30, Period: time.Minute, ReserveBelow: httplane.PriorityNormal},
})
```

### Servers that count in fixed windows

Some servers count requests in fixed windows: a window opens with the first request in it, takes so many, and gives them all back at once when it ends. `WithWindowLimit` is a rolling-window limit with two optional parts for such a server:

```go
httplane.WithWindowLimit("api", httplane.RateLimit{
	Limit: 2, Window: time.Second, Guard: 25 * time.Millisecond,
	Overflow: &httplane.OverflowWindow{
		Limit: 30, Window: time.Minute, Guard: 250 * time.Millisecond,
		ReserveBelow: httplane.PriorityNormal,
	},
})
```

- **`Guard`** counts each request for a little longer than the window. One request may travel slowly and the next fast, so two that leave a window apart can arrive closer together than that. Start with the usual variation in travel time: too little gets requests refused, and too much wastes part of every window.
- **`Overflow`** is a second window for requests that find the first one full. It is not a further limit on every request, as a second `WithRateLimit` would be. A request's cost is counted wholly in one of the two, so a request may cost as much as the larger of them.
- The overflow **counts as used up when the client is created**, because the process before a restart may have used it. It first admits a request after its window and guard have passed.
- **`ReserveBelow`** keeps about half of the overflow for requests at or above that priority. Requests below it are admitted only while at least half of the overflow's limit is left, and are spaced so that together they use no more than its limit per window. As with a burst pool, aging does not change this check, and requests that should use the reserve need `WithPriority`.

Without the optional parts it is the same as `WithRateLimit`.

**Which to choose.** Use a token bucket when the server refills continuously, or when you want requests spread out. Use `WithWindowLimit` when the server counts in windows. A full token bucket admits its capacity at once and then what refills behind it, which within one window is more than the server takes. A rolling window never admits more than its limit within any window's length, wherever the server's own windows fall. In the simulation in `simulation_test.go`, against a server with the limits above, over 15 minutes in which it can take at most 2,250 requests:

| Limit | Accepted | Refused (429) |
|---|---|---|
| Token bucket, 2 per second with a burst pool of 30 per minute | 1828 to 1840 | 336 to 347 |
| `WithRateLimit`, 2 per second | 1744 to 1757 | 41 to 54 |
| `WithWindowLimit` as above, without `ReserveBelow` | 2168 to 2175 | 3 to 8 |

`WithCategory` and `WithCacheKey` store metadata only. They do not partition quotas, change ordering, cache responses, or deduplicate requests. `WithRetryPolicy` records caller-managed intent only; `Client.Do` does not apply its attempts or backoff and never replays requests automatically.

## Features

- **Multi-dimensional limits:** Support per-second, per-minute, hourly, and other quota windows.
- **Scheduling hints:** Order requests by priority, deadline, expected duration, and caller-provided value.
- **Worker coordination:** Multiple goroutines share one scheduler.
- **Rolling-window limits:** Apply multiple configured request-start limits, with an optional guard and overflow window for servers that count in fixed windows.
- **Bounded work:** Queue up to 128 waiting requests and run up to 16 HTTP requests concurrently by default. Configure these limits with `WithMaxQueuedRequests` and `WithMaxInFlightRequests`. `Do` returns `ErrQueueFull` when the waiting queue is full.
- **Shutdown behavior:** After `Close`, new requests and queued requests rejected during shutdown return `ErrClientClosed`. Requests already in flight are allowed to finish.
- **Context support:** Cancel queued requests and stop waiting when contexts expire.

## Example

```go
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/LukasSelin/httplane"
)

func main() {
	client, err := httplane.NewClient(
		httplane.WithRateLimit("second", 10, time.Second),
		httplane.WithRateLimit("minute", 100, time.Minute),
		httplane.WithTokenBucket("burst", httplane.TokenBucket{Capacity: 10, Refill: 10, Period: time.Second}),
		httplane.WithMaxQueuedRequests(128),
		httplane.WithMaxInFlightRequests(16),
	)
	if err != nil {
		log.Fatal(err) // A limit was invalid; err names it.
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/resource", nil)
	if err != nil {
		log.Print(err)
		return
	}
	resp, err := client.Do(ctx, req,
		httplane.WithPriority(httplane.PriorityHigh),
		httplane.WithDeadline(time.Now().Add(time.Second)),
		httplane.WithExpectedDuration(200*time.Millisecond),
	)
	if err != nil {
		log.Print(err)
		return
	}
	defer resp.Body.Close()
	fmt.Println(resp.Status) // Any status can arrive here, including 429.
}
```

Multiple workers can safely use the same client and scheduler.

## Design principles

- Built around Go's standard `net/http`.
- One shared scheduler coordinates workers within a process.
- Channel-based communication and explicit ownership of quota state.
- API-agnostic: limits and policies are configurable.
- Deterministic scheduling without requiring AI or external services.
- Small, composable components rather than a large framework.

## Potential integrations

httplane is designed for APIs with shared request limits, including:

- [SpaceTraders](https://spacetraders.io/)
- Artifacts MMO
- Other HTTP-based APIs with rate limits or request quotas.

## Status

Early development. The API, package structure, and feature set may change before v1.0.0.

## License

[MIT](LICENSE)
