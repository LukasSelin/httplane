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

`NewClient` returns an error wrapping `ErrInvalidConfig`, and no client, if any rate limit, overflow window, token bucket, or burst pool has a zero or negative limit, capacity, refill, window, or period, or a negative guard, or if `WithSharedQuota` is combined with a token bucket. The error names every offending limit. A limit is never dropped silently, because that would leave the client enforcing less than was asked for.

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

### Sharing a limit between processes

Many APIs limit by IP address, but a client counts only its own requests. When several processes on one machine call the same API, give their clients the same file with `WithSharedQuota`:

```go
client, err := httplane.NewClient(
	httplane.WithWindowLimit("second", httplane.RateLimit{Limit: 10, Window: time.Second, Guard: 25 * time.Millisecond}),
	httplane.WithWindowLimit("hour", httplane.RateLimit{Limit: 2000, Window: time.Hour, Guard: 250 * time.Millisecond}),
	httplane.WithSharedQuota("/shared/example-api.quota", func(err error) {
		if err != nil {
			log.Print("counting alone: ", err)
		} else {
			log.Print("sharing again")
		}
	}),
)
```

Use one file for each quota of the API. The folder, for example a Docker volume, must exist, and every process must be able to write in it: next to the file the client keeps a lock file, with `.lock` added to the name, and at times a temporary one, with `.tmp`.

**What is shared.** The file records what was sent, when, at which quota cost and priority. Each client applies its own limits to all of it, so processes may have different ones. A cooldown from `Retry-After` or `Pause` holds back every client. The part of an overflow window below `ReserveBelow` is paced for all of them together. A new client counts what is in the file, so a restart forgets nothing. An overflow window counts as used up at the start only if the file does not go back far enough to tell.

**What is not shared.**

- **Order.** Priorities, deadlines and values rank requests within one client only. Between clients, whoever looks first after room opens takes what it can use, and **nothing promises a client a share**. Clients with the same limits and demand get about the same. One with a longer guard or a lower limit than the others sees room later than they do, and can get almost nothing while they are busy. Give the clients of one file the same limits and guards.
- **Machines.** It works between processes on one machine. Different machines and network file systems are not supported.
- **Token buckets.** `NewClient` returns `ErrInvalidConfig` for a token bucket with a shared quota. How full a bucket is depends on everything since it was last full, and the file does not go back that far.
- **Other requests.** Only what these clients send is counted.

**When the file fails.** Sharing never fails a request. If the file cannot be opened, locked within a second, read or written, the client goes on with its own count, on top of what it last knew of the others', and tries again every 5 seconds. When that works it adds what it sent meanwhile. Until then the others do not see its requests, so together they can exceed the limit. The callback is told when sharing stops and, with nil, when it works again. Without a callback nothing shows it.

- A damaged or deleted file is reported and written anew at once from what the client knows. What others had sent just before may be missing, so overflow windows count as used up again.
- A file that is not a quota file, or has a format version that the client does not know, is reported and never changed. Clients of two format versions so do not share; delete the file once all are updated.
- If the clock is set back, what is in the file is moved back with it. A request then counts for at most one more window. If the clock is set forward, clients that start after that forget too early.

**What it costs.** Each time a client admits requests it locks the file, reads what others added, appends 16 bytes for each request, and unlocks it before anything is sent. A client that waits for room does not touch the file; it knows from the last look when to look again. The file never exceeds 256 KiB. When it is full it is replaced by one of at most half that size, in which old requests are counted in coarser steps if they are many, always as later than they were. There is no fsync, so a power cut can lose the last moments. `BenchmarkSharedQuota`, one request at a time with a server that takes no time, on a 4-core Linux VM with ext4:

| | Time for each request | Written for each request |
|---|---|---|
| Not shared | 8 µs | |
| Shared, alone | 27 µs | 19 bytes |
| Shared, 1 other process sending without a pause | 54 µs | 20 bytes |
| Shared, 3 other processes sending without a pause | 107 µs | 21 bytes |

In the simulation in `simulation_test.go`, against a server that takes 10 requests a second, 200 a minute and 2,000 an hour, over 90 minutes in which it can take at most 4,000, with guards of 25 ms on the second and 250 ms on the others:

| Clients | Accepted | Refused (429) |
|---|---|---|
| One | 4000 | 0 |
| Two or three, not shared | 4000 | 4000 for each client after the first |
| Two or three, shared | 4000 | 0 |
| One that is replaced by a new one after 45 minutes, not shared | 3970 | 30 |
| The same, shared | 4000 | 0 |

### Metadata

`WithCategory` and `WithCacheKey` store metadata only. They do not partition quotas, change ordering, cache responses, or deduplicate requests. `WithRetryPolicy` records caller-managed intent only; `Client.Do` does not apply its attempts or backoff and never replays requests automatically.

## Features

- **Multi-dimensional limits:** Support per-second, per-minute, hourly, and other quota windows.
- **Scheduling hints:** Order requests by priority, deadline, expected duration, and caller-provided value.
- **Worker coordination:** Multiple goroutines share one scheduler.
- **Rolling-window limits:** Apply multiple configured request-start limits, with an optional guard and overflow window for servers that count in fixed windows.
- **Shared limits:** Let several processes on one machine keep to one limit together, through a file.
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
- One shared scheduler coordinates workers within a process. Between processes, only the count is shared.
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
