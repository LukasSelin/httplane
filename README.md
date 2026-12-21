# httplane

**A channel-based, quota-aware HTTP request scheduler for Go.**

httplane helps Go applications coordinate HTTP requests from multiple workers while respecting external API rate limits.

Instead of letting every worker manage its own rate limits, workers submit requests to a shared scheduler. The scheduler controls when requests are executed, which requests get priority, and how available quota is used.

## Why?

When multiple workers interact with the same API, they can easily exceed its request limits.

httplane provides a central place to:

- Enforce multiple rate limits simultaneously.
- Prioritize important requests over background work.
- Coordinate workers using Go channels.
- Avoid unnecessary requests through caching and deduplication.
- Handle rate-limit responses and retries.
- Track request and quota usage.

## How it works

```text
 Worker 1 ──┐
 Worker 2 ──┼──> Scheduler ──> Rate Limiter ──> HTTP Client ──> API
 Worker 3 ──┘        |
                     ├── Priority Queue
                     ├── Quota Manager
                     └── Response Handling
```

A single scheduler instance owns the quota state shared by its workers. Workers communicate with it through channels and receive their results when requests complete.

## Features

- **Multi-dimensional limits:** Support per-second, per-minute, hourly, and other quota windows.
- **Priority scheduling:** Execute critical requests before less important work.
- **Worker coordination:** Multiple goroutines share one scheduler.
- **Quota budgets:** Reserve capacity for important operations.
- **Rate-limit awareness:** Respect HTTP 429 responses and `Retry-After`.
- **Retries and backoff:** Handle transient failures with configurable policies.
- **Caching and deduplication:** Reduce unnecessary API calls.
- **Context support:** Cancel queued requests and stop waiting when contexts expire.
- **Observability:** Inspect queue state, request counts, and quota usage.

## Example

```go
client := httplane.NewClient(
    httplane.WithRateLimit("second", 10, time.Second),
    httplane.WithRateLimit("minute", 100, time.Minute),
)

resp, err := client.Do(ctx, req,
    httplane.WithPriority(httplane.PriorityHigh),
)
```

Multiple workers can safely use the same client and scheduler.

*API design is illustrative and subject to change.*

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

Early development. API, package structure, and feature set may evolve.

## License

TBD
