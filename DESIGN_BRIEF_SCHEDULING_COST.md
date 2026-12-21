# Design Brief: Queue Scheduling Cost

## Purpose

Define how httplane should manage scheduler work as the configured waiting queue grows, while preserving request ordering, quota eligibility, cancellation, and starvation protection.

## User need

The default queue holds 128 waiting requests. Applications can raise that limit, and need to understand how this affects scheduler CPU and request-start responsiveness. The scheduler must continue to bypass a temporarily blocked request when a later request fits, without allowing long-waiting work to starve.

## Current behavior

The scheduler owns the waiting queue and processes it in scheduling passes. On each pass it:

1. Removes canceled jobs.
2. Sorts the remaining jobs by effective priority, deadline and expected duration, value, then submission sequence. Priority is promoted with queue age.
3. Walks the sorted queue to find the first job that fits every configured rolling-window limit and token bucket.
4. Admits that job and repeats while in-flight capacity and quota allow.

For `n` waiting requests and `m` configured quota dimensions, one pass has approximate dominant work of `O(n log n + n·m)`. Canceled-job cleanup adds `O(n)`. The work can repeat after admissions, arrivals, completions, and timer wakeups, so a busy pass that admits several jobs may perform multiple sorts and eligibility scans.

```text
waiting queue (n)
      │
      ├── prune canceled jobs                         O(n)
      ├── sort by scheduling rank                     O(n log n)
      └── find first job fitting all quota dimensions  O(n·m)
                            │
                            └── admit, then pass again if capacity remains
```

The scan allows a lower-ranked, lower-cost request to proceed when a higher-ranked request is temporarily blocked by quota. This improves utilization but makes eligibility part of queue selection and can delay larger-cost work under repeated arrivals. Age-based priority promotion is the existing starvation protection.

## Goals

- Keep default-queue scheduling straightforward and predictable.
- Preserve ordering among requests that are currently eligible.
- Preserve bypass of temporarily quota-blocked jobs.
- Preserve cancellation cleanup and queue-slot release.
- Keep aging-based starvation protection effective as queue size grows.
- Establish measurable criteria for deciding whether the current representation needs to change.

## Out of scope

- Changing the public queue-size default or maximum.
- Changing quota semantics, request cost accounting, or in-flight limits.
- Replacing scheduling hints or their tie-breaking rules.
- Introducing approximate or nondeterministic ordering.

## Scaling options

| Representation | Sorting and selection cost | Main tradeoff |
| --- | --- | --- |
| Sort full queue, then scan (current) | `O(n log n + n·m)` per pass | Simple, deterministic, supports eligible-job bypass directly. |
| Ordered structure plus eligibility indexes | Potentially less repeated ordering work | More complex updates across quota dimensions; must still find the highest-ranked eligible job. |
| Separate queues by quota or cost class | Can reduce scans for known classes | Requires explicit classification and can complicate fairness across classes. |
| Heap of all jobs | `O(log n)` top access/update | Does not efficiently find the first eligible job behind a blocked head; age promotion also changes rank over time. |

A heap alone is therefore not a drop-in optimization. Any alternative must account for the fact that a request’s eligibility changes as rolling-window entries expire and token buckets refill, even when the request’s rank does not change.

## Recommended direction

Keep the current representation for the default queue size. Before supporting substantially larger queues as a common workload, benchmark scheduler-pass latency and CPU under representative conditions: mixed request costs, multiple quota dimensions, blocked high-ranked jobs, frequent arrivals/completions, cancellations, and aging promotions.

If measurements show scheduler work is material, evaluate an ordered structure with eligibility-aware selection. Require it to preserve the same observable scheduling rules and compare it against the current implementation under the same benchmark workloads. Avoid adding indexes or queue classes until measurements identify which work dominates.

Run the in-package selection benchmark with `go test -run '^$' -bench '^BenchmarkSchedulerSelection$' -benchmem`. It reports time per operation, allocations, and throughput for queue sizes 128, 1,024, and 8,192 with one and four rolling-window dimensions. Each operation sorts with the production comparator, then repeatedly scans for and admits eligible weighted jobs; high-ranked cost-4 jobs are blocked while cost-1 jobs can bypass them. This isolates sorting and eligibility work and models several admissions after a single ordering pass. It does not measure scheduler goroutine wakeups, cancellation pruning, transport work, or end-to-end request-start latency; use a system-level workload benchmark for those effects before changing the queue representation.

For a real-client backlog workload with pass metrics, run `go test -run '^$' -bench '^BenchmarkSchedulerWorkload$' -benchtime=1x -benchmem`. This reports wall time and allocations, average and maximum pass duration, scans per admission, admissions per pass, queue high-water mark, and median/95th percentile submission-to-admission latency. To collect CPU samples, add `-cpuprofile scheduler.cpu.prof` and inspect with `pprof -top scheduler.cpu.prof`. The workload queues concurrent jobs behind a cooldown, warms each rolling window so high-cost heads are blocked while one-unit jobs can bypass them, then cancels jobs left waiting after available quota is used. It stresses burst arrival and blocked-head selection; the many submitting goroutines make its CPU profile include runtime scheduling cost as well as httplane work.

### Workload benchmark and first optimization

The first one-iteration run on Windows/amd64, AMD Ryzen 9 3900X measured wall time of 0.77–1.01 ms at 128 jobs, 19.3–20.8 ms at 1,024 jobs, and 836–844 ms at 8,192 jobs. The 8,192-job p50 start latency was 823–829 ms. Metrics showed thousands of scheduler passes as concurrent arrivals were accepted, repeatedly sorting a growing queue even while the cooldown prevented admission.

The scheduler now drains request senders that are already waiting after receiving an arrival, then performs one pass for that burst. Repeating the same workload measured 0.70–0.76 ms at 128 jobs, 6.64–6.67 ms at 1,024 jobs, and 48.4–52.9 ms at 8,192 jobs. The 8,192-job p50 start latency fell to 37–39 ms. This keeps queue ordering and eligibility selection unchanged while amortizing sorts across concurrent arrivals. A CPU profile of the optimized 8,192-job run showed the benchmark harness and Go runtime accounted for most sampled CPU; scheduler code accounted for about 7% cumulative CPU, so further queue-selection optimization needs a more focused profile or a different workload before it is justified.

### Initial benchmark results

On Windows/amd64 with an AMD Ryzen 9 3900X, `go test -run '^$' -bench '^BenchmarkSchedulerSelection$' -benchmem -count=3` measured:

| Queue | Quota dimensions | Time per operation | Bytes/op |
| ---: | ---: | ---: | ---: |
| 128 | 1 | 14.4–14.8 µs | 5,752 |
| 128 | 4 | 19.5–19.9 µs | 19,352 |
| 1,024 | 1 | 115–116 µs | 14,072 |
| 1,024 | 4 | 123–124 µs | 27,672 |
| 8,192 | 1 | 955–977 µs | 70,136 |
| 8,192 | 4 | 968–985 µs | 83,736 |

These results support keeping the straightforward representation for the default queue: the measured sort-and-selection operation is about 15–20 µs there. At 8,192 queued jobs it approaches 1 ms, so workloads that commonly operate at that size should measure scheduler CPU and request-start latency end to end before adopting larger queue limits. The modest difference between one and four dimensions in the largest case suggests sorting dominates this workload; it does not establish that for workloads with more heavily blocked heads or more admissions. The benchmark excludes cancellation cleanup and scheduler wakeups, so it is directional evidence, not a basis for a replacement data structure by itself.

## Acceptance criteria

- The per-pass cost model is documented and reflects sorting, cancellation pruning, and quota eligibility checks.
- Benchmarks cover the default queue size and larger queue sizes with one and multiple quota dimensions.
- Benchmarks include blocked queue heads and weighted jobs so any optimization measures eligible-job selection, not only top-of-queue access.
- Any replacement preserves deterministic tie-breaking, age-based promotion, eligible-job bypass, cancellation behavior, and accurate queue-slot accounting.
- Results report scheduler CPU and latency as queue size grows, including the cost of passes that admit multiple requests.

## Risks and constraints

- Full-queue sorting can dominate when large queues trigger frequent scheduling passes.
- Scanning for an eligible request can dominate when many high-ranked jobs are quota-blocked or when many quota dimensions are configured.
- Strict head-of-line scheduling would lower selection work but could leave available request capacity unused.
- A more complex indexed design can reduce repeated work but risks stale eligibility, incorrect fairness, or behavior changes around age promotion and quota refill.
- Queue size alone does not determine the right design; arrival rate, pass frequency, quota mix, and blocked-job distribution all affect cost.
