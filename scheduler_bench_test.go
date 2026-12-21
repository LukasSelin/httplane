package httplane

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// BenchmarkSchedulerSelection measures the dominant work in a scheduler pass:
// sorting by the production comparator, then scanning in rank order for the
// first request that fits every configured quota dimension. Each subbenchmark
// repeatedly admits requests until quota is full, mirroring a busy pass that
// can perform several select/admit cycles.
func BenchmarkSchedulerSelection(b *testing.B) {
	for _, queueSize := range []int{128, 1024, 8192} {
		for _, dimensions := range []int{1, 4} {
			name := fmt.Sprintf("queue=%d/quotas=%d", queueSize, dimensions)
			b.Run(name, func(b *testing.B) {
				jobs := benchmarkJobs(queueSize)
				base := time.Unix(1_700_000_000, 0)
				b.ReportAllocs()
				b.ResetTimer()
				for iter := 0; iter < b.N; iter++ {
					queue := append([]*job(nil), jobs...)
					windows := benchmarkWindows(dimensions, base)
					sortJobsAt(queue, base)
					for len(queue) > 0 {
						idx := -1
						for i, candidate := range queue {
							if allowedCost(windows, candidate.hints.EstimatedCost) {
								idx = i
								break
							}
						}
						if idx < 0 {
							break
						}
						selected := queue[idx]
						queue = append(queue[:idx], queue[idx+1:]...)
						for i := range windows {
							windows[i].total += selected.hints.EstimatedCost
							windows[i].starts = append(windows[i].starts, base)
							windows[i].costs = append(windows[i].costs, selected.hints.EstimatedCost)
						}
					}
				}
			})
		}
	}
}

func benchmarkJobs(n int) []*job {
	jobs := make([]*job, n)
	for i := range jobs {
		// High ranked jobs at the head have cost 4 and are blocked by the
		// seeded quota usage. Lower ranked cost-1 jobs can bypass them.
		cost := 1
		if i < n/4 {
			cost = 4
		}
		jobs[i] = &job{
			sequence:   uint64(i + 1),
			enqueuedAt: time.Unix(1_700_000_000-int64(i%60), 0),
			hints: ScheduleHints{
				Priority:      PriorityNormal,
				Value:         float64(n - i),
				EstimatedCost: cost,
			},
		}
	}
	return jobs
}

func benchmarkWindows(dimensions int, now time.Time) []usage {
	windows := make([]usage, dimensions)
	for i := range windows {
		windows[i] = usage{limit: RateLimit{Limit: 64, Window: time.Minute}}
		// Occupy most of each window so weighted jobs at the queue head are
		// blocked while one-unit requests remain eligible.
		for j := 0; j < 56; j++ {
			windows[i].starts = append(windows[i].starts, now)
			windows[i].costs = append(windows[i].costs, 1)
		}
		windows[i].total = 56
	}
	return windows
}

// Keep benchmark ordering identical to the scheduler's production comparator.
func sortJobsAt(queue []*job, now time.Time) {
	// Match production sorting; sequence is the comparator's final tie-breaker.
	sort.Slice(queue, func(i, j int) bool { return beforeAt(queue[i], queue[j], now, 30*time.Second) })
}
