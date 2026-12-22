package httplane

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

type immediateTransport struct{ started chan struct{} }

func (t immediateTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.started <- struct{}{}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody, Request: req}, nil
}

type sustainedTransport struct{}

func (sustainedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody, Request: req}, nil
}

// BenchmarkRequestSubmissionSustained measures Do with reusable callers and
// continuously completing requests. Each worker submits its next request as
// soon as the previous response returns, keeping the scheduler under sustained
// concurrency without including client construction in the timed interval.
func BenchmarkRequestSubmissionSustained(b *testing.B) {
	for _, workers := range []int{1, 16, 64, 256} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			client := newTestClient(b,
				WithHTTPClient(&http.Client{Transport: sustainedTransport{}}),
				WithMaxQueuedRequests(workers*2),
				WithMaxInFlightRequests(workers),
			)
			defer client.Close()
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			for worker := range workers {
				count := b.N / workers
				if worker < b.N%workers {
					count++
				}
				wg.Add(1)
				go func(count int) {
					defer wg.Done()
					for range count {
						req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://benchmark.invalid/", nil)
						resp, err := client.Do(ctx, req)
						if err != nil {
							b.Error(err)
							return
						}
						_ = resp.Body.Close()
					}
				}(count)
			}
			wg.Wait()
			b.StopTimer()
		})
	}
}

// BenchmarkSchedulerWorkload fills the real scheduler behind a cooldown, then
// releases it onto a queue with weighted blocked heads. A three-unit quota
// permits cost-1 requests to bypass cost-4 heads, after which remaining jobs
// are canceled. Use -benchtime=1x for a fixed-size workload measurement.
func BenchmarkSchedulerWorkload(b *testing.B) {
	for _, queueSize := range []int{128, 1024, 8192} {
		for _, dimensions := range []int{1, 4} {
			b.Run(fmt.Sprintf("queue=%d/quotas=%d", queueSize, dimensions), func(b *testing.B) {
				b.StopTimer()
				var totalPasses, totalScanned, totalAdmissions uint64
				var totalPassDuration, maxPassDuration time.Duration
				// Each iteration admits three requests after its warmup.
				allStartLatencies := make([]time.Duration, 0, 3*b.N)
				var maxQueue int
				for range b.N {
					metrics := &schedulerMetrics{}
					starts := make(chan struct{}, queueSize+1)
					options := make([]Option, 0, 4+dimensions)
					options = append(options,
						WithHTTPClient(&http.Client{Transport: immediateTransport{started: starts}}),
						WithMaxQueuedRequests(queueSize+1),
						WithMaxInFlightRequests(16),
						withSchedulerMetrics(metrics),
					)
					for i := range dimensions {
						options = append(options, WithRateLimit(fmt.Sprintf("quota-%d", i), 8, time.Hour))
					}
					client := newTestClient(b, options...)
					for range 5 {
						req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://benchmark.invalid/warmup", nil)
						resp, err := client.Do(context.Background(), req)
						if err != nil {
							b.Fatal(err)
						}
						_ = resp.Body.Close()
						<-starts
					}
					metrics.reset()
					client.setCooldown(time.Now().Add(time.Hour))
					contexts := make([]context.CancelFunc, queueSize)
					results := make(chan error, queueSize+1)
					b.StartTimer()
					for i := range queueSize {
						ctx, cancel := context.WithCancel(context.Background())
						contexts[i] = cancel
						cost := 1
						if i < queueSize/4 {
							cost = 4
						}
						go func(cost int) {
							req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://benchmark.invalid/", nil)
							resp, err := client.Do(ctx, req, WithEstimatedQuotaCost(cost), WithValue(float64(queueSize-i)))
							if resp != nil && resp.Body != nil {
								_ = resp.Body.Close()
							}
							results <- err
						}(cost)
					}
					for metrics.snapshot().queueHighWater < queueSize {
						runtime.Gosched()
					}
					client.cooldownMu.Lock()
					client.cooldown = time.Time{}
					client.cooldownMu.Unlock()
					go func() {
						req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://benchmark.invalid/wake", nil)
						resp, err := client.Do(context.Background(), req, WithValue(-1))
						if resp != nil && resp.Body != nil {
							_ = resp.Body.Close()
						}
						results <- err
					}()
					for range 3 {
						<-starts
					}
					for _, cancel := range contexts {
						cancel()
					}
					client.Close()
					for range queueSize + 1 {
						<-results
					}
					b.StopTimer()
					snapshot := metrics.snapshot()
					totalPasses += snapshot.passes
					totalScanned += snapshot.scanned
					totalAdmissions += snapshot.admissions
					totalPassDuration += snapshot.passDuration
					if snapshot.maxPassDuration > maxPassDuration {
						maxPassDuration = snapshot.maxPassDuration
					}
					if snapshot.queueHighWater > maxQueue {
						maxQueue = snapshot.queueHighWater
					}
					allStartLatencies = append(allStartLatencies, snapshot.startLatencies...)
				}
				if totalPasses > 0 {
					b.ReportMetric(float64(totalPassDuration.Microseconds())/float64(totalPasses), "pass-us")
					b.ReportMetric(float64(maxPassDuration.Microseconds()), "max-pass-us")
					b.ReportMetric(float64(totalAdmissions)/float64(totalPasses), "admissions/pass")
				}
				if totalAdmissions > 0 {
					b.ReportMetric(float64(totalScanned)/float64(totalAdmissions), "scans/admission")
				}
				if len(allStartLatencies) > 0 {
					sort.Slice(allStartLatencies, func(i, j int) bool { return allStartLatencies[i] < allStartLatencies[j] })
					b.ReportMetric(float64(allStartLatencies[len(allStartLatencies)/2].Nanoseconds()), "start-p50-ns")
					b.ReportMetric(float64(allStartLatencies[(len(allStartLatencies)-1)*95/100].Nanoseconds()), "start-p95-ns")
				}
				b.ReportMetric(float64(maxQueue), "queue-high-water")
				b.ReportAllocs()
			})
		}
	}
}
