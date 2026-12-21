package httplane

import (
	"context"
	"math"
	"net/http"
	"testing"
	"time"
)

func TestBeforeSchedulingOrder(t *testing.T) {
	base := time.Unix(100, 0)
	tests := []struct {
		name string
		a    *job
		b    *job
		want bool
	}{
		{
			name: "deadline jobs precede jobs without deadlines",
			a:    &job{hints: ScheduleHints{Deadline: base, Value: -10}},
			b:    &job{hints: ScheduleHints{Value: 10}},
			want: true,
		},
		{
			name: "earlier estimated start precedes later start",
			a:    &job{hints: ScheduleHints{Deadline: base.Add(10 * time.Second), ExpectedDuration: 8 * time.Second}},
			b:    &job{hints: ScheduleHints{Deadline: base.Add(10 * time.Second), ExpectedDuration: time.Second}},
			want: true,
		},
		{
			name: "higher value precedes lower value",
			a:    &job{hints: ScheduleHints{Value: 2}},
			b:    &job{hints: ScheduleHints{Value: 1}},
			want: true,
		},
		{
			name: "sequence breaks equal hint ties",
			a:    &job{sequence: 1},
			b:    &job{sequence: 2},
			want: true,
		},
		{
			name: "NaN priority follows numeric values",
			a:    &job{hints: ScheduleHints{Value: 1}},
			b:    &job{hints: ScheduleHints{Value: math.NaN()}},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := before(tt.a, tt.b); got != tt.want {
				t.Fatalf("before(a, b) = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPriorityAgingIntervals(t *testing.T) {
	now := time.Unix(100, 0)
	background := &job{hints: ScheduleHints{Priority: PriorityBackground}, enqueuedAt: now.Add(-time.Hour), sequence: 1}
	normal := &job{hints: ScheduleHints{Priority: PriorityNormal}, enqueuedAt: now, sequence: 2}
	if !beforeAt(normal, background, now, 0) {
		t.Fatal("aging disabled: background request should remain below normal")
	}
	background.enqueuedAt = now.Add(-10*time.Minute + time.Second)
	if !beforeAt(normal, background, now, 5*time.Minute) {
		t.Fatal("custom interval: background request should be below normal before two intervals")
	}
	background.enqueuedAt = now.Add(-10*time.Minute - time.Nanosecond)
	if !beforeAt(background, normal, now, 5*time.Minute) {
		t.Fatal("custom interval: background request should rise above normal at two intervals")
	}
	background.enqueuedAt = now.Add(-time.Hour)
	if !beforeAt(normal, background, now, 0) {
		t.Fatal("disabled aging should remain disabled regardless of wait")
	}

	a := &job{hints: ScheduleHints{Priority: PriorityBackground}, sequence: 1}
	b := &job{hints: ScheduleHints{Priority: PriorityBackground}, sequence: 2}
	if !beforeAt(a, b, now, 0) {
		t.Fatal("equal priorities, deadlines, and values should retain submission order")
	}
}

func TestAdmissionWaitCostAgreesWithBurstEligibility(t *testing.T) {
	now := time.Unix(100, 0)
	config := TokenBucket{
		Capacity: 1, Refill: 1, Period: time.Hour,
		Burst: &BurstPool{Capacity: 10, Refill: 1, Period: time.Hour, ReserveBelow: PriorityNormal},
	}
	tests := []struct {
		name        string
		burstTokens float64
		priority    Priority
		wantBlocked bool
	}{
		{name: "unreserved priority uses a partly drained pool", burstTokens: 4, priority: PriorityNormal},
		{name: "reserved priority uses a full pool", burstTokens: 10, priority: PriorityLow},
		{name: "reserved priority waits for a partly drained pool", burstTokens: 9, priority: PriorityLow, wantBlocked: true},
		{name: "empty pool blocks every priority", burstTokens: 0, priority: PriorityCritical, wantBlocked: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The steady bucket is empty, so only the burst pool can admit.
			buckets := []bucketState{{config: config, updated: now, burstTokens: tt.burstTokens, burstUpdated: now}}
			if got := !bucketsAllowedCost(buckets, 1, tt.priority, now); got != tt.wantBlocked {
				t.Fatalf("bucketsAllowedCost blocked = %v, want %v", got, tt.wantBlocked)
			}
			wait, blocked := admissionWaitCost(nil, buckets, 1, tt.priority, now)
			if blocked != tt.wantBlocked {
				t.Fatalf("admissionWaitCost blocked = %v, want %v", blocked, tt.wantBlocked)
			}
			if blocked && wait <= 0 {
				t.Fatalf("blocked request has wait %v, want a positive wait", wait)
			}
		})
	}
}

func TestSchedulerIdlesWhileBurstEligibleRequestWaitsForInFlightSlot(t *testing.T) {
	metrics := &schedulerMetrics{}
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	client := newTestClient(t,
		withSchedulerMetrics(metrics),
		WithMaxInFlightRequests(1),
		WithTokenBucket("api", TokenBucket{
			Capacity: 1, Refill: 1, Period: time.Hour,
			Burst: &BurstPool{Capacity: 10, Refill: 1, Period: time.Hour},
		}),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			started <- struct{}{}
			<-release
			return responseFor(req, "ok"), nil
		})}),
	)
	defer client.Close()

	done := make(chan error, 2)
	submit := func() { done <- doAndClose(client) }
	waitFor := func(what string, ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("%s did not start", what)
		}
	}

	// The first request takes the only in-flight slot and the steady token.
	go submit()
	waitFor("first request", started)
	metrics.reset()
	// The second fits the burst pool but has no in-flight slot to run in.
	go submit()
	deadline := time.Now().Add(time.Second)
	for metrics.snapshot().queueHighWater < 1 {
		if time.Now().After(deadline) {
			t.Fatal("second request was not queued")
		}
		time.Sleep(time.Millisecond)
	}
	metrics.reset()
	time.Sleep(100 * time.Millisecond)
	if passes := metrics.snapshot().passes; passes > 10 {
		t.Errorf("scheduler ran %d passes while waiting for an in-flight slot, want it to idle", passes)
	}

	close(release)
	waitFor("second request", started)
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Do error = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("request did not finish")
		}
	}
}

// doAndClose sends one request through client and closes any response body.
func doAndClose(client *Client) error {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(context.Background(), req)
	if resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	return err
}
