package httplane

import (
	"context"
	"math"
	"net/http"
	"sync/atomic"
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

func TestBucketAdmissionWaitUsesSoonestSource(t *testing.T) {
	now := time.Unix(100, 0)
	// An empty steady bucket gains a token every 10s, an empty pool every 1s.
	slowSteady := TokenBucket{
		Capacity: 2, Refill: 1, Period: 10 * time.Second,
		Burst: &BurstPool{Capacity: 5, Refill: 1, Period: time.Second, ReserveBelow: PriorityNormal},
	}
	slowPool := TokenBucket{
		Capacity: 2, Refill: 1, Period: time.Second,
		Burst: &BurstPool{Capacity: 1, Refill: 1, Period: 10 * time.Second, ReserveBelow: PriorityNormal},
	}
	tests := []struct {
		name     string
		config   TokenBucket
		cost     int
		priority Priority
		want     time.Duration
	}{
		{name: "pool refills first", config: slowSteady, cost: 1, priority: PriorityNormal, want: time.Second},
		{name: "steady bucket refills first", config: slowPool, cost: 1, priority: PriorityNormal, want: time.Second},
		{name: "reserved priority waits for a full pool", config: slowSteady, cost: 1, priority: PriorityLow, want: 5 * time.Second},
		{name: "cost only the pool can hold", config: slowSteady, cost: 3, priority: PriorityNormal, want: 3 * time.Second},
		{name: "cost only the steady bucket can hold", config: slowPool, cost: 2, priority: PriorityNormal, want: 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := bucketState{config: tt.config, updated: now, burstUpdated: now}
			wait, blocked := b.admissionWait(tt.cost, tt.priority, now)
			if !blocked || wait != tt.want {
				t.Fatalf("admissionWait = (%v, %v), want (%v, true)", wait, blocked, tt.want)
			}
		})
	}
}

func TestBurstPoolRefillAdmitsWaitingRequest(t *testing.T) {
	client := newTestClient(t,
		WithTokenBucket("api", TokenBucket{
			Capacity: 1, Refill: 1, Period: time.Hour,
			Burst: &BurstPool{Capacity: 1, Refill: 10, Period: time.Second},
		}),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return responseFor(req, "ok"), nil
		})}),
	)
	defer client.Close()

	// The first two requests take the steady token and the pool's only token.
	// Nothing but the pool's refill can wake the scheduler for the third.
	done := make(chan error, 1)
	go func() {
		for range 3 {
			if err := doAndClose(client); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Do error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("third request was not admitted when the burst pool refilled")
	}
}

func TestArmTimerCoversRequestThatBecomesEligibleDuringPass(t *testing.T) {
	tests := []struct {
		name     string
		limits   []RateLimit
		buckets  []TokenBucket
		cooldown time.Duration
	}{
		{name: "rate limit", limits: []RateLimit{{Limit: 1, Window: time.Millisecond}}},
		{name: "token bucket", buckets: []TokenBucket{{Capacity: 1, Refill: 1, Period: time.Millisecond}}},
		{name: "cooldown", cooldown: time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			c := &Client{maxInFlight: 1, cooldown: now.Add(tt.cooldown)}
			s := newScheduler(c, tt.limits, tt.buckets)
			for i := range s.windows {
				s.windows[i] = usage{limit: tt.limits[i], starts: []time.Time{now}, costs: []int{1}, total: 1}
			}
			for i := range s.buckets {
				s.buckets[i].tokens, s.buckets[i].updated = 0, now
			}
			s.queue = []*job{{ctx: context.Background(), hints: ScheduleHints{EstimatedCost: 1}}}

			var pass passStats
			s.admit(now, &pass)
			if len(s.queue) != 1 {
				t.Fatal("request was admitted before it was eligible")
			}
			// A slow pass: the request becomes eligible before the timer is set.
			time.Sleep(5 * time.Millisecond)
			s.armTimer(now)
			if s.tick == nil {
				t.Fatal("no timer is set, so the waiting request would stall")
			}
			select {
			case <-s.tick:
			case <-time.After(time.Second):
				t.Fatal("timer did not fire for a request that is already eligible")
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

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, time.January, 2, 15, 4, 5, 0, time.UTC)
	const limit = 10 * time.Minute
	tests := []struct {
		name  string
		value string
		want  time.Duration // delay from now, when ok
		ok    bool
	}{
		{name: "zero seconds", value: "0", ok: true},
		{name: "integer seconds", value: "120", want: 2 * time.Minute, ok: true},
		{name: "leading zeros", value: "007", want: 7 * time.Second, ok: true},
		{name: "surrounding whitespace", value: " 30\t", want: 30 * time.Second, ok: true},
		{name: "seconds at the cap", value: "600", want: limit, ok: true},
		{name: "seconds over the cap are clamped", value: "601", want: limit, ok: true},
		{name: "31 years of seconds are clamped", value: "999999999", want: limit, ok: true},
		{name: "seconds overflowing a duration are clamped", value: "9223372037", want: limit, ok: true},
		{name: "seconds overflowing int64 are clamped", value: "99999999999999999999999999", want: limit, ok: true},
		{name: "future HTTP-date", value: now.Add(90 * time.Second).Format(http.TimeFormat), want: 90 * time.Second, ok: true},
		{name: "future asctime date", value: now.Add(90 * time.Second).Format(time.ANSIC), want: 90 * time.Second, ok: true},
		{name: "HTTP-date over the cap is clamped", value: now.Add(48 * time.Hour).Format(http.TimeFormat), want: limit, ok: true},
		{name: "past HTTP-date", value: now.Add(-time.Minute).Format(http.TimeFormat)},
		{name: "HTTP-date equal to now", value: now.Format(http.TimeFormat)},
		{name: "empty", value: ""},
		{name: "whitespace only", value: " \t"},
		{name: "negative", value: "-5"},
		{name: "explicit plus sign", value: "+5"},
		{name: "Go duration unit", value: "5m"},
		{name: "compound Go duration", value: "1h30m"},
		{name: "fraction", value: "1.5"},
		{name: "exponent", value: "1e3"},
		{name: "hexadecimal", value: "0x10"},
		{name: "non-ASCII digit", value: "\u0665"},
		{name: "digits with inner space", value: "1 0"},
		{name: "garbage", value: "soon"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := retryAfter(tt.value, now, limit)
			if ok != tt.ok {
				t.Fatalf("retryAfter(%q) ok = %v (until %v), want %v", tt.value, ok, got, tt.ok)
			}
			if want := now.Add(tt.want); ok && !got.Equal(want) {
				t.Fatalf("retryAfter(%q) = now+%v, want now+%v", tt.value, got.Sub(now), tt.want)
			}
		})
	}
}

func TestOverCapRetryAfterStallsNoLongerThanMaxRetryAfter(t *testing.T) {
	const limit = 100 * time.Millisecond
	var calls atomic.Int32
	starts := make(chan time.Time, 2)
	client := newTestClient(t,
		WithMaxRetryAfter(limit),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			starts <- time.Now()
			resp := responseFor(req, "")
			if calls.Add(1) == 1 {
				resp.StatusCode = http.StatusTooManyRequests
				resp.Header.Set("Retry-After", "999999999")
			}
			return resp, nil
		})}),
	)
	defer client.Close()

	begin := time.Now()
	if err := doAndClose(client); err != nil {
		t.Fatalf("first Do error = %v", err)
	}
	<-starts

	// The timeout only bounds the test when the cooldown is not clamped.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		t.Fatalf("second Do error = %v, want it admitted once the %v cap has passed", err, limit)
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close response body: %v", err)
	}
	elapsed := (<-starts).Sub(begin)
	if elapsed < limit {
		t.Errorf("second request started after %v, want the cooldown clamped to %v, not ignored", elapsed, limit)
	}
	if elapsed > time.Second {
		t.Errorf("second request started after %v, want it soon after the %v cap", elapsed, limit)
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
