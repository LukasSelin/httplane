package httplane

import (
	"context"
	"errors"
	"math"
	"net/http"
	"testing"
	"time"
)

// A bucket a rounding error short of a token still blocks the request, so it must
// not report a wait of zero: the scheduler would run pass after pass at the same
// instant.
func TestBucketAdmissionWaitIsPositiveWhenShortByRoundingError(t *testing.T) {
	now := time.Unix(100, 0)
	almostOne := math.Nextafter(1, 0)
	config := TokenBucket{
		Capacity: 2, Refill: 2, Period: time.Second,
		Burst: &BurstPool{Capacity: 30, Refill: 30, Period: time.Minute},
	}
	tests := []struct {
		name          string
		tokens, burst float64
	}{
		{name: "steady bucket", tokens: almostOne},
		{name: "burst pool", burst: almostOne},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buckets := []bucketState{{config: config, tokens: tt.tokens, updated: now, burstTokens: tt.burst, burstUpdated: now}}
			wait, blocked := admissionWaitCost(nil, buckets, 1, PriorityNormal, now)
			if !blocked || wait <= 0 {
				t.Fatalf("admissionWaitCost = (%v, %v), want a positive wait", wait, blocked)
			}
			if !bucketsAllowedCost(buckets, 1, PriorityNormal, now.Add(wait)) {
				t.Fatalf("request is still blocked after its wait of %v", wait)
			}
		})
	}
}

// windowsFor returns the state the scheduler would start with for limit at now.
func windowsFor(limit RateLimit, now time.Time) []usage {
	u := usage{limit: limit}
	if limit.Overflow != nil {
		u.overflow = newOverflowUsage(*limit.Overflow, now)
	}
	return []usage{u}
}

// admitAt charges one request at the given time, or reports false if it has to wait.
func admitAt(ws []usage, cost int, priority Priority, at time.Time) bool {
	for i := range ws {
		ws[i].expire(at)
	}
	if !windowsAllowedCost(ws, cost, priority, at) {
		return false
	}
	for i := range ws {
		ws[i].charge(at, cost, priority)
	}
	return true
}

func TestGuardExtendsWindow(t *testing.T) {
	now := time.Unix(100, 0)
	ws := windowsFor(RateLimit{Limit: 1, Window: time.Second, Guard: 25 * time.Millisecond}, now)
	if !admitAt(ws, 1, PriorityNormal, now) {
		t.Fatal("first request was not admitted")
	}
	if wait, blocked := admissionWaitCost(ws, nil, 1, PriorityNormal, now); !blocked || wait != 1025*time.Millisecond {
		t.Fatalf("wait = (%v, %v), want 1.025s", wait, blocked)
	}
	if admitAt(ws, 1, PriorityNormal, now.Add(1024*time.Millisecond)) {
		t.Fatal("request was admitted within the guard")
	}
	if !admitAt(ws, 1, PriorityNormal, now.Add(1025*time.Millisecond)) {
		t.Fatal("request was not admitted after the guard")
	}
}

func TestOverflowIsUsedUpAtStart(t *testing.T) {
	now := time.Unix(100, 0)
	ws := windowsFor(RateLimit{
		Limit: 2, Window: time.Second,
		Overflow: &OverflowWindow{Limit: 3, Window: time.Minute, Guard: time.Second},
	}, now)
	count := func(at time.Time) int {
		n := 0
		for admitAt(ws, 1, PriorityCritical, at) {
			n++
		}
		return n
	}
	if got := count(now); got != 2 {
		t.Fatalf("admitted %d at the start, want only the 2 of the first window", got)
	}
	if got := count(now.Add(61*time.Second - 1)); got != 2 {
		t.Fatalf("admitted %d just before the overflow opens, want 2", got)
	}
	// The first window is still full of the previous two.
	if got := count(now.Add(61 * time.Second)); got != 3 {
		t.Fatalf("admitted %d when the overflow opens, want its 3", got)
	}
}

func TestOverflowReservesHalfAndPacesLowPriorities(t *testing.T) {
	start := time.Unix(100, 0)
	// The first window is held full throughout, so only the overflow admits.
	ws := windowsFor(RateLimit{
		Limit: 1, Window: 24 * time.Hour,
		Overflow: &OverflowWindow{Limit: 10, Window: time.Minute, ReserveBelow: PriorityNormal},
	}, start)
	if !admitAt(ws, 1, PriorityCritical, start) {
		t.Fatal("could not fill the first window")
	}

	open := start.Add(time.Minute)
	var admitted []time.Duration
	for at := time.Duration(0); at < time.Minute; at += time.Second {
		for admitAt(ws, 1, PriorityLow, open.Add(at)) {
			admitted = append(admitted, at)
		}
	}
	// One every 6 s, the pace of 10 a minute, until fewer than 5 of the 10 are left.
	if len(admitted) != 6 {
		t.Fatalf("admitted low priority requests at %v, want 6", admitted)
	}
	for i, at := range admitted {
		if want := time.Duration(i) * 6 * time.Second; at != want {
			t.Fatalf("admitted low priority requests at %v, want one every 6s", admitted)
		}
	}
	last, urgent := open.Add(time.Minute-time.Second), 0
	for admitAt(ws, 1, PriorityNormal, last) {
		urgent++
	}
	if urgent != 4 {
		t.Fatalf("admitted %d urgent requests, want the 4 left", urgent)
	}
}

// Only the overflow can hold the cost, and it is over half of it. The reserve
// must delay such a request, not block it forever.
func TestOverflowAdmitsLowPriorityCostAboveHalf(t *testing.T) {
	now := time.Unix(100, 0)
	ws := windowsFor(RateLimit{
		Limit: 1, Window: time.Second,
		Overflow: &OverflowWindow{Limit: 10, Window: time.Minute, ReserveBelow: PriorityNormal},
	}, now)
	wait, blocked := admissionWaitCost(ws, nil, 8, PriorityLow, now)
	if !blocked || wait != time.Minute {
		t.Fatalf("wait = (%v, %v), want 1m", wait, blocked)
	}
	if !admitAt(ws, 8, PriorityLow, now.Add(wait)) {
		t.Fatal("request was not admitted when the overflow opened")
	}
	if total := ws[0].overflow.window.total; total != 8 {
		t.Fatalf("overflow counts %d, want the whole cost of 8", total)
	}
}

func TestQuotaCostMayUseLargerOfWindowAndOverflow(t *testing.T) {
	client := newTestClient(t,
		WithWindowLimit("api", RateLimit{
			Limit: 2, Window: time.Second,
			Overflow: &OverflowWindow{Limit: 5, Window: 20 * time.Millisecond},
		}),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return responseFor(req, "ok"), nil
		})}),
	)
	defer client.Close()
	for _, tt := range []struct {
		cost int
		want error
	}{{cost: 5}, {cost: 6, want: ErrQuotaCostExceedsLimit}} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(ctx, req, WithEstimatedQuotaCost(tt.cost))
		if !errors.Is(err, tt.want) {
			t.Errorf("cost %d: Do error = %v, want %v", tt.cost, err, tt.want)
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
		cancel()
	}
}

func TestWithWindowLimitCopiesOverflow(t *testing.T) {
	overflow := &OverflowWindow{Limit: 5, Window: time.Second}
	option := WithWindowLimit("api", RateLimit{Limit: 1, Window: time.Second, Overflow: overflow})
	overflow.Limit = 0
	client, err := NewClient(option)
	if err != nil {
		t.Fatalf("NewClient error = %v, want the overflow as it was when configured", err)
	}
	client.Close()
}

// FuzzWindowAdmissionWaitMatchesEligibility admits requests as early as the
// reported waits allow. It checks that each wait is exactly when the request
// starts to fit, and that neither window ever admits more than its limit.
func FuzzWindowAdmissionWaitMatchesEligibility(f *testing.F) {
	f.Add([]byte{1, 10, 1, 4, 60, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{1, 10, 1, 7, 60, 2, 2, 0, 5, 2, 9, 0, 40, 3, 7, 1, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 7 || len(data) > 128 {
			return
		}
		ms := func(b byte) time.Duration { return time.Duration(b) * time.Millisecond }
		limit := RateLimit{
			Limit: int(data[0]%8) + 1, Window: ms(data[1]) + 1, Guard: ms(data[2] % 16),
			Overflow: &OverflowWindow{
				Limit: int(data[3]%8) + 1, Window: ms(data[4]) + 1, Guard: ms(data[5] % 16),
				ReserveBelow: Priority(data[6] % 5),
			},
		}
		now := time.Unix(500, 0)
		ws := windowsFor(limit, now)
		for _, b := range data[7:] {
			cost, priority := int(b%8)+1, Priority(b/8%5)
			if cost > max(limit.Limit, limit.Overflow.Limit) {
				continue // Do rejects a cost that neither window can hold.
			}
			ws[0].expire(now)
			allowedNow := windowsAllowedCost(ws, cost, priority, now)
			wait, blocked := admissionWaitCost(ws, nil, cost, priority, now)
			if blocked == allowedNow {
				t.Fatalf("blocked = %v, but eligible now = %v", blocked, allowedNow)
			}
			if blocked {
				if wait <= 0 {
					t.Fatalf("blocked request has wait %v, want a positive wait", wait)
				}
				if admitAt(ws, cost, priority, now.Add(wait-1)) {
					t.Fatalf("request was eligible before its wait of %v ended", wait)
				}
				now = now.Add(wait)
			}
			if !admitAt(ws, cost, priority, now) {
				t.Fatalf("request is still not eligible after its wait of %v", wait)
			}
			if got := ws[0].total; got > limit.Limit {
				t.Fatalf("window counts %d, over its limit of %d", got, limit.Limit)
			}
			if got := ws[0].overflow.window.total; got > limit.Overflow.Limit {
				t.Fatalf("overflow counts %d, over its limit of %d", got, limit.Overflow.Limit)
			}
		}
	})
}
