package httplane

import (
	"math"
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
