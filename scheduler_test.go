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
