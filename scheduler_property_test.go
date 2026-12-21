package httplane

import (
	"math"
	"sort"
	"testing"
	"time"
)

func fuzzJob(data []byte, offset int) *job {
	byteAt := func(i int) byte {
		if len(data) == 0 {
			return 0
		}
		return data[(offset+i)%len(data)]
	}
	deadline := time.Time{}
	if byteAt(0)&1 == 1 {
		deadline = time.Unix(int64(int8(byteAt(1))), int64(byteAt(2))*int64(time.Millisecond))
	}
	value := float64(int8(byteAt(3)))
	if byteAt(3) == 255 {
		value = math.NaN()
	}
	return &job{
		hints: ScheduleHints{
			Value:            value,
			ExpectedDuration: time.Duration(int8(byteAt(4))) * time.Millisecond,
			Deadline:         deadline,
		},
		sequence: uint64(byteAt(5)),
	}
}

func FuzzBeforeIsStrictOrder(f *testing.F) {
	f.Add([]byte{1, 10, 0, 3, 2, 1, 1, 9, 0, 3, 2, 2, 0, 0, 0, 7, 0, 3})
	f.Add([]byte{0, 0, 0, 1, 0, 1, 0, 0, 0, 255, 0, 2, 0, 0, 0, 2, 0, 3})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		a, b, c := fuzzJob(data, 0), fuzzJob(data, 6), fuzzJob(data, 12)
		jobs := []*job{a, b, c}
		for i := range jobs {
			if before(jobs[i], jobs[i]) {
				t.Fatalf("before is reflexive for job %d", i)
			}
			for j := range jobs {
				if before(jobs[i], jobs[j]) && before(jobs[j], jobs[i]) {
					t.Fatalf("before orders jobs %d and %d in both directions", i, j)
				}
			}
		}
		for i := range jobs {
			for j := range jobs {
				for k := range jobs {
					if before(jobs[i], jobs[j]) && before(jobs[j], jobs[k]) && !before(jobs[i], jobs[k]) {
						t.Fatalf("before is not transitive for jobs %d, %d, %d", i, j, k)
					}
					ijEquivalent := !before(jobs[i], jobs[j]) && !before(jobs[j], jobs[i])
					jkEquivalent := !before(jobs[j], jobs[k]) && !before(jobs[k], jobs[j])
					ikEquivalent := !before(jobs[i], jobs[k]) && !before(jobs[k], jobs[i])
					if ijEquivalent && jkEquivalent && !ikEquivalent {
						t.Fatalf("before equivalence is not transitive for jobs %d, %d, %d", i, j, k)
					}
				}
			}
		}
	})
}

func FuzzExpireMatchesReferenceFilter(f *testing.F) {
	f.Add([]byte{1, 20, 70, 130, 255}, uint8(80))
	f.Add([]byte{}, uint8(1))
	f.Fuzz(func(t *testing.T, data []byte, windowByte uint8) {
		if len(data) > 256 {
			data = data[:256]
		}
		ages := make([]int, len(data))
		for i, b := range data {
			ages[i] = int(b)
		}
		sort.Ints(ages)

		now := time.Unix(100, 0)
		window := (time.Duration(windowByte) + 1) * time.Millisecond
		u := usage{limit: RateLimit{Limit: 1000, Window: window}}
		for i := len(ages) - 1; i >= 0; i-- {
			u.starts = append(u.starts, now.Add(-time.Duration(ages[i])*time.Millisecond))
		}

		want := make([]time.Time, 0, len(u.starts))
		cutoff := now.Add(-window)
		for _, start := range u.starts {
			if start.After(cutoff) {
				want = append(want, start)
			}
		}
		u.expire(now)

		if len(u.starts) != len(want) {
			t.Fatalf("expire kept %d starts, want %d", len(u.starts), len(want))
		}
		for i := range want {
			if !u.starts[i].Equal(want[i]) {
				t.Fatalf("expire start[%d] = %v, want %v", i, u.starts[i], want[i])
			}
		}
	})
}

func FuzzAllowedMatchesEveryWindow(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64 {
			data = data[:64]
		}
		windows := make([]usage, 0, len(data))
		want := true
		for _, b := range data {
			limit := int(b%8) + 1
			count := int((b / 8) % 10)
			windows = append(windows, usage{
				limit:  RateLimit{Limit: limit, Window: time.Second},
				starts: make([]time.Time, count),
			})
			if count >= limit {
				want = false
			}
		}
		if got := allowed(windows); got != want {
			t.Fatalf("allowed = %v, want %v", got, want)
		}
	})
}

func FuzzWaitDurationMatchesReleaseTimes(f *testing.F) {
	f.Add([]byte{1, 25, 2, 80, 3, 10})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64 {
			data = data[:64]
		}
		now := time.Unix(500, 0)
		windows := make([]usage, 0, len(data)/2)
		var want time.Duration
		wantBlocked := false
		for i := 0; i+1 < len(data); i += 2 {
			limit := int(data[i]%5) + 1
			window := (time.Duration(data[i+1]) + 1) * time.Millisecond
			count := int(data[i] % 7)
			u := usage{limit: RateLimit{Limit: limit, Window: window}}
			for j := count; j > 0; j-- {
				// Increasing start times preserve the scheduler's queue invariant.
				u.starts = append(u.starts, now.Add(-time.Duration(j)*time.Millisecond))
			}
			if count >= limit {
				release := u.starts[0].Add(window).Sub(now)
				if !wantBlocked || release > want {
					want = release
				}
				wantBlocked = true
			}
			windows = append(windows, u)
		}
		if want < 0 {
			want = 0
		}

		got, blocked := waitDuration(windows, now)
		if blocked != wantBlocked || got != want {
			t.Fatalf("waitDuration = (%v, %v), want (%v, %v)", got, blocked, want, wantBlocked)
		}
	})
}

func TestBeforeUsesFinitePriorityValues(t *testing.T) {
	values := []float64{-math.MaxFloat64, -1, 0, 1, math.MaxFloat64}
	for i, aValue := range values {
		for j, bValue := range values {
			a := &job{hints: ScheduleHints{Value: aValue}, sequence: uint64(i)}
			b := &job{hints: ScheduleHints{Value: bValue}, sequence: uint64(j)}
			if aValue > bValue && !before(a, b) {
				t.Errorf("priority %v should precede %v", aValue, bValue)
			}
			if aValue < bValue && before(a, b) {
				t.Errorf("priority %v should not precede %v", aValue, bValue)
			}
		}
	}
}
