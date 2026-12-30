//go:build go1.25

// Go 1.25 and 1.26 run synctest only with the timer channels of Go 1.23, which
// the Go version in go.mod does not select.
//go:debug asynctimerchan=0

package httplane

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// windowServer takes 2 requests in a window of a second that opens with the first
// in it, and 30 more in one of a minute, all back at once.
type windowServer struct {
	mu                 sync.Mutex
	second, minute     time.Time // When each is over.
	inSecond, inMinute int
	accepted, refused  int
	rng                *rand.Rand
}

func (s *windowServer) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	out, back := s.trip(), s.trip()
	s.mu.Unlock()
	time.Sleep(out)
	s.mu.Lock()
	now := time.Now()
	if !now.Before(s.second) {
		s.second, s.inSecond = now.Add(time.Second), 0
	}
	if !now.Before(s.minute) {
		s.minute, s.inMinute = now.Add(time.Minute), 0
	}
	status := http.StatusOK
	switch {
	case s.inSecond < 2:
		s.inSecond++
	case s.inMinute < 30:
		s.inMinute++
	default:
		status = http.StatusTooManyRequests
	}
	h := http.Header{}
	h.Set("Retry-After", "1")
	h.Set("X-RateLimit-Reset", s.second.UTC().Format("2006-01-02T15:04:05.000Z"))
	if status == http.StatusOK {
		s.accepted++
	} else {
		s.refused++
	}
	s.mu.Unlock()
	time.Sleep(back)
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
}

// trip is how long a request takes one way: half take 16 ms or less, one in twenty
// 31 or more and one in a hundred 104.
func (s *windowServer) trip() time.Duration {
	at := []struct{ share, ms float64 }{{0, 8}, {0.25, 11}, {0.5, 16}, {0.9, 20}, {0.95, 31}, {0.99, 104}, {1, 113}}
	x := s.rng.Float64()
	for i := 1; ; i++ {
		if a, b := at[i-1], at[i]; x <= b.share {
			return time.Duration((a.ms + (b.ms-a.ms)*(x-a.share)/(b.share-a.share)) * float64(time.Millisecond))
		}
	}
}

// simulate runs 100 callers that always want another request against a
// windowServer for 15 virtual minutes, in which it takes at most 2250. A 429 is
// not retried; the caller just asks again.
func simulate(t *testing.T, seed uint64, limit Option) (accepted, refused int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		server := &windowServer{rng: rand.New(rand.NewPCG(seed, 2))}
		client := newTestClient(t, limit, WithHTTPClient(&http.Client{Transport: server}))
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
		defer cancel()
		var callers sync.WaitGroup
		for range 100 {
			callers.Go(func() {
				for ctx.Err() == nil {
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test", nil)
					if err != nil {
						t.Error(err)
						return
					}
					resp, err := client.Do(ctx, req)
					if err != nil {
						if ctx.Err() == nil {
							t.Errorf("Do error = %v", err)
							return
						}
						continue
					}
					if err := resp.Body.Close(); err != nil {
						t.Errorf("close response body: %v", err)
					}
				}
			})
		}
		callers.Wait()
		client.Close()
		server.mu.Lock()
		accepted, refused = server.accepted, server.refused
		server.mu.Unlock()
		// Close does not wait for requests in flight, and the bubble may not end
		// before they have. The slowest takes 226 ms both ways.
		time.Sleep(time.Second)
	})
	return accepted, refused
}

// TestSimulatedWindowServer holds a window limit with an overflow to most of what
// the server can take. The other limits are there to compare with, and the token
// bucket with a burst pool also hangs here if a wait is rounded down to zero.
func TestSimulatedWindowServer(t *testing.T) {
	limits := []struct {
		name        string
		limit       Option
		minAccepted int
		maxRefused  float64 // Share of all requests.
	}{
		{name: "token bucket with burst", limit: WithTokenBucket("api", TokenBucket{
			Capacity: 2, Refill: 2, Period: time.Second,
			Burst: &BurstPool{Capacity: 30, Refill: 30, Period: time.Minute},
		}), maxRefused: 1},
		{name: "rate limit alone", limit: WithRateLimit("second", 2, time.Second), maxRefused: 1},
		{name: "window limit with overflow", limit: WithWindowLimit("api", RateLimit{
			Limit: 2, Window: time.Second, Guard: 25 * time.Millisecond,
			Overflow: &OverflowWindow{Limit: 30, Window: time.Minute, Guard: 250 * time.Millisecond},
		}), minAccepted: 2150, maxRefused: 0.005},
	}
	for _, tt := range limits {
		for seed := range uint64(3) {
			t.Run(fmt.Sprintf("%s/seed %d", tt.name, seed), func(t *testing.T) {
				t.Parallel()
				accepted, refused := simulate(t, seed, tt.limit)
				t.Logf("accepted %d, refused %d", accepted, refused)
				if accepted < tt.minAccepted {
					t.Errorf("accepted %d requests, want at least %d", accepted, tt.minAccepted)
				}
				if share := float64(refused) / float64(accepted+refused); share > tt.maxRefused {
					t.Errorf("refused %.2f%% of requests, want at most %.2f%%", 100*share, 100*tt.maxRefused)
				}
			})
		}
	}
}
