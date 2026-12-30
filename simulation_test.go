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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

type quotaWindow struct {
	limit  int
	length time.Duration
	ends   time.Time
	taken  int
}

// quotaServer counts every request it takes in all of its windows, each of which
// opens with the first request in it. One it refuses counts in none.
type quotaServer struct {
	mu                sync.Mutex
	windows           []quotaWindow
	accepted, refused int
	rng               *rand.Rand // rand.New(rand.NewPCG(seed, 2))
}

func (s *quotaServer) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	out, back := (&windowServer{rng: s.rng}).trip(), (&windowServer{rng: s.rng}).trip()
	s.mu.Unlock()
	time.Sleep(out)
	s.mu.Lock()
	now := time.Now()
	status, reset := http.StatusOK, time.Duration(0)
	for i := range s.windows {
		w := &s.windows[i]
		if !now.Before(w.ends) {
			w.ends, w.taken = now.Add(w.length), 0
		}
		if w.taken >= w.limit {
			status, reset = http.StatusTooManyRequests, max(reset, w.ends.Sub(now))
		}
	}
	h := http.Header{}
	if status == http.StatusOK {
		s.accepted++
		for i := range s.windows {
			s.windows[i].taken++
		}
	} else {
		s.refused++
		h.Set("Retry-After", strconv.Itoa(int((reset+time.Second-1)/time.Second)))
	}
	s.mu.Unlock()
	time.Sleep(back)
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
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

// quotaRun is one run against a quotaServer that takes 10 requests a second, 200
// a minute and 2000 an hour: at most 4000 in the 90 virtual minutes of a run.
type quotaRun struct {
	name    string
	clients int
	guards  bool // 25 ms on the second and 250 ms on the others.
	share   bool
	replace time.Duration // When each client is closed and replaced by a new one. Zero for never.
	// adjust changes the callers and the limits (second, minute, hour) of a client.
	adjust func(client int, callers *int, limits []RateLimit)

	minAccepted, maxAccepted int
	minRefused, maxRefused   int
}

type quotaResult struct {
	accepted, refused int
	byClient          []int           // Accepted.
	longest           []time.Duration // The longest any request waited to be admitted, by client.
}

func (r quotaRun) client(t *testing.T, i int, server http.RoundTripper, path string, longest *time.Duration) (client *Client, callers int) {
	limits := []RateLimit{
		{Limit: 10, Window: time.Second}, {Limit: 200, Window: time.Minute}, {Limit: 2000, Window: time.Hour},
	}
	if r.guards {
		limits[0].Guard, limits[1].Guard, limits[2].Guard = 25*time.Millisecond, 250*time.Millisecond, 250*time.Millisecond
	}
	callers = 20
	if r.adjust != nil {
		r.adjust(i, &callers, limits)
	}
	var mu sync.Mutex
	options := []Option{
		WithHTTPClient(&http.Client{Transport: server}),
		WithOnAdmit(func(a Admission) {
			mu.Lock()
			*longest = max(*longest, a.Waited)
			mu.Unlock()
		}),
	}
	for i, l := range limits {
		options = append(options, WithWindowLimit([]string{"second", "minute", "hour"}[i], l))
	}
	if r.share {
		options = append(options, WithSharedQuota(path, func(err error) { t.Errorf("sharing: %v", err) }))
	}
	return newTestClient(t, options...), callers
}

// callUntil runs callers that want another request all the time until ctx ends,
// and returns how many the server accepted.
func callUntil(ctx context.Context, t *testing.T, client *Client, n int) int {
	var accepted atomic.Int64
	var callers sync.WaitGroup
	for range n {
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
				if resp.StatusCode == http.StatusOK {
					accepted.Add(1)
				}
				if err := resp.Body.Close(); err != nil {
					t.Errorf("close response body: %v", err)
				}
			}
		})
	}
	callers.Wait()
	return int(accepted.Load())
}

func (r quotaRun) run(t *testing.T, seed uint64) (result quotaResult) {
	t.Helper()
	const length = 90 * time.Minute
	path := filepath.Join(t.TempDir(), "quota")
	synctest.Test(t, func(t *testing.T) {
		server := &quotaServer{rng: rand.New(rand.NewPCG(seed, 2)), windows: []quotaWindow{
			{limit: 10, length: time.Second}, {limit: 200, length: time.Minute}, {limit: 2000, length: time.Hour},
		}}
		lives := []time.Duration{length}
		if r.replace > 0 {
			lives = []time.Duration{r.replace, length - r.replace}
		}
		result.byClient, result.longest = make([]int, r.clients), make([]time.Duration, r.clients)
		var clients sync.WaitGroup
		for i := range r.clients {
			clients.Go(func() {
				for _, life := range lives {
					client, callers := r.client(t, i, server, path, &result.longest[i])
					ctx, cancel := context.WithTimeout(t.Context(), life)
					result.byClient[i] += callUntil(ctx, t, client, callers)
					cancel()
					client.Close()
				}
			})
		}
		clients.Wait()
		time.Sleep(time.Second) // For the requests in flight, as in simulate.
		result.accepted, result.refused = server.accepted, server.refused
	})
	return result
}

// TestSimulatedQuotaServer holds clients that share a quota to what the server can
// take, together. Those that do not share are there to compare with.
func TestSimulatedQuotaServer(t *testing.T) {
	const most = 4000
	// The goal for clients that share: 99% of what the server can take, and at most
	// 0.5% refused, which is 20 of the 3960 or more.
	const goal, refusals = 3960, 19
	runs := []quotaRun{
		{name: "one, no guards", clients: 1, minAccepted: 3700, maxAccepted: 3900, minRefused: 100, maxRefused: 300},
		{name: "one, guards", clients: 1, guards: true, minAccepted: goal, maxAccepted: most, maxRefused: refusals},
		{name: "two apart, no guards", clients: 2, minAccepted: goal, maxAccepted: most, minRefused: 3900, maxRefused: 4100},
		{name: "two apart, guards", clients: 2, guards: true, minAccepted: goal, maxAccepted: most, minRefused: 3900, maxRefused: 4100},
		{name: "three apart, no guards", clients: 3, minAccepted: goal, maxAccepted: most, minRefused: 7900, maxRefused: 8100},
		{name: "three apart, guards", clients: 3, guards: true, minAccepted: goal, maxAccepted: most, minRefused: 7900, maxRefused: 8100},
		{name: "one replaced, guards", clients: 1, guards: true, replace: 45 * time.Minute, minAccepted: goal, maxAccepted: most, minRefused: 20, maxRefused: 100},
		{name: "two sharing, no guards", clients: 2, share: true, minAccepted: 3700, maxAccepted: 3900, minRefused: 100, maxRefused: 300},
		{name: "two sharing, guards", clients: 2, guards: true, share: true, minAccepted: goal, maxAccepted: most, maxRefused: refusals},
		{name: "three sharing, guards", clients: 3, guards: true, share: true, minAccepted: goal, maxAccepted: most, maxRefused: refusals},
		{name: "one replaced, guards, file", clients: 1, guards: true, share: true, replace: 45 * time.Minute, minAccepted: goal, maxAccepted: most, maxRefused: refusals},
	}
	for _, r := range runs {
		for seed := range uint64(3) {
			t.Run(fmt.Sprintf("%s/seed %d", r.name, seed), func(t *testing.T) {
				t.Parallel()
				got := r.run(t, seed)
				t.Logf("accepted %d, refused %d, by client %v", got.accepted, got.refused, got.byClient)
				if got.accepted < r.minAccepted || got.accepted > r.maxAccepted {
					t.Errorf("accepted %d requests, want %d to %d", got.accepted, r.minAccepted, r.maxAccepted)
				}
				if got.refused < r.minRefused || got.refused > r.maxRefused {
					t.Errorf("refused %d requests, want %d to %d", got.refused, r.minRefused, r.maxRefused)
				}
			})
		}
	}
}

// TestSharedQuotaDivision shows how clients that differ divide a quota. Nothing
// promises them a share, so it checks only that together they keep to it.
func TestSharedQuotaDivision(t *testing.T) {
	second := func(change func(int, *RateLimit)) func(int, *int, []RateLimit) {
		return func(i int, _ *int, limits []RateLimit) { change(i, &limits[0]) }
	}
	runs := []quotaRun{
		{name: "the same"},
		{name: "second has 1 caller", adjust: func(i int, callers *int, _ []RateLimit) {
			if i == 1 {
				*callers = 1
			}
		}},
		{name: "second guards 5 ms more", adjust: second(func(i int, l *RateLimit) { l.Guard += time.Duration(i) * 5 * time.Millisecond })},
		{name: "second takes 9 a second", adjust: second(func(i int, l *RateLimit) { l.Limit -= i })},
		{name: "second takes 5 a second", adjust: second(func(i int, l *RateLimit) { l.Limit -= 5 * i })},
		{name: "second takes 1000 an hour", adjust: func(i int, _ *int, limits []RateLimit) { limits[2].Limit -= 1000 * i }},
		{name: "first takes 5 a second and 1000 an hour", adjust: func(i int, _ *int, limits []RateLimit) {
			if i == 0 {
				limits[0].Limit, limits[2].Limit = 5, 1000
			}
		}},
	}
	for _, r := range runs {
		r.clients, r.guards, r.share = 2, true, true
		for seed := range uint64(3) {
			t.Run(fmt.Sprintf("%s/seed %d", r.name, seed), func(t *testing.T) {
				t.Parallel()
				got := r.run(t, seed)
				t.Logf("accepted %v, refused %d, longest wait %v", got.byClient, got.refused, got.longest)
				if got.accepted > 4000 || got.refused > 20 {
					t.Errorf("accepted %d and refused %d, want at most 4000 and 20", got.accepted, got.refused)
				}
			})
		}
	}
}
