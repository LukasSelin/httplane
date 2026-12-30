//go:build go1.25

package httplane

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// bubbleClient returns a client with an instant server for use in a synctest
// bubble. Its wall clock is off by step.
func bubbleClient(t *testing.T, path string, step *atomic.Int64, options ...Option) *Client {
	t.Helper()
	return newTestClient(t, append([]Option{
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return responseFor(req, "ok"), nil
		})}),
		WithSharedQuota(path, func(err error) { t.Errorf("sharing: %v", err) }),
		withSharedHook(func(q *sharedQuota) {
			q.wall = func(now time.Time) int64 { return now.UnixNano() + step.Load() }
		}),
	}, options...)...)
}

// send sends n requests one after the other and returns how long that took.
func send(t *testing.T, client *Client, n int, options ...RequestOption) time.Duration {
	t.Helper()
	start := time.Now()
	for range n {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(context.Background(), req, options...)
		if err != nil {
			t.Fatalf("Do error = %v", err)
		}
		_ = resp.Body.Close()
	}
	return time.Since(start)
}

func TestSharedQuotaClockSetBack(t *testing.T) {
	limit := WithRateLimit("minute", 4, time.Minute)
	tests := []struct {
		name       string
		newClient  bool // Whether the request after the step is from a client that is new.
		pause      time.Duration
		least, max time.Duration // How long it may take after the step.
	}{
		// Sent 10 s before the step, so 50 s are left. The client can tell from its
		// monotonic clock.
		{name: "client that ran before", least: 50 * time.Second, max: 50 * time.Second},
		// A new one cannot, and counts them as sent just now.
		{name: "new client", newClient: true, least: 50 * time.Second, max: time.Minute},
		{name: "cooldown", pause: 5 * time.Minute, least: 290 * time.Second, max: 290 * time.Second},
		{name: "cooldown, new client", newClient: true, pause: 5 * time.Minute, least: 290 * time.Second, max: 300 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "quota")
			synctest.Test(t, func(t *testing.T) {
				var step atomic.Int64
				client := bubbleClient(t, path, &step, limit)
				send(t, client, 4)
				if tt.pause > 0 {
					client.Pause(tt.pause)
				}
				time.Sleep(10 * time.Second)
				step.Store(-int64(6 * time.Hour))
				if tt.newClient {
					client.Close()
					client = bubbleClient(t, path, &step, limit)
				}
				if took := send(t, client, 1); took < tt.least || took > tt.max {
					t.Errorf("a request after the clock was set back took %v, want %v to %v", took, tt.least, tt.max)
				}
				if took := send(t, client, 3); took != 0 {
					t.Errorf("the rest of the limit took %v, want none", took)
				}
				client.Close()
			})
		})
	}
}

// An overflow window counts as used up only for as long as nobody can know.
func TestSharedQuotaOverflowAfterRestart(t *testing.T) {
	limit := WithWindowLimit("api", RateLimit{
		Limit: 1, Window: time.Second,
		Overflow: &OverflowWindow{Limit: 10, Window: time.Minute},
	})
	path := filepath.Join(t.TempDir(), "quota")
	synctest.Test(t, func(t *testing.T) {
		var step atomic.Int64
		client := bubbleClient(t, path, &step, limit)
		if took := send(t, client, 11); took != 10*time.Second {
			t.Errorf("11 requests from the start took %v, want one a second", took)
		}
		client.Close()

		time.Sleep(70 * time.Second)
		client = bubbleClient(t, path, &step, limit)
		if took := send(t, client, 8); took != 0 {
			t.Errorf("8 requests after a restart took %v, want 7 from the overflow at once", took)
		}
		client.Close()

		// The next one knows that 7 of the 10 are used.
		client = bubbleClient(t, path, &step, limit)
		if took := send(t, client, 3); took != 0 {
			t.Errorf("the 3 left of the overflow took %v, want none", took)
		}
		if took := send(t, client, 1); took != time.Second {
			t.Errorf("a request after the overflow took %v, want 1s", took)
		}
		client.Close()
	})
}

// The part of an overflow that is kept for urgent requests is one for all clients.
func TestSharedQuotaOverflowPacesAcrossClients(t *testing.T) {
	limit := WithWindowLimit("api", RateLimit{
		Limit: 1, Window: time.Hour,
		Overflow: &OverflowWindow{Limit: 10, Window: time.Minute, ReserveBelow: PriorityNormal},
	})
	path := filepath.Join(t.TempDir(), "quota")
	synctest.Test(t, func(t *testing.T) {
		var step atomic.Int64
		a, b := bubbleClient(t, path, &step, limit), bubbleClient(t, path, &step, limit)
		send(t, a, 1)
		time.Sleep(2 * time.Minute)
		send(t, a, 1, WithPriority(PriorityLow))
		if took := send(t, b, 1, WithPriority(PriorityLow)); took != 6*time.Second {
			t.Errorf("low priority request took %v, want the pace of one in 6s", took)
		}
		if took := send(t, b, 1, WithPriority(PriorityNormal)); took != 0 {
			t.Errorf("urgent request took %v, want none", took)
		}
		a.Close()
		b.Close()
	})
}

// Ten requests a second, 5000 an hour for 6 hours, and a day's limit that looks
// back over all of them. Neither the file nor what is written for each request may
// grow with that, and coarser counting may cost only a little of the limit.
func TestSharedQuotaIsBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	const requests = 30_000
	var written, largest int64
	synctest.Test(t, func(t *testing.T) {
		var step atomic.Int64
		client := bubbleClient(t, path, &step,
			WithRateLimit("second", 10, time.Second),
			WithRateLimit("hour", 5000, time.Hour),
			WithRateLimit("day", requests, 24*time.Hour),
			withSharedHook(func(q *sharedQuota) {
				q.writeAt = func(f *os.File, b []byte, offset int64) error {
					written += int64(len(b))
					largest = max(largest, offset+int64(len(b)))
					return writeSharedAt(f, b, offset)
				}
			}),
		)
		took := send(t, client, requests)
		if least := 5*time.Hour + 499*time.Second; took < least || took > least+time.Minute {
			t.Errorf("%d requests took %v, want %v or a little more", requests, took, least)
		}
		// And the count that is left is right: the day is used up.
		client.Close()
		client = bubbleClient(t, path, &step, WithRateLimit("day", requests+1, 24*time.Hour))
		if took := send(t, client, 1); took != 0 {
			t.Errorf("the last request of the day took %v", took)
		}
		if took, most := send(t, client, 1), 24*time.Hour; took < 18*time.Hour || took > most {
			t.Errorf("a request over the day's limit took %v, want until the first ones expire", took)
		}
		client.Close()
	})
	if limit := int64(sharedHeaderSize + maxSharedRecords*sharedRecordSize); largest > limit {
		t.Errorf("file grew to %d bytes, want at most %d", largest, limit)
	}
	t.Logf("wrote %d bytes for each request, and the file had at most %d", written/requests, largest)
	if written/requests > 3*sharedRecordSize {
		t.Errorf("wrote %d bytes for each request, want at most %d", written/requests, 3*sharedRecordSize)
	}
}
