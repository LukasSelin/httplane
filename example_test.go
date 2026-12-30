package httplane_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/LukasSelin/httplane"
)

func Example() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// Share one client between every worker that calls the same API.
	client, err := httplane.NewClient(
		httplane.WithRateLimit("second", 10, time.Second),
		httplane.WithRateLimit("minute", 100, time.Minute),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()

	ctx := context.Background()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	resp, err := client.Do(ctx, req, httplane.WithPriority(httplane.PriorityHigh))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	fmt.Println(resp.Status)
	// Output: 204 No Content
}

// A burst pool adds spare capacity to a bucket. ReserveBelow keeps that spare
// capacity for requests at PriorityNormal or above until the pool is full.
func ExampleWithTokenBucket() {
	client, err := httplane.NewClient(
		httplane.WithTokenBucket("api", httplane.TokenBucket{
			Capacity: 2, Refill: 2, Period: time.Second,
			Burst: &httplane.BurstPool{
				Capacity: 30, Refill: 30, Period: time.Minute,
				ReserveBelow: httplane.PriorityNormal,
			},
		}),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
	fmt.Println("waiting requests:", client.QueueLen())
	// Output: waiting requests: 0
}

// This server takes 2 requests a second, and counts up to 30 a minute more
// against a second window. ReserveBelow keeps about half of those 30 for requests
// at PriorityNormal or above.
func ExampleWithWindowLimit() {
	client, err := httplane.NewClient(
		httplane.WithWindowLimit("api", httplane.RateLimit{
			Limit: 2, Window: time.Second, Guard: 25 * time.Millisecond,
			Overflow: &httplane.OverflowWindow{
				Limit: 30, Window: time.Minute, Guard: 250 * time.Millisecond,
				ReserveBelow: httplane.PriorityNormal,
			},
		}),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
	fmt.Println("waiting requests:", client.QueueLen())
	// Output: waiting requests: 0
}

// NewClient refuses a limit it cannot enforce instead of ignoring it.
func ExampleNewClient_invalidLimit() {
	_, err := httplane.NewClient(httplane.WithRateLimit("minute", 0, time.Minute))
	fmt.Println(errors.Is(err, httplane.ErrInvalidConfig))
	fmt.Println(err)
	// Output:
	// true
	// httplane: invalid configuration: rate limit "minute" needs a positive limit and window, got 0 per 1m0s
}
