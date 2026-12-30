package httplane

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func newTestClient(tb testing.TB, options ...Option) *Client {
	tb.Helper()
	client, err := NewClient(options...)
	if err != nil {
		tb.Fatalf("NewClient error = %v", err)
	}
	return client
}

func responseFor(req *http.Request, body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}
}

func TestDoValidatesInputs(t *testing.T) {
	client := newTestClient(t)
	defer client.Close()

	if resp, err := client.Do(context.Background(), nil); err == nil {
		if resp != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("close response body: %v", closeErr)
			}
		}
		t.Fatal("Do(nil request) returned no error")
	} else if resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	var nilContext context.Context
	if resp, err := client.Do(nilContext, req); err == nil {
		if resp != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("close response body: %v", closeErr)
			}
		}
		t.Fatal("Do(nil context) returned no error")
	} else if resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}
}

func TestDoExecutesRequestWithConfiguredHTTPClient(t *testing.T) {
	var calls atomic.Int32
	httpClient := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		if req.Method != http.MethodGet {
			t.Errorf("request method = %q, want GET", req.Method)
		}
		return responseFor(req, "ok"), nil
	})}
	client := newTestClient(t, WithHTTPClient(httpClient))
	defer client.Close()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "ok" {
		t.Fatalf("response body = %q, want %q", body, "ok")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("RoundTrip calls = %d, want 1", got)
	}
	if client.HTTPClient() != httpClient {
		t.Fatal("HTTPClient did not return the configured client")
	}
}

func TestDoReturnsRequestContextError(t *testing.T) {
	client := newTestClient(t, WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return responseFor(req, "unexpected"), nil
	})}))
	defer client.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := client.Do(ctx, req); !errors.Is(err, context.Canceled) {
		if resp != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("close response body: %v", closeErr)
			}
		}
		t.Fatalf("Do error = %v, want %v", err, context.Canceled)
	} else if resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}
}

func TestCloseRejectsFurtherRequests(t *testing.T) {
	client := newTestClient(t)
	client.Close()
	client.Close()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := client.Do(context.Background(), req); err == nil {
		if resp != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("close response body: %v", closeErr)
			}
		}
		t.Fatal("Do after Close returned no error")
	} else if resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}
}

func TestCloseDoesNotInterruptInFlightRequest(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	client := newTestClient(t, WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		close(started)
		<-release
		return responseFor(req, "finished"), nil
	})}))

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		resp, err := client.Do(context.Background(), req)
		if resp != nil {
			if closeErr := resp.Body.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		client.Close()
		t.Fatal("request did not start")
	}
	client.Close()
	close(release)

	select {
	case result := <-done:
		if result != nil {
			t.Fatalf("Do error = %v, want nil", result)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight request did not finish after release")
	}
}

func TestRateLimitDelaysSecondRequest(t *testing.T) {
	starts := make(chan time.Time, 2)
	client := newTestClient(t,
		WithRateLimit("test", 1, 150*time.Millisecond),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			starts <- time.Now()
			return responseFor(req, "ok"), nil
		})}),
	)
	defer client.Close()

	makeRequest := func() {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(context.Background(), req)
		if err != nil {
			t.Errorf("Do error = %v", err)
			return
		}
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
	}
	makeRequest()
	firstStart := <-starts

	secondDone := make(chan struct{})
	go func() {
		makeRequest()
		close(secondDone)
	}()
	select {
	case secondStart := <-starts:
		if elapsed := secondStart.Sub(firstStart); elapsed < 100*time.Millisecond {
			t.Fatalf("second request started after %v, want at least 100ms", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("second request did not start")
	}
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("second Do call did not finish")
	}
}

func TestNewClientRejectsInvalidLimits(t *testing.T) {
	tests := []struct {
		name   string
		option Option
	}{
		{name: "zero-limit", option: WithRateLimit("zero-limit", 0, time.Second)},
		{name: "negative-limit", option: WithRateLimit("negative-limit", -1, time.Second)},
		{name: "zero-window", option: WithRateLimit("zero-window", 1, 0)},
		{name: "no-capacity", option: WithTokenBucket("no-capacity", TokenBucket{Refill: 1, Period: time.Second})},
		{name: "no-refill", option: WithTokenBucket("no-refill", TokenBucket{Capacity: 5, Period: time.Second})},
		{name: "no-period", option: WithTokenBucket("no-period", TokenBucket{Capacity: 5, Refill: 1})},
		{name: "bad-burst", option: WithTokenBucket("bad-burst", TokenBucket{
			Capacity: 5, Refill: 1, Period: time.Second, Burst: &BurstPool{Capacity: 5},
		})},
		{name: "windows-no-limit", option: WithWindowLimit("windows-no-limit", RateLimit{Window: time.Second})},
		{name: "negative-guard", option: WithWindowLimit("negative-guard", RateLimit{Limit: 1, Window: time.Second, Guard: -1})},
		{name: "overflow-no-limit", option: WithWindowLimit("overflow-no-limit", RateLimit{
			Limit: 1, Window: time.Second, Overflow: &OverflowWindow{Window: time.Minute},
		})},
		{name: "overflow-no-window", option: WithWindowLimit("overflow-no-window", RateLimit{
			Limit: 1, Window: time.Second, Overflow: &OverflowWindow{Limit: 1},
		})},
		{name: "overflow-negative-guard", option: WithWindowLimit("overflow-negative-guard", RateLimit{
			Limit: 1, Window: time.Second, Overflow: &OverflowWindow{Limit: 1, Window: time.Minute, Guard: -1},
		})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A valid limit alongside must not mask the invalid one.
			client, err := NewClient(WithRateLimit("valid", 1, time.Second), tt.option)
			if client != nil {
				client.Close()
				t.Fatal("NewClient returned a client for an invalid limit")
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewClient error = %v, want %v", err, ErrInvalidConfig)
			}
			if !strings.Contains(err.Error(), tt.name) {
				t.Fatalf("NewClient error = %q, want it to name %q", err, tt.name)
			}
		})
	}
}

func TestNewClientReportsEveryInvalidLimit(t *testing.T) {
	client, err := NewClient(
		WithRateLimit("first-bad", 0, time.Second),
		WithTokenBucket("second-bad", TokenBucket{Capacity: 5}),
	)
	if client != nil {
		client.Close()
		t.Fatal("NewClient returned a client for invalid limits")
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewClient error = %v, want %v", err, ErrInvalidConfig)
	}
	for _, name := range []string{"first-bad", "second-bad"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("NewClient error = %q, want it to name %q", err, name)
		}
	}
}

func TestMaxRetryAfterConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		options []Option
		want    time.Duration
	}{
		{name: "default", want: 5 * time.Minute},
		{name: "configured", options: []Option{WithMaxRetryAfter(time.Hour)}, want: time.Hour},
		{name: "zero uses the default", options: []Option{WithMaxRetryAfter(0)}, want: 5 * time.Minute},
		{name: "negative uses the default", options: []Option{WithMaxRetryAfter(-time.Second)}, want: 5 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newTestClient(t, tt.options...)
			defer client.Close()
			if client.maxRetryAfter != tt.want {
				t.Fatalf("maxRetryAfter = %v, want %v", client.maxRetryAfter, tt.want)
			}
		})
	}
}

func TestPauseIsNotCappedByMaxRetryAfter(t *testing.T) {
	client := newTestClient(t, WithMaxRetryAfter(time.Millisecond))
	defer client.Close()

	before := time.Now()
	client.Pause(time.Hour)
	if until := client.cooldownUntil(); until.Before(before.Add(time.Hour)) {
		t.Fatalf("Pause(1h) set a cooldown of %v, want the full hour", until.Sub(before))
	}
}

func TestNewClientCopiesBurstPool(t *testing.T) {
	pool := &BurstPool{Capacity: 5, Refill: 1, Period: time.Second}
	option := WithTokenBucket("api", TokenBucket{Capacity: 1, Refill: 1, Period: time.Second, Burst: pool})
	// Invalidating the caller's pool after the option is built must not reach
	// the limits the client validates and enforces.
	pool.Refill = 0
	client, err := NewClient(option)
	if err != nil {
		t.Fatalf("NewClient error = %v, want the pool as it was when configured", err)
	}
	client.Close()
}
