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

func responseFor(req *http.Request, body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}
}

func TestDoValidatesInputs(t *testing.T) {
	client := NewClient()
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
	client := NewClient(WithHTTPClient(httpClient))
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
	client := NewClient(WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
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
	client := NewClient()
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
	client := NewClient(WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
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
	client := NewClient(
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
