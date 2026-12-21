package httplane

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// RateLimit permits Limit requests in each rolling Window.
type RateLimit struct {
	Name   string
	Limit  int
	Window time.Duration
}

// Client submits requests to a shared scheduler before sending them with HTTP.
// A Client is safe for concurrent use. Close stops accepting queued work; requests
// already executing are allowed to finish.
type Client struct {
	http      *http.Client
	requests  chan *job
	done      chan struct{}
	closeOnce chan struct{}
}

// Option configures a Client.
type Option func(*clientConfig)

type clientConfig struct {
	http   *http.Client
	limits []RateLimit
}

// WithHTTPClient sets the underlying HTTP client. A nil value uses http.DefaultClient.
func WithHTTPClient(c *http.Client) Option { return func(cfg *clientConfig) { cfg.http = c } }

// WithRateLimit adds a rolling-window limit. Invalid limits are ignored.
func WithRateLimit(name string, limit int, window time.Duration) Option {
	return func(cfg *clientConfig) {
		cfg.limits = append(cfg.limits, RateLimit{Name: name, Limit: limit, Window: window})
	}
}

// NewClient creates a client and its single-owner scheduler.
func NewClient(options ...Option) *Client {
	cfg := clientConfig{http: http.DefaultClient}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	limits := make([]RateLimit, 0, len(cfg.limits))
	for _, l := range cfg.limits {
		if l.Limit > 0 && l.Window > 0 {
			limits = append(limits, l)
		}
	}
	c := &Client{http: cfg.http, requests: make(chan *job), done: make(chan struct{}), closeOnce: make(chan struct{})}
	if c.http == nil {
		c.http = http.DefaultClient
	}
	go c.schedule(limits)
	return c
}

// RequestOption configures an individual request.
type RequestOption func(*requestConfig)
type requestConfig struct{ hints ScheduleHints }

// ScheduleHints describe a request's importance and expected completion timing.
// Value is an arbitrary caller-defined score; larger values are more important.
// Deadline means the response should be ready by that time.
type ScheduleHints struct {
	Value float64
	ExpectedDuration time.Duration
	Deadline time.Time
}

func WithValue(v float64) RequestOption { return func(cfg *requestConfig) { cfg.hints.Value = v } }
func WithExpectedDuration(d time.Duration) RequestOption { return func(cfg *requestConfig) { cfg.hints.ExpectedDuration = d } }
func WithDeadline(t time.Time) RequestOption { return func(cfg *requestConfig) { cfg.hints.Deadline = t } }

// Do waits for its turn, then executes req. The request context can cancel queued
// work or interrupt the underlying HTTP request.
func (c *Client) Do(ctx context.Context, req *http.Request, options ...RequestOption) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("httplane: nil request")
	}
	if ctx == nil {
		return nil, errors.New("httplane: nil context")
	}
	cfg := requestConfig{}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	j := &job{ctx: ctx, req: req, hints: cfg.hints, result: make(chan result, 1)}
	select {
	case <-c.done:
		return nil, errors.New("httplane: client is closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	case c.requests <- j:
	}
	select {
	case r := <-j.result:
		return r.response, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		select {
		case r := <-j.result:
			return r.response, r.err
		default:
			return nil, errors.New("httplane: client is closed")
		}
	}
}

// Close stops the scheduler and rejects queued requests. In-flight HTTP requests
// continue and return their normal result to their callers.
func (c *Client) Close() {
	select {
	case <-c.closeOnce:
	default:
		close(c.closeOnce)
	}
	<-c.done
}

// HTTPClient returns the underlying HTTP client for advanced transport setup.
func (c *Client) HTTPClient() *http.Client { return c.http }
