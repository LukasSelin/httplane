// Package httplane provides a quota-aware scheduler for HTTP requests.
package httplane

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

var (
	ErrClientClosed = errors.New("httplane: client is closed")
	ErrQueueFull    = errors.New("httplane: request queue is full")
)

const defaultMaxQueuedRequests = 128
const defaultMaxInFlightRequests = 16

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
	http        *http.Client
	requests    chan *job
	done        chan struct{}
	closeOnce   sync.Once
	closeSignal chan struct{}
	queuedSlots chan struct{}
	maxInFlight int
	finished    chan struct{}
}

// Option configures a Client.
type Option func(*clientConfig)

type clientConfig struct {
	http        *http.Client
	limits      []RateLimit
	maxQueued   int
	maxInFlight int
}

// WithHTTPClient sets the underlying HTTP client. A nil value uses http.DefaultClient.
func WithHTTPClient(c *http.Client) Option { return func(cfg *clientConfig) { cfg.http = c } }

// WithMaxQueuedRequests bounds queued requests, including jobs waiting on a
// rate limit or an in-flight slot. Values less than one use the default of 128.
func WithMaxQueuedRequests(n int) Option { return func(cfg *clientConfig) { cfg.maxQueued = n } }

// WithMaxInFlightRequests bounds concurrent HTTP calls. Values less than one
// use the default of 16.
func WithMaxInFlightRequests(n int) Option { return func(cfg *clientConfig) { cfg.maxInFlight = n } }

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
	if cfg.maxQueued < 1 {
		cfg.maxQueued = defaultMaxQueuedRequests
	}
	if cfg.maxInFlight < 1 {
		cfg.maxInFlight = defaultMaxInFlightRequests
	}
	c := &Client{http: cfg.http, requests: make(chan *job), done: make(chan struct{}), closeSignal: make(chan struct{}), queuedSlots: make(chan struct{}, cfg.maxQueued), maxInFlight: cfg.maxInFlight, finished: make(chan struct{}, cfg.maxInFlight)}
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
	Value            float64
	ExpectedDuration time.Duration
	Deadline         time.Time
}

// WithValue sets the caller-provided scheduling value. Larger values are more important.
func WithValue(v float64) RequestOption { return func(cfg *requestConfig) { cfg.hints.Value = v } }

// WithExpectedDuration sets the expected request duration used for scheduling.
func WithExpectedDuration(d time.Duration) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.ExpectedDuration = d }
}

// WithDeadline sets the time by which the response is expected to be ready.
func WithDeadline(t time.Time) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.Deadline = t }
}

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
	case <-c.closeSignal:
		return nil, ErrClientClosed
	default:
	}
	select {
	case c.queuedSlots <- struct{}{}:
	default:
		return nil, ErrQueueFull
	}
	select {
	case <-c.closeSignal:
		<-c.queuedSlots
		return nil, ErrClientClosed
	case <-ctx.Done():
		<-c.queuedSlots
		return nil, ctx.Err()
	case c.requests <- j:
	}
	select {
	case r := <-j.result:
		return r.response, r.err
	case <-ctx.Done():
		j.abandon()
		return nil, ctx.Err()
	}
}

// Close stops the scheduler and rejects queued requests. In-flight HTTP requests
// continue, and their callers continue waiting for their result.
func (c *Client) Close() {
	c.closeOnce.Do(func() { close(c.closeSignal) })
	<-c.done
}

// HTTPClient returns the underlying HTTP client for advanced transport setup.
func (c *Client) HTTPClient() *http.Client { return c.http }
