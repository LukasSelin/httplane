// Package httplane provides a quota-aware scheduler for HTTP requests.
package httplane

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ErrClientClosed is returned when a request is submitted after shutdown or
// when shutdown rejects a queued request.
var ErrClientClosed = errors.New("httplane: client is closed")

// ErrQueueFull is returned when the configured queued-request limit is reached.
var ErrQueueFull = errors.New("httplane: request queue is full")

// ErrInvalidConfig is returned by NewClient when a configured limit cannot be
// enforced. The error names each offending limit.
var ErrInvalidConfig = errors.New("httplane: invalid configuration")

// ErrInvalidQuotaCost is returned by Do when WithEstimatedQuotaCost is negative.
var ErrInvalidQuotaCost = errors.New("httplane: estimated quota cost cannot be negative")

// ErrQuotaCostExceedsLimit is returned by Do when a request costs more than a
// configured limit can ever admit.
var ErrQuotaCostExceedsLimit = errors.New("httplane: estimated quota cost exceeds a configured limit")

const defaultMaxQueuedRequests = 128
const defaultMaxInFlightRequests = 16

// defaultMaxRetryAfter caps the cooldown a Retry-After header can impose. It
// covers common rate-limit windows while keeping one bad or hostile header
// from stalling the whole client; a server that still wants more says so again
// on the next 429.
const defaultMaxRetryAfter = 5 * time.Minute

// RateLimit permits Limit requests in each rolling Window. Guard and Overflow
// are optional and are set with WithWindowLimit.
type RateLimit struct {
	Name   string
	Limit  int
	Window time.Duration
	// Guard is how much longer than Window a request counts. Requests do not all
	// take the same time to reach the server, so two that leave a full window
	// apart can arrive closer together than that. Zero means no guard.
	Guard time.Duration
	// Overflow, if set, is a second window for requests that find this one full.
	Overflow *OverflowWindow
}

// OverflowWindow is a second window that a request counts against only when the
// first one has no room for it. A request's cost is counted wholly in one of
// them.
//
// It counts as used up when the client is created, because an earlier process may
// have used it, so it first admits a request after Window and Guard have passed.
type OverflowWindow struct {
	Limit  int
	Window time.Duration
	// Guard is how much longer than Window a request counts, as in RateLimit.
	Guard time.Duration
	// ReserveBelow keeps about half of the window for requests at or above this
	// priority. A request below it is admitted only while at least half of Limit
	// is left, and such requests are spaced so that together they use no more than
	// Limit per Window. The zero value reserves nothing.
	ReserveBelow Priority
}

// TokenBucket permits Capacity requests initially and refills one token every
// Period/Refill. Buckets start full. Refill must be positive and Period > 0.
type TokenBucket struct {
	Name     string
	Capacity int
	Refill   int
	Period   time.Duration
	Burst    *BurstPool
}

// BurstPool is an alternative token bucket used when the steady bucket lacks
// enough tokens. A request's cost is charged wholly to one bucket.
type BurstPool struct {
	Capacity     int
	Refill       int
	Period       time.Duration
	ReserveBelow Priority
}

// Client submits requests to a shared scheduler before sending them with HTTP.
// A Client is safe for concurrent use. Close stops accepting queued work; requests
// already executing are allowed to finish.
type Client struct {
	http            *http.Client
	requests        chan *job
	done            chan struct{}
	closeOnce       sync.Once
	closeSignal     chan struct{}
	lifecycleMu     sync.Mutex
	closing         bool
	queuedSlots     chan struct{}
	maxInFlight     int
	maxQuotaCost    int
	priorityAging   time.Duration
	maxRetryAfter   time.Duration
	cooldownMu      sync.Mutex
	cooldown        time.Time
	finished        chan struct{}
	metrics         *schedulerMetrics
	onAdmit         func(Admission)
	cooldownChanged chan struct{}
	shared          *sharedQuota // Nil without WithSharedQuota.
}

// Admission describes a request the scheduler has just admitted.
type Admission struct {
	Context  context.Context
	Request  *http.Request
	Priority Priority
	Cost     int
	Waited   time.Duration
}

// Option configures a Client.
type Option func(*clientConfig)

type clientConfig struct {
	http             *http.Client
	limits           []RateLimit
	buckets          []TokenBucket
	maxQueued        int
	maxInFlight      int
	priorityAging    time.Duration
	priorityAgingSet bool
	maxRetryAfter    time.Duration
	metrics          *schedulerMetrics
	onAdmit          func(Admission)
	shared           *sharedConfig
	sharedHook       func(*sharedQuota)
}

// WithOnAdmit registers a callback that runs on each admitted request's
// goroutine just before the request is sent. Calls may run concurrently.
func WithOnAdmit(f func(Admission)) Option { return func(cfg *clientConfig) { cfg.onAdmit = f } }

// withSchedulerMetrics enables internal pass instrumentation for benchmarks.
// It is intentionally unexported so it does not add a public metrics API.
func withSchedulerMetrics(metrics *schedulerMetrics) Option {
	return func(cfg *clientConfig) { cfg.metrics = metrics }
}

// WithTokenBucket adds a token-bucket limit. NewClient returns
// ErrInvalidConfig unless Capacity, Refill and Period are all positive, for the
// bucket and for its Burst pool when one is set. The Burst pool is copied, so
// later changes to it do not affect the client.
func WithTokenBucket(name string, bucket TokenBucket) Option {
	bucket.Name = name
	if bucket.Burst != nil {
		pool := *bucket.Burst
		bucket.Burst = &pool
	}
	return func(cfg *clientConfig) {
		cfg.buckets = append(cfg.buckets, bucket)
	}
}

// WithHTTPClient sets the underlying HTTP client. A nil value uses http.DefaultClient.
func WithHTTPClient(c *http.Client) Option { return func(cfg *clientConfig) { cfg.http = c } }

// WithPriorityAging sets how often a queued request gains one priority level.
// The default is 30 seconds. Zero or a negative interval disables aging; with
// aging disabled, low-priority requests may wait indefinitely while higher-
// priority work keeps arriving. Context cancellation still ends a wait.
func WithPriorityAging(interval time.Duration) Option {
	return func(cfg *clientConfig) { cfg.priorityAging, cfg.priorityAgingSet = interval, true }
}

// WithMaxRetryAfter caps the client-wide cooldown that a Retry-After header on
// a 429 response can impose. A delay or date further away than d is clamped to
// d, not ignored. Zero or a negative duration uses the default of 5 minutes.
// The cap does not apply to Pause.
func WithMaxRetryAfter(d time.Duration) Option {
	return func(cfg *clientConfig) { cfg.maxRetryAfter = d }
}

// WithMaxQueuedRequests bounds queued requests, including jobs waiting on a
// rate limit or an in-flight slot. Values less than one use the default of 128.
func WithMaxQueuedRequests(n int) Option { return func(cfg *clientConfig) { cfg.maxQueued = n } }

// WithMaxInFlightRequests bounds concurrent HTTP calls. Values less than one
// use the default of 16.
func WithMaxInFlightRequests(n int) Option { return func(cfg *clientConfig) { cfg.maxInFlight = n } }

// WithRateLimit adds a rolling-window limit. NewClient returns
// ErrInvalidConfig unless limit and window are both positive.
func WithRateLimit(name string, limit int, window time.Duration) Option {
	return func(cfg *clientConfig) {
		cfg.limits = append(cfg.limits, RateLimit{Name: name, Limit: limit, Window: window})
	}
}

// WithWindowLimit adds a rolling-window limit with the optional parts of
// RateLimit: a guard, and an overflow window for what the first has no room for.
// It suits a server that counts requests in fixed windows. Without the optional
// parts it is the same as WithRateLimit.
//
// NewClient returns ErrInvalidConfig unless Limit and Window are positive and
// Guard is not negative, for the limit and for its Overflow when one is set. The
// name replaces limit.Name. The Overflow is copied, so later changes to it do not
// affect the client.
func WithWindowLimit(name string, limit RateLimit) Option {
	limit.Name = name
	if limit.Overflow != nil {
		overflow := *limit.Overflow
		limit.Overflow = &overflow
	}
	return func(cfg *clientConfig) {
		cfg.limits = append(cfg.limits, limit)
	}
}

func (l RateLimit) validate() error {
	if l.Limit <= 0 || l.Window <= 0 {
		return fmt.Errorf("%w: rate limit %q needs a positive limit and window, got %d per %v", ErrInvalidConfig, l.Name, l.Limit, l.Window)
	}
	if l.Guard < 0 {
		return fmt.Errorf("%w: rate limit %q needs a guard that is not negative, got %v", ErrInvalidConfig, l.Name, l.Guard)
	}
	o := l.Overflow
	if o == nil {
		return nil
	}
	if o.Limit <= 0 || o.Window <= 0 {
		return fmt.Errorf("%w: overflow of rate limit %q needs a positive limit and window, got %d per %v", ErrInvalidConfig, l.Name, o.Limit, o.Window)
	}
	if o.Guard < 0 {
		return fmt.Errorf("%w: overflow of rate limit %q needs a guard that is not negative, got %v", ErrInvalidConfig, l.Name, o.Guard)
	}
	return nil
}

func (b TokenBucket) validate() error {
	if b.Capacity <= 0 || b.Refill <= 0 || b.Period <= 0 {
		return fmt.Errorf("%w: token bucket %q needs a positive capacity, refill and period, got capacity %d, refill %d per %v", ErrInvalidConfig, b.Name, b.Capacity, b.Refill, b.Period)
	}
	if p := b.Burst; p != nil && (p.Capacity <= 0 || p.Refill <= 0 || p.Period <= 0) {
		return fmt.Errorf("%w: burst pool of token bucket %q needs a positive capacity, refill and period, got capacity %d, refill %d per %v", ErrInvalidConfig, b.Name, p.Capacity, p.Refill, p.Period)
	}
	return nil
}

// validate reports every limit that cannot be enforced. Dropping one instead
// would leave the client running with fewer limits than the caller asked for.
func (cfg *clientConfig) validate() error {
	errs := make([]error, 0, len(cfg.limits)+len(cfg.buckets)+1)
	for _, l := range cfg.limits {
		errs = append(errs, l.validate())
	}
	for _, b := range cfg.buckets {
		errs = append(errs, b.validate())
	}
	errs = append(errs, cfg.validateShared())
	return errors.Join(errs...)
}

// NewClient creates a client and its single-owner scheduler. It returns an
// error wrapping ErrInvalidConfig, and no client, if any configured rate limit
// or token bucket is invalid, or if a shared quota cannot work with the rest.
func NewClient(options ...Option) (*Client, error) {
	cfg := clientConfig{http: http.DefaultClient}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	limits, buckets := cfg.limits, cfg.buckets
	if cfg.maxQueued < 1 {
		cfg.maxQueued = defaultMaxQueuedRequests
	}
	if cfg.maxInFlight < 1 {
		cfg.maxInFlight = defaultMaxInFlightRequests
	}
	maxQuotaCost := 0
	for _, l := range limits {
		limit := l.Limit
		if l.Overflow != nil {
			limit = max(limit, l.Overflow.Limit)
		}
		if maxQuotaCost == 0 || limit < maxQuotaCost {
			maxQuotaCost = limit
		}
	}
	for _, b := range buckets {
		capacity := b.Capacity
		if b.Burst != nil && b.Burst.Capacity > capacity {
			capacity = b.Burst.Capacity
		}
		if maxQuotaCost == 0 || capacity < maxQuotaCost {
			maxQuotaCost = capacity
		}
	}
	if !cfg.priorityAgingSet {
		cfg.priorityAging = 30 * time.Second
	}
	if cfg.priorityAging < 0 {
		cfg.priorityAging = 0
	}
	if cfg.maxRetryAfter <= 0 {
		cfg.maxRetryAfter = defaultMaxRetryAfter
	}
	c := &Client{http: cfg.http, requests: make(chan *job), done: make(chan struct{}), closeSignal: make(chan struct{}), queuedSlots: make(chan struct{}, cfg.maxQueued), maxInFlight: cfg.maxInFlight, maxQuotaCost: maxQuotaCost, priorityAging: cfg.priorityAging, maxRetryAfter: cfg.maxRetryAfter, finished: make(chan struct{}, cfg.maxInFlight), metrics: cfg.metrics, onAdmit: cfg.onAdmit, cooldownChanged: make(chan struct{}, 1)}
	if c.http == nil {
		c.http = http.DefaultClient
	}
	if cfg.shared != nil {
		c.shared = newSharedQuota(cfg.shared, limits, c.raiseCooldown)
		if cfg.sharedHook != nil {
			cfg.sharedHook(c.shared)
		}
	}
	go c.schedule(limits, buckets)
	return c, nil
}

// QueueLen returns the current number of requests waiting for admission.
func (c *Client) QueueLen() int { return len(c.queuedSlots) }

// Pause extends the client-wide cooldown by d from now. The cap set by
// WithMaxRetryAfter does not apply to it. With a shared quota it holds back every
// client that shares it.
func (c *Client) Pause(d time.Duration) {
	if d <= 0 {
		return
	}
	until := time.Now().Add(d)
	c.lifecycleMu.Lock()
	closing := c.closing
	if !closing {
		c.setCooldown(until)
	}
	c.lifecycleMu.Unlock()
	if c.shared != nil && !closing {
		c.publishCooldown(until)
	}
	select {
	case c.cooldownChanged <- struct{}{}:
	default:
	}
}

// RequestOption configures an individual request.
type RequestOption func(*requestConfig)
type requestConfig struct{ hints ScheduleHints }

// Priority is the scheduling class of a request. Higher priorities are admitted
// first. The zero value is PriorityBackground, so a request submitted without
// WithPriority has the lowest priority.
type Priority uint8

// Priorities from lowest to highest.
const (
	PriorityBackground Priority = iota
	PriorityLow
	PriorityNormal
	PriorityHigh
	PriorityCritical
)

// RetryPolicy describes caller-managed retry intent; Client does not replay requests.
type RetryPolicy struct {
	MaxAttempts int
	Backoff     time.Duration
}

// ScheduleHints describe a request's importance and expected completion timing.
// Value is an arbitrary caller-defined score; larger values are more important.
// Deadline means the response should be ready by that time.
type ScheduleHints struct {
	Priority         Priority
	Category         string
	EstimatedCost    int
	CacheKey         string
	RetryPolicy      RetryPolicy
	Value            float64
	ExpectedDuration time.Duration
	Deadline         time.Time
}

// WithPriority sets the request priority. Without it a request runs at
// PriorityBackground, the lowest priority.
func WithPriority(p Priority) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.Priority = p }
}

// WithCategory records caller-supplied metadata. It does not affect scheduling
// or quota accounting.
func WithCategory(category string) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.Category = category }
}

// WithEstimatedQuotaCost sets quota units consumed from every configured limit.
// Zero (including an omitted option) means one; negative values make Do return
// ErrInvalidQuotaCost. Costs above a configured limit are rejected by Do.
func WithEstimatedQuotaCost(cost int) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.EstimatedCost = cost }
}

// WithCacheKey records metadata only. It does not cache, deduplicate, or share responses.
func WithCacheKey(key string) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.CacheKey = key }
}

// WithRetryPolicy records caller-managed retry intent. It does not change Do:
// requests are never replayed automatically and Backoff/MaxAttempts are not applied.
func WithRetryPolicy(policy RetryPolicy) RequestOption {
	return func(cfg *requestConfig) { cfg.hints.RetryPolicy = policy }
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
// work or interrupt the underlying HTTP request. The returned response retains
// its status, headers, and body; callers must close resp.Body.
//
// A 429 with a valid Retry-After header starts a client-wide cooldown for later
// scheduled requests. The header is valid in the two forms of RFC 9110: a
// non-negative whole number of seconds written in ASCII digits, or an HTTP-date
// in the future. Any other value, such as "1.5" or "5m", is ignored. A cooldown
// longer than the cap set by WithMaxRetryAfter, 5 minutes by default, is
// shortened to that cap.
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
	if cfg.hints.EstimatedCost < 0 {
		return nil, ErrInvalidQuotaCost
	}
	if cfg.hints.EstimatedCost == 0 {
		cfg.hints.EstimatedCost = 1
	}
	if c.maxQuotaCost > 0 && cfg.hints.EstimatedCost > c.maxQuotaCost {
		return nil, ErrQuotaCostExceedsLimit
	}
	j := &job{ctx: ctx, req: req, hints: cfg.hints, result: make(chan result, 1), submittedAt: time.Now()}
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
	c.closeOnce.Do(func() {
		c.lifecycleMu.Lock()
		c.closing = true
		close(c.closeSignal)
		c.lifecycleMu.Unlock()
	})
	<-c.done
}

// HTTPClient returns the underlying HTTP client for advanced transport setup.
// Requests sent directly through it bypass scheduler limits and cooldowns.
func (c *Client) HTTPClient() *http.Client { return c.http }

func (c *Client) setCooldown(until time.Time) {
	c.raiseCooldown(until)
	c.signalCooldown()
}

func (c *Client) raiseCooldown(until time.Time) {
	c.cooldownMu.Lock()
	if until.After(c.cooldown) {
		c.cooldown = until
	}
	c.cooldownMu.Unlock()
}

// signalCooldown makes the scheduler look at the cooldown again.
func (c *Client) signalCooldown() {
	select {
	case c.cooldownChanged <- struct{}{}:
	default:
	}
}

func (c *Client) cooldownUntil() time.Time {
	c.cooldownMu.Lock()
	defer c.cooldownMu.Unlock()
	return c.cooldown
}
