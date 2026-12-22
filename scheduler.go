package httplane

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type result struct {
	response *http.Response
	err      error
}
type job struct {
	ctx         context.Context
	req         *http.Request
	hints       ScheduleHints
	sequence    uint64
	enqueuedAt  time.Time
	submittedAt time.Time
	result      chan result
	mu          sync.Mutex
	abandoned   bool
}

type schedulerMetrics struct {
	mu              sync.Mutex
	passes          uint64
	passDuration    time.Duration
	maxPassDuration time.Duration
	scanned         uint64
	admissions      uint64
	queueHighWater  int
	startLatencies  []time.Duration
}

type schedulerMetricsSnapshot struct {
	passes          uint64
	passDuration    time.Duration
	maxPassDuration time.Duration
	scanned         uint64
	admissions      uint64
	queueHighWater  int
	startLatencies  []time.Duration
}

func (m *schedulerMetrics) recordPass(duration time.Duration, scanned, admissions uint64, latencies []time.Duration, queueLength int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.passes++
	m.passDuration += duration
	if duration > m.maxPassDuration {
		m.maxPassDuration = duration
	}
	m.scanned += scanned
	m.admissions += admissions
	m.startLatencies = append(m.startLatencies, latencies...)
	if queueLength > m.queueHighWater {
		m.queueHighWater = queueLength
	}
}

func (m *schedulerMetrics) snapshot() schedulerMetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return schedulerMetricsSnapshot{
		passes: m.passes, passDuration: m.passDuration, maxPassDuration: m.maxPassDuration,
		scanned: m.scanned, admissions: m.admissions, queueHighWater: m.queueHighWater,
		startLatencies: append([]time.Duration(nil), m.startLatencies...),
	}
}

func (m *schedulerMetrics) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.passes = 0
	m.passDuration = 0
	m.maxPassDuration = 0
	m.scanned = 0
	m.admissions = 0
	m.queueHighWater = 0
	m.startLatencies = nil
}

func (j *job) abandon() {
	j.mu.Lock()
	j.abandoned = true
	var resp *http.Response
	select {
	case r := <-j.result:
		resp = r.response
	default:
	}
	j.mu.Unlock()
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
}

func (j *job) deliver(r result) {
	j.mu.Lock()
	if j.abandoned {
		j.mu.Unlock()
		if r.response != nil && r.response.Body != nil {
			_ = r.response.Body.Close()
		}
		return
	}
	j.result <- r
	j.mu.Unlock()
}

type usage struct {
	limit  RateLimit
	starts []time.Time
	costs  []int
	total  int
}

// scheduler is the queue and quota state behind a Client. Only the goroutine
// running Client.schedule may use it, so it needs no lock.
type scheduler struct {
	client   *Client
	queue    []*job
	windows  []usage
	buckets  []bucketState
	sequence uint64
	inFlight int
	timer    *time.Timer
	tick     <-chan time.Time
}

// passStats describes one scheduling pass for schedulerMetrics.
type passStats struct {
	started    time.Time
	scanned    uint64
	admissions uint64
	latencies  []time.Duration
}

func newScheduler(c *Client, limits []RateLimit, configs []TokenBucket) *scheduler {
	s := &scheduler{
		client:  c,
		queue:   make([]*job, 0),
		windows: make([]usage, len(limits)),
		buckets: make([]bucketState, len(configs)),
	}
	for i, l := range limits {
		s.windows[i].limit = l
	}
	for i, b := range configs {
		now := time.Now()
		state := bucketState{config: b, tokens: float64(b.Capacity), updated: now}
		if b.Burst != nil {
			state.burstTokens = float64(b.Burst.Capacity)
			state.burstUpdated = now
		}
		s.buckets[i] = state
	}
	return s
}

// schedule owns all queue and quota state. Request execution happens concurrently
// after its start has been admitted by every configured window.
func (c *Client) schedule(limits []RateLimit, configs []TokenBucket) {
	defer close(c.done)
	s := newScheduler(c, limits, configs)
	defer func() {
		if s.timer != nil {
			s.timer.Stop()
		}
	}()
	for {
		var pass passStats
		if c.metrics != nil {
			pass.started = time.Now()
		}
		select {
		case <-c.closeSignal:
			s.rejectQueued()
			return
		default:
		}

		// Drop canceled work before ordering it.
		s.pruneCanceled()
		now := time.Now()
		// Submission sequence is the final tie-breaker, so every production job
		// has a deterministic position without the extra work of a stable sort.
		sort.Slice(s.queue, func(i, j int) bool { return beforeAt(s.queue[i], s.queue[j], now, c.priorityAging) })
		s.admit(now, &pass)
		s.armTimer(now)
		if c.metrics != nil {
			c.metrics.recordPass(time.Since(pass.started), pass.scanned, pass.admissions, pass.latencies, len(s.queue))
		}

		if !s.wait() {
			s.rejectQueued()
			return
		}
	}
}

func (s *scheduler) enqueue(j *job) {
	s.sequence++
	j.sequence = s.sequence
	j.enqueuedAt = time.Now()
	s.queue = append(s.queue, j)
	if m := s.client.metrics; m != nil {
		m.mu.Lock()
		if len(s.queue) > m.queueHighWater {
			m.queueHighWater = len(s.queue)
		}
		m.mu.Unlock()
	}
}

// rejectQueued fails every waiting request because the client is closing.
func (s *scheduler) rejectQueued() {
	for _, j := range s.queue {
		j.deliver(result{err: ErrClientClosed})
		<-s.client.queuedSlots
	}
}

func (s *scheduler) pruneCanceled() {
	kept := s.queue[:0]
	for _, j := range s.queue {
		if j.ctx.Err() == nil {
			kept = append(kept, j)
		} else {
			j.deliver(result{err: j.ctx.Err()})
			<-s.client.queuedSlots
		}
	}
	s.queue = kept
}

// admit starts queued requests in rank order until none fits the quota, the
// in-flight limit is reached, or a cooldown applies. The queue must be sorted.
func (s *scheduler) admit(now time.Time, pass *passStats) {
	c := s.client
	cooldown := c.cooldownUntil()
	for i := range s.windows {
		s.windows[i].expire(now)
	}
	for len(s.queue) > 0 && s.inFlight < c.maxInFlight && !now.Before(cooldown) {
		idx := s.nextEligible(now, pass)
		if idx < 0 {
			return
		}
		j := s.queue[idx]
		if j.ctx.Err() != nil {
			s.queue = append(s.queue[:idx], s.queue[idx+1:]...)
			j.deliver(result{err: j.ctx.Err()})
			<-c.queuedSlots
			continue
		}
		if !s.start(idx, now, pass) {
			return
		}
	}
}

// nextEligible returns the index of the highest ranked request that fits every
// limit, or -1 if none does.
func (s *scheduler) nextEligible(now time.Time, pass *passStats) int {
	for i, candidate := range s.queue {
		pass.scanned++
		if allowedCost(s.windows, candidate.hints.EstimatedCost) && bucketsAllowedCost(s.buckets, candidate.hints.EstimatedCost, candidate.hints.Priority, now) {
			return i
		}
	}
	return -1
}

// start charges the quota for the request at idx and runs it on its own
// goroutine. It reports false, and starts nothing, if the client is closing.
func (s *scheduler) start(idx int, now time.Time, pass *passStats) bool {
	c := s.client
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.closing {
		return false
	}
	j := s.queue[idx]
	s.queue = append(s.queue[:idx], s.queue[idx+1:]...)
	for i := range s.windows {
		w := &s.windows[i]
		w.starts = append(w.starts, now)
		w.costs = append(w.costs, j.hints.EstimatedCost)
		w.total += j.hints.EstimatedCost
	}
	consumeBucketsCost(s.buckets, now, j.hints.EstimatedCost)
	<-c.queuedSlots
	s.inFlight++
	if c.metrics != nil {
		pass.admissions++
		if !j.submittedAt.IsZero() {
			pass.latencies = append(pass.latencies, time.Since(j.submittedAt))
		}
	}
	go c.execute(j)
	return true
}

// execute sends an admitted request and delivers its result.
func (c *Client) execute(j *job) {
	if c.onAdmit != nil {
		c.onAdmit(Admission{Context: j.ctx, Request: j.req, Priority: j.hints.Priority, Cost: j.hints.EstimatedCost, Waited: time.Since(j.submittedAt)})
	}
	req := j.req.WithContext(j.ctx)
	resp, err := c.http.Do(req)
	if err == nil && resp != nil && resp.StatusCode == http.StatusTooManyRequests {
		if until, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now(), c.maxRetryAfter); ok {
			c.setCooldown(until)
		}
	}
	if err != nil && resp != nil {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		resp = nil
	}
	j.deliver(result{resp, err})
	c.finished <- struct{}{}
}

// armTimer schedules the next pass for when quota or a cooldown can next admit
// a queued request. It must get the same now as the pass's admit call: judged at
// a later time, a request that became eligible in between would look as if it
// needed no timer, and nothing would wake the scheduler for it.
func (s *scheduler) armTimer(now time.Time) {
	if s.timer != nil && !s.timer.Stop() {
		select {
		case <-s.timer.C:
		default:
		}
	}
	s.tick = nil
	if len(s.queue) == 0 {
		return
	}
	if wait, ok := queueAdmissionWait(s.queue, s.windows, s.buckets, s.client.cooldownUntil(), now); ok {
		s.timer = time.NewTimer(wait - time.Since(now))
		s.tick = s.timer.C
	}
}

// wait blocks until an event that can change the outcome of the next pass. It
// reports false if the client is closing.
func (s *scheduler) wait() bool {
	c := s.client
	select {
	case j := <-c.requests:
		s.enqueue(j)
		s.drainArrivals()
	case <-s.tick:
	case <-c.cooldownChanged:
	case <-c.finished:
		s.inFlight--
	case <-c.closeSignal:
		return false
	}
	return true
}

// drainArrivals collects senders that are already waiting before another full
// queue sort. This amortizes ordering work during bursts while staying
// nonblocking for request-start responsiveness.
func (s *scheduler) drainArrivals() {
	for {
		select {
		case j := <-s.client.requests:
			s.enqueue(j)
		default:
			return
		}
	}
}

type bucketState struct {
	config       TokenBucket
	tokens       float64
	updated      time.Time
	burstTokens  float64
	burstUpdated time.Time
}

func (b *bucketState) refill(now time.Time) {
	if now.After(b.updated) {
		b.tokens += now.Sub(b.updated).Seconds() * float64(b.config.Refill) / b.config.Period.Seconds()
		if b.tokens > float64(b.config.Capacity) {
			b.tokens = float64(b.config.Capacity)
		}
		b.updated = now
	}
}
func (b *bucketState) refillBurst(now time.Time) {
	if b.config.Burst == nil {
		return
	}
	if now.After(b.burstUpdated) {
		p := b.config.Burst
		b.burstTokens += now.Sub(b.burstUpdated).Seconds() * float64(p.Refill) / p.Period.Seconds()
		if b.burstTokens > float64(p.Capacity) {
			b.burstTokens = float64(p.Capacity)
		}
		b.burstUpdated = now
	}
}
func bucketsAllowedCost(bs []bucketState, cost int, priority Priority, now time.Time) bool {
	for i := range bs {
		b := &bs[i]
		b.refill(now)
		b.refillBurst(now)
		if b.tokens >= float64(cost) {
			continue
		}
		if b.config.Burst == nil || b.burstTokens < float64(cost) || (priority < b.config.Burst.ReserveBelow && b.burstTokens < float64(b.config.Burst.Capacity)) {
			return false
		}
	}
	return true
}
func consumeBucketsCost(bs []bucketState, now time.Time, cost int) {
	for i := range bs {
		b := &bs[i]
		b.refill(now)
		b.refillBurst(now)
		if b.tokens >= float64(cost) {
			b.tokens -= float64(cost)
		} else {
			b.burstTokens -= float64(cost)
		}
	}
}

// retryAfter reports when a Retry-After header value allows the next request.
// It accepts only the two forms of RFC 9110 section 10.2.3: delay-seconds (one
// or more ASCII digits) and an HTTP-date. Anything else, and a date that is not
// after now, is ignored. A delay or date further away than maxDelay, which must
// be positive, is clamped to now+maxDelay rather than ignored.
func retryAfter(value string, now time.Time, maxDelay time.Duration) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	if isASCIIDigits(value) {
		// ParseInt can fail only by overflowing here, which is over any cap.
		// Comparing in whole seconds keeps the multiplication from overflowing.
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(maxDelay/time.Second) {
			return now.Add(maxDelay), true
		}
		return now.Add(time.Duration(seconds) * time.Second), true
	}
	t, err := http.ParseTime(value)
	if err != nil || !t.After(now) {
		return time.Time{}, false
	}
	if latest := now.Add(maxDelay); t.After(latest) {
		return latest, true
	}
	return t, true
}

func isASCIIDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

func before(a, b *job) bool {
	return beforeAt(a, b, time.Time{}, 0)
}

func beforeAt(a, b *job, now time.Time, aging time.Duration) bool {
	pa, pb := int(a.hints.Priority), int(b.hints.Priority)
	if !now.IsZero() {
		// Promote one priority level per configured interval in queue.
		if aging > 0 && !a.enqueuedAt.IsZero() {
			pa += int(now.Sub(a.enqueuedAt) / aging)
		}
		if aging > 0 && !b.enqueuedAt.IsZero() {
			pb += int(now.Sub(b.enqueuedAt) / aging)
		}
	}
	if pa != pb {
		return pa > pb
	}
	aDeadline, bDeadline := !a.hints.Deadline.IsZero(), !b.hints.Deadline.IsZero()
	if aDeadline != bDeadline {
		return aDeadline
	}
	if aDeadline {
		aStart := a.hints.Deadline.Add(-a.hints.ExpectedDuration)
		bStart := b.hints.Deadline.Add(-b.hints.ExpectedDuration)
		if !aStart.Equal(bStart) {
			return aStart.Before(bStart)
		}
	}
	aNaN, bNaN := math.IsNaN(a.hints.Value), math.IsNaN(b.hints.Value)
	if aNaN != bNaN {
		return !aNaN
	}
	if a.hints.Value != b.hints.Value {
		return a.hints.Value > b.hints.Value
	}
	return a.sequence < b.sequence
}

func (u *usage) expire(now time.Time) {
	cutoff := now.Add(-u.limit.Window)
	i := 0
	for i < len(u.starts) && !u.starts[i].After(cutoff) {
		cost := 1
		if i < len(u.costs) {
			cost = u.costs[i]
		}
		u.total -= cost
		i++
	}
	if i > 0 {
		u.starts = append(u.starts[:0], u.starts[i:]...)
		costsExpired := i
		if costsExpired > len(u.costs) {
			costsExpired = len(u.costs)
		}
		u.costs = append(u.costs[:0], u.costs[costsExpired:]...)
	}
}

func allowed(windows []usage) bool {
	return allowedCost(windows, 1)
}
func allowedCost(windows []usage, cost int) bool {
	for _, u := range windows {
		total := u.total
		if len(u.costs) == 0 {
			total = len(u.starts)
		}
		if total+cost > u.limit.Limit {
			return false
		}
	}
	return true
}

func queueAdmissionWait(queue []*job, ws []usage, bs []bucketState, cooldown, now time.Time) (time.Duration, bool) {
	if cooldown.After(now) {
		return cooldown.Sub(now), true
	}
	var best time.Duration
	found := false
	for _, j := range queue {
		wait, blocked := admissionWaitCost(ws, bs, j.hints.EstimatedCost, j.hints.Priority, now)
		if !blocked {
			return 0, false
		}
		if !found || wait < best {
			best, found = wait, true
		}
	}
	return best, found
}
func admissionWaitCost(ws []usage, bs []bucketState, cost int, priority Priority, now time.Time) (time.Duration, bool) {
	var wait time.Duration
	blocked := false
	for i := range ws {
		if d, ok := ws[i].admissionWait(cost, now); ok && (!blocked || d > wait) {
			wait, blocked = d, true
		}
	}
	for i := range bs {
		if d, ok := bs[i].admissionWait(cost, priority, now); ok && (!blocked || d > wait) {
			wait, blocked = d, true
		}
	}
	return wait, blocked
}

// admissionWait returns how long until enough of the window expires to fit
// cost. It reports false if the window is not blocking the request.
func (u *usage) admissionWait(cost int, now time.Time) (time.Duration, bool) {
	total := u.total
	if len(u.costs) == 0 {
		total = len(u.starts)
	}
	needed := total + cost - u.limit.Limit
	if needed <= 0 {
		return 0, false
	}
	released := 0
	for i, s := range u.starts {
		entryCost := 1
		if i < len(u.costs) {
			entryCost = u.costs[i]
		}
		released += entryCost
		if released >= needed {
			return s.Add(u.limit.Window).Sub(now), true
		}
	}
	return 0, false
}

// admissionWait returns how long until the steady bucket or the burst pool,
// whichever is sooner, can cover cost. It reports false if the bucket is not
// blocking the request.
func (b *bucketState) admissionWait(cost int, priority Priority, now time.Time) (time.Duration, bool) {
	b.refill(now)
	b.refillBurst(now)
	need := float64(cost)
	if b.tokens >= need {
		return 0, false
	}
	var wait time.Duration
	blocked := false
	// A source that cannot hold cost never covers it, however long it refills.
	if cost <= b.config.Capacity {
		wait, blocked = refillWait(need-b.tokens, b.config.Refill, b.config.Period), true
	}
	if p := b.config.Burst; p != nil && cost <= p.Capacity {
		if priority < p.ReserveBelow {
			need = float64(p.Capacity)
		}
		if b.burstTokens >= need {
			// The pool covers this request, so this bucket is not what it is
			// waiting on. Reporting it as blocked with a zero wait would re-arm
			// the timer immediately on every pass.
			return 0, false
		}
		if d := refillWait(need-b.burstTokens, p.Refill, p.Period); !blocked || d < wait {
			wait, blocked = d, true
		}
	}
	return wait, blocked
}

// refillWait returns how long a bucket takes to gain the given tokens.
func refillWait(tokens float64, refill int, period time.Duration) time.Duration {
	return time.Duration(tokens * period.Seconds() / float64(refill) * float64(time.Second))
}

func waitDuration(windows []usage, now time.Time) (time.Duration, bool) {
	var wait time.Duration
	blocked := false
	for _, u := range windows {
		total := u.total
		if len(u.costs) == 0 {
			total = len(u.starts)
		}
		if total < u.limit.Limit {
			continue
		}
		d := u.starts[0].Add(u.limit.Window).Sub(now)
		if !blocked || d > wait {
			wait, blocked = d, true
		}
	}
	if wait < 0 {
		wait = 0
	}
	return wait, blocked
}
