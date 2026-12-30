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
	// overflow takes what the window has no room for. It is nil without one.
	overflow *overflowUsage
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

	// The rest is used only with a shared quota.
	limits   []RateLimit
	admitted []*job    // Admitted in this pass, to be sent when that is on file.
	counted  time.Time // The latest request in windows.
	retryAt  time.Time // When to try sharing again. Zero while it works.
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
		windows: newWindows(limits, time.Now()),
		buckets: make([]bucketState, len(configs)),
		limits:  limits,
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

// newWindows returns the state for limits before any request, with every overflow
// used up as of now.
func newWindows(limits []RateLimit, now time.Time) []usage {
	windows := make([]usage, len(limits))
	for i, l := range limits {
		windows[i].limit = l
		if l.Overflow != nil {
			windows[i].overflow = newOverflowUsage(*l.Overflow, now)
		}
	}
	return windows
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
		if c.shared != nil {
			s.flushShared()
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
		if c.shared != nil {
			now = s.admitShared(now, &pass)
		} else {
			s.admit(now, &pass)
		}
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
		if windowsAllowedCost(s.windows, candidate.hints.EstimatedCost, candidate.hints.Priority, now) && bucketsAllowedCost(s.buckets, candidate.hints.EstimatedCost, candidate.hints.Priority, now) {
			return i
		}
	}
	return -1
}

// start charges the quota for the request at idx and runs it on its own
// goroutine. With a shared quota it leaves that to admitShared. It reports false, and starts nothing, if the client is closing.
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
		s.windows[i].charge(now, j.hints.EstimatedCost, j.hints.Priority)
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
	if c.shared != nil {
		s.admitted = append(s.admitted, j)
	} else {
		go c.execute(j)
	}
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
			if c.shared != nil {
				// An HTTP-date has no monotonic reading, which this needs.
				c.publishCooldown(time.Now().Add(time.Until(until)))
			}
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
	var wait time.Duration
	ok := false
	if len(s.queue) > 0 {
		wait, ok = queueAdmissionWait(s.queue, s.windows, s.buckets, s.client.cooldownUntil(), now)
	}
	if !s.retryAt.IsZero() {
		if retry := s.retryAt.Sub(now); !ok || retry < wait {
			wait, ok = retry, true
		}
	}
	if ok {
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

// expire drops what no longer counts against the window or its overflow.
func (u *usage) expire(now time.Time) {
	cutoff := now.Add(-u.span())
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
	if u.overflow != nil {
		u.overflow.window.expire(now)
	}
}

// span is how long a request counts against the window.
func (u *usage) span() time.Duration { return u.limit.Window + u.limit.Guard }

func (u *usage) used() int {
	if len(u.costs) == 0 {
		return len(u.starts)
	}
	return u.total
}

// fits reports whether the window itself, without its overflow, has room for cost.
func (u *usage) fits(cost int) bool { return u.used()+cost <= u.limit.Limit }

func (u *usage) add(now time.Time, cost int) {
	u.starts = append(u.starts, now)
	u.costs = append(u.costs, cost)
	u.total += cost
}

// charge counts an admitted request against the window while that has room, and
// else against its overflow.
func (u *usage) charge(now time.Time, cost int, priority Priority) {
	if u.overflow != nil && !u.fits(cost) {
		u.overflow.charge(now, cost, priority)
		return
	}
	u.add(now, cost)
}

// overflowUsage is the state of an OverflowWindow.
type overflowUsage struct {
	window       usage
	reserveBelow Priority
	// nextReserved is when a request below reserveBelow may be admitted again.
	nextReserved time.Time
}

// newOverflowUsage returns the state for config, used up as of now.
func newOverflowUsage(config OverflowWindow, now time.Time) *overflowUsage {
	o := &overflowUsage{
		window:       usage{limit: RateLimit{Limit: config.Limit, Window: config.Window, Guard: config.Guard}},
		reserveBelow: config.ReserveBelow,
	}
	o.window.add(now, config.Limit)
	return o
}

// room returns how much of the window must be left to admit a request. Below the
// reserved priority that is half of it, but never less than the request costs. A
// request that costs more than half can so still be admitted, once enough is left.
func (o *overflowUsage) room(cost int, priority Priority) int {
	if priority < o.reserveBelow {
		return max(cost, o.window.limit.Limit-o.window.limit.Limit/2)
	}
	return cost
}

func (o *overflowUsage) allows(cost int, priority Priority, now time.Time) bool {
	if priority < o.reserveBelow && now.Before(o.nextReserved) {
		return false
	}
	return o.window.fits(o.room(cost, priority))
}

func (o *overflowUsage) charge(now time.Time, cost int, priority Priority) {
	o.window.add(now, cost)
	if priority < o.reserveBelow {
		share := float64(cost) / float64(o.window.limit.Limit)
		o.nextReserved = now.Add(time.Duration(math.Ceil(share * float64(o.window.span()))))
	}
}

// admissionWait returns how long until the overflow allows a request that it does
// not allow now. It reports false if it never will, because cost is over its limit.
func (o *overflowUsage) admissionWait(cost int, priority Priority, now time.Time) (time.Duration, bool) {
	if cost > o.window.limit.Limit {
		return 0, false
	}
	wait, _ := o.window.releaseWait(o.room(cost, priority), now)
	if priority < o.reserveBelow {
		wait = max(wait, o.nextReserved.Sub(now))
	}
	return wait, true
}

func allowed(windows []usage) bool {
	return allowedCost(windows, 1)
}

// allowedCost reports whether every window has room for cost, for a request that
// no overflow is reserved from.
func allowedCost(windows []usage, cost int) bool {
	return windowsAllowedCost(windows, cost, PriorityCritical, time.Time{})
}

func windowsAllowedCost(windows []usage, cost int, priority Priority, now time.Time) bool {
	for i := range windows {
		if !windows[i].allows(cost, priority, now) {
			return false
		}
	}
	return true
}

// allows reports whether the window or its overflow has room for the request.
func (u *usage) allows(cost int, priority Priority, now time.Time) bool {
	return u.fits(cost) || (u.overflow != nil && u.overflow.allows(cost, priority, now))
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
		if d, ok := ws[i].admissionWait(cost, priority, now); ok && (!blocked || d > wait) {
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

// admissionWait returns how long until the window or its overflow, whichever is
// sooner, has room for cost. It reports false if the window is not blocking the
// request.
func (u *usage) admissionWait(cost int, priority Priority, now time.Time) (time.Duration, bool) {
	if u.allows(cost, priority, now) {
		return 0, false
	}
	wait, blocked := u.releaseWait(cost, now)
	if u.overflow != nil {
		if d, ok := u.overflow.admissionWait(cost, priority, now); ok && (!blocked || d < wait) {
			wait, blocked = d, true
		}
	}
	return wait, blocked
}

// releaseWait returns how long until enough of the window itself expires to fit
// cost. It reports false if cost fits already or never will.
func (u *usage) releaseWait(cost int, now time.Time) (time.Duration, bool) {
	needed := u.used() + cost - u.limit.Limit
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
			return s.Add(u.span()).Sub(now), true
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

// refillWait returns how long a bucket takes to gain the given tokens, rounded up
// to a whole nanosecond. Rounded down, a bucket that is a rounding error short of
// a token would have a wait of zero while it still blocks the request, and the
// scheduler would run pass after pass until the clock moved.
func refillWait(tokens float64, refill int, period time.Duration) time.Duration {
	return time.Duration(math.Ceil(tokens * period.Seconds() / float64(refill) * float64(time.Second)))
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
