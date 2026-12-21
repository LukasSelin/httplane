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

// schedule owns all queue and quota state. Request execution happens concurrently
// after its start has been admitted by every configured window.
func (c *Client) schedule(limits []RateLimit, configs []TokenBucket) {
	defer close(c.done)
	queue := make([]*job, 0)
	windows := make([]usage, len(limits))
	buckets := make([]bucketState, len(configs))
	for i, l := range limits {
		windows[i].limit = l
	}
	for i, b := range configs {
		now := time.Now()
		state := bucketState{config: b, tokens: float64(b.Capacity), updated: now}
		if b.Burst != nil {
			state.burstTokens = float64(b.Burst.Capacity)
			state.burstUpdated = now
		}
		buckets[i] = state
	}
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	var sequence uint64
	inFlight := 0
	var tick <-chan time.Time
	enqueue := func(j *job) {
		sequence++
		j.sequence = sequence
		j.enqueuedAt = time.Now()
		queue = append(queue, j)
		if c.metrics != nil {
			c.metrics.mu.Lock()
			if len(queue) > c.metrics.queueHighWater {
				c.metrics.queueHighWater = len(queue)
			}
			c.metrics.mu.Unlock()
		}
	}

	for {
		var passStarted time.Time
		if c.metrics != nil {
			passStarted = time.Now()
		}
		var passScanned, passAdmissions uint64
		var passLatencies []time.Duration
		select {
		case <-c.closeSignal:
			for _, j := range queue {
				j.deliver(result{err: ErrClientClosed})
				<-c.queuedSlots
			}
			return
		default:
		}

		// Drop canceled work before ordering it.
		kept := queue[:0]
		for _, j := range queue {
			if j.ctx.Err() == nil {
				kept = append(kept, j)
			} else {
				j.deliver(result{err: j.ctx.Err()})
				<-c.queuedSlots
			}
		}
		queue = kept
		now := time.Now()
		// Submission sequence is the final tie-breaker, so every production job
		// has a deterministic position without the extra work of a stable sort.
		sort.Slice(queue, func(i, j int) bool { return beforeAt(queue[i], queue[j], now, c.priorityAging) })

		cooldown := c.cooldownUntil()
		for i := range windows {
			windows[i].expire(now)
		}
		for len(queue) > 0 && inFlight < c.maxInFlight && !now.Before(cooldown) {
			idx := -1
			for i, candidate := range queue {
				if c.metrics != nil {
					passScanned++
				}
				if allowedCost(windows, candidate.hints.EstimatedCost) && bucketsAllowedCost(buckets, candidate.hints.EstimatedCost, candidate.hints.Priority, now) {
					idx = i
					break
				}
			}
			if idx < 0 {
				break
			}
			j := queue[idx]
			if j.ctx.Err() != nil {
				queue = append(queue[:idx], queue[idx+1:]...)
				j.deliver(result{err: j.ctx.Err()})
				<-c.queuedSlots
				continue
			}
			c.lifecycleMu.Lock()
			if c.closing {
				c.lifecycleMu.Unlock()
				break
			}
			queue = append(queue[:idx], queue[idx+1:]...)
			for i := range windows {
				windows[i].starts = append(windows[i].starts, now)
				windows[i].costs = append(windows[i].costs, j.hints.EstimatedCost)
				windows[i].total += j.hints.EstimatedCost
			}
			consumeBucketsCost(buckets, now, j.hints.EstimatedCost, j.hints.Priority)
			<-c.queuedSlots
			inFlight++
			if c.metrics != nil {
				passAdmissions++
				if !j.submittedAt.IsZero() {
					passLatencies = append(passLatencies, time.Since(j.submittedAt))
				}
			}
			go func(j *job) {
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
			}(j)
			c.lifecycleMu.Unlock()
		}

		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		tick = nil
		if len(queue) > 0 {
			if wait, ok := queueAdmissionWait(queue, windows, buckets, c.cooldownUntil(), time.Now()); ok {
				timer = time.NewTimer(wait)
				tick = timer.C
			}
		}
		if c.metrics != nil {
			c.metrics.recordPass(time.Since(passStarted), passScanned, passAdmissions, passLatencies, len(queue))
		}

		select {
		case j := <-c.requests:
			enqueue(j)
			// Collect senders that are already waiting before starting another
			// full queue sort. This amortizes ordering work during bursts while
			// keeping the drain nonblocking for request-start responsiveness.
		drainArrivals:
			for {
				select {
				case queued := <-c.requests:
					enqueue(queued)
				default:
					break drainArrivals
				}
			}
		case <-tick:
		case <-c.cooldownChanged:
		case <-c.finished:
			inFlight--
		case <-c.closeSignal:
			for _, j := range queue {
				j.deliver(result{err: ErrClientClosed})
				<-c.queuedSlots
			}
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
func consumeBucketsCost(bs []bucketState, now time.Time, cost int, priority Priority) {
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
	for _, u := range ws {
		total := u.total
		if len(u.costs) == 0 {
			total = len(u.starts)
		}
		if total+cost > u.limit.Limit {
			needed := total + cost - u.limit.Limit
			released := 0
			for i, s := range u.starts {
				entryCost := 1
				if i < len(u.costs) {
					entryCost = u.costs[i]
				}
				released += entryCost
				if released >= needed {
					d := s.Add(u.limit.Window).Sub(now)
					if !blocked || d > wait {
						wait, blocked = d, true
					}
					break
				}
			}
		}
	}
	for i := range bs {
		bs[i].refill(now)
		bs[i].refillBurst(now)
		b := &bs[i]
		if b.tokens < float64(cost) {
			if b.config.Burst != nil && b.burstTokens >= float64(cost) && (priority >= b.config.Burst.ReserveBelow || b.burstTokens >= float64(b.config.Burst.Capacity)) {
				// The burst pool covers this request, so this bucket is not
				// what it is waiting on. Reporting it as blocked with a zero
				// wait would re-arm the timer immediately on every pass.
				continue
			}
			d := time.Duration((float64(cost) - b.tokens) * b.config.Period.Seconds() / float64(b.config.Refill) * float64(time.Second))
			if b.config.Burst != nil && priority < b.config.Burst.ReserveBelow && b.burstTokens < float64(b.config.Burst.Capacity) {
				p := b.config.Burst
				full := time.Duration((float64(p.Capacity) - b.burstTokens) * p.Period.Seconds() / float64(p.Refill) * float64(time.Second))
				if full < d {
					d = full
				}
			}
			if !blocked || d > wait {
				wait, blocked = d, true
			}
		}
	}
	return wait, blocked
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
