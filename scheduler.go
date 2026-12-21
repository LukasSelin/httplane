package httplane

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sort"
	"sync"
	"time"
)

type result struct {
	response *http.Response
	err      error
}
type job struct {
	ctx        context.Context
	req        *http.Request
	hints      ScheduleHints
	sequence   uint64
	enqueuedAt time.Time
	result     chan result
	mu         sync.Mutex
	abandoned  bool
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
		buckets[i] = bucketState{config: b, tokens: float64(b.Capacity), updated: time.Now()}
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

	for {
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
		sort.SliceStable(queue, func(i, j int) bool { return beforeAt(queue[i], queue[j], now) })

		cooldown := c.cooldownUntil()
		for i := range windows {
			windows[i].expire(now)
		}
		for len(queue) > 0 && inFlight < c.maxInFlight && !now.Before(cooldown) && allowed(windows) && bucketsAllowed(buckets, now) {
			j := queue[0]
			if j.ctx.Err() != nil {
				queue = queue[1:]
				j.deliver(result{err: j.ctx.Err()})
				<-c.queuedSlots
				continue
			}
			c.lifecycleMu.Lock()
			if c.closing {
				c.lifecycleMu.Unlock()
				break
			}
			queue = queue[1:]
			for i := range windows {
				windows[i].starts = append(windows[i].starts, now)
			}
			consumeBuckets(buckets, now)
			<-c.queuedSlots
			inFlight++
			go func(j *job) {
				req := j.req.WithContext(j.ctx)
				resp, err := c.http.Do(req)
				if err == nil && resp != nil && resp.StatusCode == http.StatusTooManyRequests {
					if until, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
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
			if wait, ok := admissionWait(windows, buckets, c.cooldownUntil(), time.Now()); ok {
				timer = time.NewTimer(wait)
				tick = timer.C
			}
		}

		select {
		case j := <-c.requests:
			sequence++
			j.sequence = sequence
			j.enqueuedAt = time.Now()
			queue = append(queue, j)
		case <-tick:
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
	config  TokenBucket
	tokens  float64
	updated time.Time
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
func bucketsAllowed(bs []bucketState, now time.Time) bool {
	for i := range bs {
		bs[i].refill(now)
		if bs[i].tokens < 1 {
			return false
		}
	}
	return true
}
func consumeBuckets(bs []bucketState, now time.Time) {
	for i := range bs {
		bs[i].refill(now)
		bs[i].tokens--
	}
}
func admissionWait(ws []usage, bs []bucketState, cooldown, now time.Time) (time.Duration, bool) {
	var wait time.Duration
	blocked := false
	if cooldown.After(now) {
		wait = cooldown.Sub(now)
		blocked = true
	}
	if d, ok := waitDuration(ws, now); ok && (!blocked || d > wait) {
		wait = d
		blocked = true
	}
	for i := range bs {
		bs[i].refill(now)
		if bs[i].tokens < 1 {
			d := time.Duration((1 - bs[i].tokens) * bs[i].config.Period.Seconds() / float64(bs[i].config.Refill) * float64(time.Second))
			if !blocked || d > wait {
				wait = d
				blocked = true
			}
		}
	}
	return wait, blocked
}
func retryAfter(value string, now time.Time) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	if seconds, err := time.ParseDuration(value + "s"); err == nil && seconds >= 0 {
		return now.Add(seconds), true
	}
	t, err := http.ParseTime(value)
	if err != nil || !t.After(now) {
		return time.Time{}, false
	}
	return t, true
}

func before(a, b *job) bool {
	return beforeAt(a, b, time.Time{})
}

func beforeAt(a, b *job, now time.Time) bool {
	pa, pb := int(a.hints.Priority), int(b.hints.Priority)
	if !now.IsZero() {
		// Promote one priority level every 30 seconds in queue to prevent starvation.
		if !a.enqueuedAt.IsZero() {
			pa += int(now.Sub(a.enqueuedAt) / (30 * time.Second))
		}
		if !b.enqueuedAt.IsZero() {
			pb += int(now.Sub(b.enqueuedAt) / (30 * time.Second))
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
		i++
	}
	if i > 0 {
		u.starts = append(u.starts[:0], u.starts[i:]...)
	}
}

func allowed(windows []usage) bool {
	for _, u := range windows {
		if len(u.starts) >= u.limit.Limit {
			return false
		}
	}
	return true
}

func waitDuration(windows []usage, now time.Time) (time.Duration, bool) {
	var wait time.Duration
	blocked := false
	for _, u := range windows {
		if len(u.starts) < u.limit.Limit {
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
