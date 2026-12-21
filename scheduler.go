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
	ctx       context.Context
	req       *http.Request
	hints     ScheduleHints
	sequence  uint64
	result    chan result
	mu        sync.Mutex
	abandoned bool
}

func (j *job) abandon() {
	j.mu.Lock()
	j.abandoned = true
	select {
	case r := <-j.result:
		if r.response != nil && r.response.Body != nil {
			_ = r.response.Body.Close()
		}
	default:
	}
	j.mu.Unlock()
}

func (j *job) deliver(r result) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.abandoned {
		if r.response != nil && r.response.Body != nil {
			_ = r.response.Body.Close()
		}
		return
	}
	j.result <- r
}

type usage struct {
	limit  RateLimit
	starts []time.Time
}

// schedule owns all queue and quota state. Request execution happens concurrently
// after its start has been admitted by every configured window.
func (c *Client) schedule(limits []RateLimit) {
	defer close(c.done)
	queue := make([]*job, 0)
	windows := make([]usage, len(limits))
	for i, l := range limits {
		windows[i].limit = l
	}
	var timer *time.Timer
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
		sort.SliceStable(queue, func(i, j int) bool { return before(queue[i], queue[j]) })

		now := time.Now()
		for i := range windows {
			windows[i].expire(now)
		}
		for len(queue) > 0 && inFlight < c.maxInFlight && allowed(windows) {
			j := queue[0]
			queue = queue[1:]
			if j.ctx.Err() != nil {
				j.deliver(result{err: j.ctx.Err()})
				<-c.queuedSlots
				continue
			}
			for i := range windows {
				windows[i].starts = append(windows[i].starts, now)
			}
			<-c.queuedSlots
			inFlight++
			go func(j *job) {
				req := j.req
				if req.Context() != j.ctx {
					req = req.Clone(j.ctx)
				}
				resp, err := c.http.Do(req)
				if err != nil && resp != nil {
					if closeErr := resp.Body.Close(); closeErr != nil {
						err = errors.Join(err, closeErr)
					}
					resp = nil
				}
				j.deliver(result{resp, err})
				c.finished <- struct{}{}
			}(j)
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
		if len(queue) > 0 && len(windows) > 0 {
			if wait, ok := waitDuration(windows, time.Now()); ok {
				timer = time.NewTimer(wait)
				tick = timer.C
			}
		}

		select {
		case j := <-c.requests:
			sequence++
			j.sequence = sequence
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

func before(a, b *job) bool {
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
