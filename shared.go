package httplane

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"sort"
	"sync"
	"time"
)

const (
	// sharedLockWait is how long a client tries to get the lock before it goes on
	// with its own count. The lock is normally held for some tens of microseconds.
	sharedLockWait = time.Second
	// sharedRetryLockWait is the same for a client that is not sharing already.
	sharedRetryLockWait = 100 * time.Millisecond
	// sharedRetry is how long after a failure a client tries to share again.
	sharedRetry = 5 * time.Second
	// sharedClockSlack is how far the clock may be behind the file before it counts
	// as set back.
	sharedClockSlack = time.Second
)

var (
	errSharedBusy    = errors.New("locked by another client")
	errSharedStopped = errors.New("client is closing")
)

// WithSharedQuota makes this client count its requests together with every other
// client that has the same path, in this process or in others on this machine.
// Each keeps to its own limits, but applies them to what all of them sent. A
// cooldown from Retry-After or Pause holds back all of them too.
//
// Use one path for each quota of the API. The folder must exist, and every process
// must be able to write in it, because the client also keeps a lock file, path
// with ".lock" added, and now and then a temporary one, with ".tmp". It must be on
// a local disk: network file systems are not supported.
//
// Sharing never fails a request. If the file cannot be used, the client goes on
// with its own count, on top of what it knows of the others', and tries again
// every 5 seconds. Then other clients do not see its requests, so the limits can
// be exceeded. onChange tells the program: it is called with an error when that
// happens, or when the count of the others was lost, and with nil when sharing
// works again. It is not called while sharing simply works. Calls come one at a
// time, on a goroutine of their own. It may be nil, but then nothing shows that
// the client is on its own.
//
// NewClient returns ErrInvalidConfig if path is empty, or if there is a token
// bucket as well: how full a bucket is depends on everything since it was last
// full, and the file does not go back that far. Use WithRateLimit or
// WithWindowLimit.
func WithSharedQuota(path string, onChange func(error)) Option {
	return func(cfg *clientConfig) { cfg.shared = &sharedConfig{path: path, onChange: onChange} }
}

type sharedConfig struct {
	path     string
	onChange func(error)
}

func (cfg *clientConfig) validateShared() error {
	switch {
	case cfg.shared == nil:
		return nil
	case cfg.shared.path == "":
		return fmt.Errorf("%w: a shared quota needs a path", ErrInvalidConfig)
	case len(cfg.buckets) > 0:
		return fmt.Errorf("%w: token bucket %q cannot be shared, use a rate limit or window limit with a shared quota", ErrInvalidConfig, cfg.buckets[0].Name)
	}
	return nil
}

// withSharedHook changes the internals of the shared quota before use, for tests.
func withSharedHook(f func(*sharedQuota)) Option {
	return func(cfg *clientConfig) { cfg.sharedHook = f }
}

// sharedQuota is one client's side of a quota file. In memory all times are local
// ones with a monotonic reading; only the file has wall-clock times. They are
// converted at each load, so a step of the clock changes nothing in memory.
//
// Everything below turn is used only by the goroutine that holds turn. That is a
// channel and not a mutex because its holder may sleep while it waits for the file
// lock, and inside a synctest bubble time would stand still if others waited for
// a mutex meanwhile.
type sharedQuota struct {
	path    string
	horizon time.Duration
	epoch   time.Time             // What the times in unsaved count from.
	raise   func(until time.Time) // Tells the client of a cooldown.
	notify  sharedNotifier

	// These differ only in tests.
	wall     func(time.Time) int64
	readAt   func(*os.File, []byte, int64) (int, error)
	writeAt  func(*os.File, []byte, int64) error
	lockWait time.Duration
	retry    time.Duration

	turn chan struct{}

	header  sharedHeader
	records []sharedRecord // What is in the file, as of the last load.
	known   bool           // Whether the file certainly began with these records then.
	rebuild bool           // Whether the scheduler has to start over with records.
	applied int            // How many of records the scheduler has counted, if not.

	unsaved  []sharedRecord // Sent while not sharing. Times count from epoch.
	cooldown time.Time      // One that is not in the file yet.

	failed  bool
	retryAt time.Time

	release func() // Releases the file lock.
	file    *os.File
	now     time.Time // When the file was loaded,
	wallNow int64     // and the same in the file's time.
}

func newSharedQuota(cfg *sharedConfig, limits []RateLimit, raise func(time.Time)) *sharedQuota {
	q := &sharedQuota{
		path: cfg.path, epoch: time.Now(), raise: raise,
		notify:   sharedNotifier{call: cfg.onChange},
		wall:     time.Time.UnixNano,
		readAt:   readSharedAt,
		writeAt:  writeSharedAt,
		lockWait: sharedLockWait, retry: sharedRetry,
		turn: make(chan struct{}, 1),
	}
	for _, l := range limits {
		span := l.Window + l.Guard
		if l.Overflow != nil {
			// Whether an old request was counted in the overflow depends on what
			// the window held at the time.
			span += l.Overflow.Window + l.Overflow.Guard
		}
		q.horizon = max(q.horizon, span)
	}
	return q
}

// open locks the file and loads what is new in it. It reports false if the client
// has to go on with its own count. The caller must hold turn, and call close if
// it returns true. A close of stop, which may be nil, ends the wait for the lock.
func (q *sharedQuota) open(stop <-chan struct{}) bool {
	if q.failed && time.Now().Before(q.retryAt) {
		return false
	}
	release, err := q.lock(stop)
	if errors.Is(err, errSharedStopped) {
		return false
	}
	if err != nil {
		q.fail(err)
		return false
	}
	q.release = release
	if err := q.load(); err != nil {
		q.close()
		q.fail(err)
		return false
	}
	if q.failed {
		q.failed = false
		q.notify.send(nil)
	}
	return true
}

func (q *sharedQuota) close() {
	q.closeFile()
	q.release()
	q.release = nil
}

func (q *sharedQuota) closeFile() {
	if q.file != nil {
		_ = q.file.Close()
		q.file = nil
	}
}

func (q *sharedQuota) fail(err error) {
	q.retryAt = time.Now().Add(q.retry)
	if !q.failed {
		q.failed = true
		q.notify.send(fmt.Errorf("httplane: shared quota %s: %w", q.path, err))
	}
}

// lock tries for the lock until it is free. It does not ask the system to wait,
// because that wait would have no end if the lock is never released.
func (q *sharedQuota) lock(stop <-chan struct{}) (func(), error) {
	wait := q.lockWait
	if q.failed {
		wait = min(wait, sharedRetryLockWait)
	}
	start := time.Now()
	for pause := 50 * time.Microsecond; ; pause = min(2*pause, 5*time.Millisecond) {
		release, err := lockShared(q.path + ".lock")
		if !errors.Is(err, errSharedBusy) {
			return release, err
		}
		select {
		case <-stop:
			return nil, errSharedStopped
		default:
		}
		if waited := time.Since(start); waited >= wait {
			return nil, fmt.Errorf("%w for %v", err, waited.Round(time.Millisecond))
		}
		// At random, so that clients that wait together do not collide again.
		time.Sleep(pause/2 + rand.N(pause))
	}
}

// load brings header and records up to date with the file, and the file up to
// date with what this client could not save before. The lock must be held.
func (q *sharedQuota) load() error {
	previous, previousWall := q.now, q.wallNow
	q.now = time.Now()
	q.wallNow = q.wall(q.now)

	rewrite, err := q.read()
	if err != nil {
		return err
	}
	// Every client takes the time while it holds the lock, so what is in the file
	// is in the future only if the clock was set back.
	latest := max(q.header.since, q.header.cooldownSet)
	if n := len(q.records); n > 0 {
		latest = max(latest, q.records[n-1].at)
	}
	if latest > q.wallNow {
		if latest-q.wallNow <= int64(sharedClockSlack) {
			q.wallNow = latest
		} else {
			// What the clock would show now if it had not been set back. Without an
			// earlier load to tell, the latest request counts as sent just now.
			if !previous.IsZero() {
				latest = max(latest, previousWall+int64(q.now.Sub(previous)))
			}
			q.shift(q.wallNow - latest)
			rewrite = true
		}
	}

	changed := q.header.horizon < int64(q.horizon)
	q.header.horizon = max(q.header.horizon, int64(q.horizon))
	if !q.cooldown.IsZero() {
		if end := q.wallNow + int64(q.cooldown.Sub(q.now)); end > q.wallNow && end > q.header.cooldownEnd {
			q.header.cooldownSet, q.header.cooldownEnd = q.wallNow, end
			changed = true
		}
	}
	switch {
	case rewrite || len(q.unsaved) > 0:
		all := q.records[:len(q.records):len(q.records)]
		for _, r := range q.unsaved {
			r.at += q.wallNow - int64(q.now.Sub(q.epoch))
			all = append(all, r)
		}
		sort.SliceStable(all, func(i, j int) bool { return all[i].at < all[j].at })
		q.rebuild = true
		err = q.replace(all)
	case changed:
		err = q.writeAt(q.file, q.header.encode(), 0)
	}
	if err != nil {
		q.known = false // The file may not have what header and records have.
		return err
	}
	q.unsaved, q.cooldown = nil, time.Time{}
	if q.header.cooldownEnd > q.wallNow {
		q.raise(q.local(q.header.cooldownEnd))
	}
	return nil
}

// local returns the local time for one in the file.
func (q *sharedQuota) local(at int64) time.Time { return q.now.Add(time.Duration(at - q.wallNow)) }

// shift moves all times in the file.
func (q *sharedQuota) shift(by int64) {
	q.header.since += by
	q.header.cooldownSet += by
	q.header.cooldownEnd += by
	for i := range q.records {
		q.records[i].at += by
	}
}

// read loads the header and the records that are new since the last load. It
// reports true if the file has to be written anew.
func (q *sharedQuota) read() (rewrite bool, err error) {
	q.file, err = os.OpenFile(q.path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		if q.header.generation != 0 { // It was there before.
			q.lost(errSharedLost)
			return true, nil
		}
		// What was sent before is not known. What this client sent since is, but
		// not what others did.
		q.header, q.records = sharedHeader{since: q.wallNow}, nil
		return true, nil
	}
	if err != nil {
		return false, err
	}
	info, err := q.file.Stat()
	if err != nil {
		return false, err
	}
	head := make([]byte, sharedHeaderSize)
	n, err := q.readAt(q.file, head, 0)
	if err != nil {
		return false, err
	}
	header, err := decodeSharedHeader(head[:n])
	if errors.Is(err, errSharedDamaged) {
		q.lost(err)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return q.readRecords(header, info.Size()-sharedHeaderSize)
}

func (q *sharedQuota) readRecords(header sharedHeader, size int64) (rewrite bool, err error) {
	same := q.known && header.generation == q.header.generation
	count := int(size / sharedRecordSize)
	if size > maxSharedRecords*sharedRecordSize || (same && count < len(q.records)) {
		q.lost(errSharedDamaged)
		return true, nil
	}
	have := q.records
	if !same {
		have = nil
	}
	intact := true
	if missing := count - len(have); missing > 0 {
		b := make([]byte, missing*sharedRecordSize)
		n, err := q.readAt(q.file, b, sharedHeaderSize+int64(len(have))*sharedRecordSize)
		if err != nil {
			return false, err
		}
		have, intact = decodeSharedRecords(have, b[:n])
		intact = intact && n == len(b)
	}
	q.header, q.records, q.known = header, have, true
	q.rebuild = q.rebuild || !same
	if !intact {
		q.lost(errSharedDamaged)
		return true, nil
	}
	// Part of a record is from a client that died while it wrote it, before it sent
	// the request.
	return size%sharedRecordSize != 0, nil
}

// lost keeps what this client knows of a file that is damaged or gone. Others may
// have sent more, so the count is complete only from now on.
func (q *sharedQuota) lost(err error) {
	q.header.since = q.wallNow
	if !q.failed {
		q.failed = true // Until open has written it anew.
		q.notify.send(fmt.Errorf("httplane: shared quota %s: %w", q.path, err))
	}
}

// replace writes a new file with the records that still count.
func (q *sharedQuota) replace(records []sharedRecord) error {
	q.closeFile()
	header := q.header
	header.generation = rand.Uint64()
	header.since = max(header.since, q.wallNow-header.horizon)
	records = compactRecords(records, q.wallNow, header.horizon)
	if err := q.replaceShared(encodeSharedRecords(header.encode(), records)); err != nil {
		return err
	}
	q.header, q.records, q.known = header, records, true
	return nil
}

// save records admitted requests before they are sent. If that fails, or if the
// file is not open, it keeps them for the next load.
func (q *sharedQuota) save(costs []sharedRecord) {
	if len(costs) == 0 {
		return
	}
	if q.release != nil {
		for i := range costs {
			costs[i].at = q.wallNow
		}
		err := q.append(costs)
		if err == nil {
			q.applied = len(q.records) // The scheduler has counted these itself.
			return
		}
		q.fail(err)
	}
	at := int64(time.Since(q.epoch))
	for _, r := range costs {
		r.at = at
		q.unsaved = append(q.unsaved, r)
	}
	if len(q.unsaved) > maxSharedRecords {
		q.unsaved = compactRecords(q.unsaved, at, int64(q.horizon))
	}
}

func (q *sharedQuota) append(records []sharedRecord) error {
	if len(q.records)+len(records) > maxSharedRecords {
		return q.replace(append(q.records[:len(q.records):len(q.records)], records...))
	}
	if q.file == nil {
		f, err := os.OpenFile(q.path, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		q.file = f
	}
	size := sharedHeaderSize + int64(len(q.records))*sharedRecordSize
	if err := q.writeAt(q.file, encodeSharedRecords(nil, records), size); err != nil {
		// Without this, what did get written would be counted twice later.
		_ = q.file.Truncate(size)
		return err
	}
	q.records = append(q.records, records...)
	return nil
}

// publishCooldown holds back every client until the given time.
func (c *Client) publishCooldown(until time.Time) {
	q := c.shared
	q.turn <- struct{}{}
	if until.After(q.cooldown) {
		q.cooldown = until
	}
	if q.open(nil) {
		q.close()
	}
	failed := q.failed
	<-q.turn
	if failed {
		c.signalCooldown() // So that the scheduler sets a timer to try again.
	}
}

// admitShared is admit for a client that shares its quota. It returns the time
// that the pass has to be judged by from then on.
func (s *scheduler) admitShared(now time.Time, pass *passStats) time.Time {
	q := s.client.shared
	q.turn <- struct{}{}
	// Others can only have added to the count, so a request that does not fit what
	// is known of it does not need the file to be told so.
	if s.canAdmit(now, pass) || (q.failed && !now.Before(q.retryAt)) {
		if q.open(s.client.closeSignal) {
			now = q.now
			s.applyShared()
		} else {
			now = time.Now()
		}
		s.admit(now, pass)
		s.counted = now
		records := make([]sharedRecord, len(s.admitted))
		for i, j := range s.admitted {
			records[i] = sharedRecord{
				cost:     uint32(min(uint64(j.hints.EstimatedCost), maxSharedCost)),
				priority: j.hints.Priority,
			}
		}
		q.save(records)
		if q.release != nil {
			q.close()
		}
	}
	s.retryAt = time.Time{}
	if q.failed {
		s.retryAt = q.retryAt
	}
	<-q.turn
	for i, j := range s.admitted {
		go s.client.execute(j)
		s.admitted[i] = nil
	}
	s.admitted = s.admitted[:0]
	return now
}

func (s *scheduler) canAdmit(now time.Time, pass *passStats) bool {
	c := s.client
	if len(s.queue) == 0 || s.inFlight >= c.maxInFlight || now.Before(c.cooldownUntil()) {
		return false
	}
	for i := range s.windows {
		s.windows[i].expire(now)
	}
	return s.nextEligible(now, pass) >= 0
}

// applyShared counts what is new in the file against this client's own limits.
func (s *scheduler) applyShared() {
	q := s.client.shared
	if q.rebuild {
		// An overflow counts as used up only at the time since when the file is
		// complete. If it covers the overflow's window, that has passed.
		s.windows = newWindows(s.limits, q.local(q.header.since))
		s.counted = time.Time{}
		q.rebuild, q.applied = false, 0
	}
	for _, r := range q.records[q.applied:] {
		at := q.local(r.at)
		if at.Before(s.counted) {
			at = s.counted // The two clocks differ a little. The windows need order.
		}
		s.counted = at
		for i := range s.windows {
			u := &s.windows[i]
			if u.overflow != nil {
				u.expire(at) // Which of the two it was counted in depends on this.
			} else if q.now.Sub(at) >= u.span() {
				continue
			}
			u.charge(at, int(r.cost), r.priority)
		}
	}
	q.applied = len(q.records)
}

// flushShared makes a last attempt to save what is not in the file yet.
func (s *scheduler) flushShared() {
	q := s.client.shared
	q.turn <- struct{}{}
	if len(q.unsaved) > 0 || !q.cooldown.IsZero() {
		q.retryAt = time.Time{}
		if q.open(nil) {
			q.close()
		}
	}
	<-q.turn
}

// sharedNotifier calls a function for each change, one at a time and in order,
// without holding up who reports it.
type sharedNotifier struct {
	call    func(error)
	mu      sync.Mutex
	pending []error
	running bool
}

func (n *sharedNotifier) send(err error) {
	if n.call == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.pending) >= 16 { // The function hangs. Keep the latest, which matter most.
		n.pending = n.pending[1:]
	}
	n.pending = append(n.pending, err)
	if !n.running {
		n.running = true
		go n.run()
	}
}

func (n *sharedNotifier) run() {
	for {
		n.mu.Lock()
		if len(n.pending) == 0 {
			n.running = false
			n.mu.Unlock()
			return
		}
		err := n.pending[0]
		n.pending = n.pending[1:]
		n.mu.Unlock()
		n.call(err)
	}
}
