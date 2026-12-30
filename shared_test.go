package httplane

import (
	"context"
	"errors"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// sharer is a client with a shared quota, and what its callback was told.
type sharer struct {
	*Client
	changes chan error
}

// newSharer returns a client that may send limit requests an hour and tries again
// 20 ms after a failure. It waits long for the lock, so that a slow machine does
// not look like a failure.
func newSharer(t *testing.T, path string, limit int, hooks ...func(*sharedQuota)) sharer {
	t.Helper()
	s := sharer{changes: make(chan error, 100)}
	s.Client = newTestClient(t,
		WithRateLimit("hour", limit, time.Hour),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return responseFor(req, "ok"), nil
		})}),
		WithSharedQuota(path, func(err error) { s.changes <- err }),
		withSharedHook(func(q *sharedQuota) {
			q.retry, q.lockWait = 20*time.Millisecond, 10*time.Second
			for _, hook := range hooks {
				hook(q)
			}
		}),
	)
	t.Cleanup(s.Close)
	return s
}

// try sends one request and reports whether it was admitted within the time.
func (s sharer) try(t *testing.T, within time.Duration) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.Do(ctx, req)
	if errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if err != nil {
		t.Fatalf("Do error = %v", err)
	}
	_ = resp.Body.Close()
	return true
}

func (s sharer) mustSend(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		if !s.try(t, 10*time.Second) {
			t.Fatalf("request %d of %d was not admitted", i+1, n)
		}
	}
}

func (s sharer) mustBlock(t *testing.T) {
	t.Helper()
	if s.try(t, 100*time.Millisecond) {
		t.Fatal("a request over the limit was admitted")
	}
}

func (s sharer) wantChange(t *testing.T, want func(error) bool) {
	t.Helper()
	select {
	case err := <-s.changes:
		if !want(err) {
			t.Fatalf("callback was told %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("callback was not told")
	}
}

func works(err error) bool { return err == nil }

func is(target error) func(error) bool {
	return func(err error) bool { return errors.Is(err, target) }
}

func (s sharer) wantNoChange(t *testing.T) {
	t.Helper()
	select {
	case err := <-s.changes:
		t.Fatalf("callback was told %v", err)
	default:
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func writeFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func remove(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

func TestSharedQuotaRejectsWhatItCannotDo(t *testing.T) {
	for name, options := range map[string][]Option{
		"no path":      {WithSharedQuota("", nil)},
		"token bucket": {WithSharedQuota("quota", nil), WithTokenBucket("api", TokenBucket{Capacity: 1, Refill: 1, Period: time.Second})},
	} {
		if client, err := NewClient(options...); client != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: NewClient = (%v, %v), want ErrInvalidConfig", name, client, err)
		}
	}
}

func TestSharedQuotaAppliesEachClientsLimitsToAll(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	small, large := newSharer(t, path, 3), newSharer(t, path, 5)
	large.mustSend(t, 2)
	small.mustSend(t, 1)
	small.mustBlock(t)
	large.mustSend(t, 2)
	large.mustBlock(t)
	small.wantNoChange(t)
	large.wantNoChange(t)
}

// sharedFailure breaks the quota file for a client, and mends it.
type sharedFailure struct {
	want       error // What the callback is told. Nil for any error.
	hook       func(*sharedQuota)
	breaks     func(t *testing.T, path string)
	mends      func(t *testing.T, path string)
	mendsAlone bool
}

// Each way in which sharing can fail: the client goes on with what it knows, says
// so, and shares again once it can, including what it sent meanwhile.
func TestSharedQuotaFailures(t *testing.T) {
	for name := range sharedFailures() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sharedFailures()[name].run(t)
		})
	}
}

func sharedFailures() map[string]sharedFailure {
	var failing atomic.Bool
	set := func(to bool) func(*testing.T, string) {
		return func(*testing.T, string) { failing.Store(to) }
	}
	var unlock func()
	var whole []byte
	return map[string]sharedFailure{
		"cannot open": {
			breaks: func(t *testing.T, path string) {
				whole = readFile(t, path)
				remove(t, path)
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			},
			mends: func(t *testing.T, path string) {
				locked(t, path, func() { remove(t, path); writeFile(t, path, whole) })
			},
		},
		"cannot lock": {
			breaks: func(t *testing.T, path string) {
				remove(t, path+".lock")
				if err := os.Mkdir(path+".lock", 0o700); err != nil {
					t.Fatal(err)
				}
			},
			mends: func(t *testing.T, path string) { remove(t, path+".lock") },
		},
		"lock is not released": {
			want: errSharedBusy,
			hook: func(q *sharedQuota) { q.lockWait = 50 * time.Millisecond },
			breaks: func(t *testing.T, path string) {
				var err error
				if unlock, err = lockShared(path + ".lock"); err != nil {
					t.Fatal(err)
				}
			},
			mends: func(*testing.T, string) { unlock() },
		},
		"cannot read": {
			want: fs.ErrPermission,
			hook: func(q *sharedQuota) {
				q.readAt = func(f *os.File, b []byte, offset int64) (int, error) {
					if failing.Load() {
						return 0, fs.ErrPermission
					}
					return readSharedAt(f, b, offset)
				}
			},
			breaks: set(true), mends: set(false),
		},
		"disk is read-only": {
			want: fs.ErrPermission,
			hook: func(q *sharedQuota) {
				q.writeAt = func(f *os.File, b []byte, offset int64) error {
					if failing.Load() {
						return fs.ErrPermission
					}
					return writeSharedAt(f, b, offset)
				}
			},
			breaks: set(true), mends: set(false),
		},
		"disk is full": {
			want: errDiskFull,
			hook: func(q *sharedQuota) {
				q.writeAt = func(f *os.File, b []byte, offset int64) error {
					if failing.Load() {
						_ = writeSharedAt(f, b[:len(b)/2], offset)
						return errDiskFull
					}
					return writeSharedAt(f, b, offset)
				}
			},
			breaks: set(true), mends: set(false),
		},
		"another file": {
			want: errSharedForeign,
			breaks: func(t *testing.T, path string) {
				whole = readFile(t, path)
				writeFile(t, path, []byte(strings.Repeat("precious\n", 20)))
			},
			mends: func(t *testing.T, path string) {
				if got := string(readFile(t, path)); got != strings.Repeat("precious\n", 20) {
					t.Errorf("the other file was changed to %q", got)
				}
				locked(t, path, func() { writeFile(t, path, whole) })
			},
		},
		"unknown version": {
			want: errSharedVersion,
			breaks: func(t *testing.T, path string) {
				whole = readFile(t, path)
				changed := append([]byte(nil), whole...)
				changed[8] = 2
				writeFile(t, path, changed)
			},
			mends: func(t *testing.T, path string) {
				if got := readFile(t, path); got[8] != 2 || len(got) != len(whole) {
					t.Error("the file of the other version was changed")
				}
				locked(t, path, func() { writeFile(t, path, whole) })
			},
		},
		"damaged header": {want: errSharedDamaged, mendsAlone: true, breaks: flipBit(20)},
		"damaged record": {want: errSharedDamaged, mendsAlone: true, breaks: func(t *testing.T, path string) {
			// Clients read only what is new, so this has to be new.
			writeFile(t, path, append(readFile(t, path), "not a real record"[:sharedRecordSize]...))
		}},
		"emptied": {want: errSharedDamaged, mendsAlone: true, breaks: func(t *testing.T, path string) { writeFile(t, path, nil) }},
		"cut short": {want: errSharedDamaged, mendsAlone: true, breaks: func(t *testing.T, path string) {
			writeFile(t, path, readFile(t, path)[:sharedHeaderSize+sharedRecordSize])
		}},
		"blank": {want: errSharedDamaged, mendsAlone: true, breaks: func(t *testing.T, path string) {
			writeFile(t, path, make([]byte, 500))
		}},
		"deleted": {want: errSharedLost, mendsAlone: true, breaks: remove},
	}
}

var errDiskFull = errors.New("no space left on device")

// locked runs f as a client would change the file, while no other does.
func locked(t *testing.T, path string, f func()) {
	t.Helper()
	for {
		unlock, err := lockShared(path + ".lock")
		if err == nil {
			f()
			unlock()
			return
		}
		if !errors.Is(err, errSharedBusy) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
}

func flipBit(offset int) func(*testing.T, string) {
	return func(t *testing.T, path string) {
		b := readFile(t, path)
		b[offset] ^= 0x10
		writeFile(t, path, b)
	}
}

func (f sharedFailure) run(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	var hooks []func(*sharedQuota)
	if f.hook != nil {
		hooks = append(hooks, f.hook)
	}
	client, other := newSharer(t, path, 6, hooks...), newSharer(t, path, 6)
	other.mustSend(t, 1)
	client.mustSend(t, 1)
	client.wantNoChange(t)

	f.breaks(t, path)
	start := time.Now()
	client.mustSend(t, 2)
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("two requests took %v while the file failed", took)
	}
	client.wantChange(t, func(err error) bool {
		return err != nil && (f.want == nil || errors.Is(err, f.want)) && strings.Contains(err.Error(), path)
	})
	if !f.mendsAlone {
		client.mustSend(t, 2)
		client.mustBlock(t) // 5 of its own, and the 1 of the other that it knew of.
		client.wantNoChange(t)
		f.mends(t, path)
	}
	// It shares again without being asked for a request.
	client.wantChange(t, works)
	if f.mendsAlone {
		client.mustSend(t, 2)
	}
	// What it sent on its own counts for others, also for one that is new.
	newSharer(t, path, 6).mustBlock(t)
	client.mustBlock(t)
	client.wantNoChange(t)
}

// A client that reads a damaged file for the first time keeps what is whole.
func TestSharedQuotaNewClientOnDamagedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	first := newSharer(t, path, 4)
	first.mustSend(t, 3)
	first.Close()
	flipBit(sharedHeaderSize+3)(t, path)
	client := newSharer(t, path, 4)
	client.mustSend(t, 2)
	client.mustBlock(t)
	client.wantChange(t, is(errSharedDamaged))
	client.wantChange(t, works)
	client.wantNoChange(t)
}

// A folder that is not there yet fails from the first request on.
func TestSharedQuotaStartsWithoutFolder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume", "quota")
	client := newSharer(t, path, 3)
	client.mustSend(t, 2)
	client.wantChange(t, is(fs.ErrNotExist))
	if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	client.wantChange(t, works)
	other := newSharer(t, path, 3)
	other.mustSend(t, 1)
	other.mustBlock(t)
	client.mustBlock(t)
}

// Part of a record is what a client leaves that dies while it writes. It had not
// sent the request, so nothing is lost and there is nothing to report.
func TestSharedQuotaDropsPartOfRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	client := newSharer(t, path, 3)
	client.mustSend(t, 2)
	writeFile(t, path, append(readFile(t, path), 1, 2, 3, 4, 5))
	client.mustSend(t, 1)
	client.mustBlock(t)
	client.wantNoChange(t)
	if size := len(readFile(t, path)); size != sharedHeaderSize+3*sharedRecordSize {
		t.Errorf("file has %d bytes, want 3 records", size)
	}
}

// A closing client that waits for the lock must not report it, or be held up.
func TestSharedQuotaCloseWhileLocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	unlock, err := lockShared(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	client := newSharer(t, path, 3, func(q *sharedQuota) { q.lockWait = time.Minute })
	done := make(chan bool)
	go func() { done <- client.try(t, 200*time.Millisecond) }()
	if <-done {
		t.Fatal("request was admitted while the client waited for the lock")
	}
	start := time.Now()
	client.Close()
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Close took %v", took)
	}
	client.wantNoChange(t)
}

// Containers often run as different users, so what one creates the other must be
// able to write, if the folder is for both.
func TestSharedQuotaFilesFollowFolderPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("files have no permission bits on Windows")
	}
	for folder, want := range map[fs.FileMode]fs.FileMode{0o700: 0o600, 0o770: 0o660, 0o777: 0o666} {
		path := filepath.Join(t.TempDir(), "quota")
		if err := os.Chmod(filepath.Dir(path), folder); err != nil {
			t.Fatal(err)
		}
		newSharer(t, path, 1).mustSend(t, 1)
		for _, name := range []string{path, path + ".lock"} {
			info, err := os.Stat(name)
			if err != nil {
				t.Fatal(err)
			}
			if got := info.Mode().Perm(); got != want {
				t.Errorf("%s has permissions %o in a folder with %o, want %o", filepath.Base(name), got, folder, want)
			}
		}
	}
}

func TestSharedQuotaSharesPause(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	client, other := newSharer(t, path, 9), newSharer(t, path, 9)
	client.mustSend(t, 1)
	other.Pause(400 * time.Millisecond)
	other.Close() // As a short-lived program would.
	start := time.Now()
	client.mustSend(t, 1)
	if waited := time.Since(start); waited < 300*time.Millisecond {
		t.Errorf("request waited %v, want the rest of the 400ms pause", waited)
	}
}

func TestSharedQuotaSharesRetryAfter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	other := newSharer(t, path, 9)
	refused := newTestClient(t, WithSharedQuota(path, nil),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			resp := responseFor(req, "")
			resp.StatusCode, resp.Header = http.StatusTooManyRequests, http.Header{"Retry-After": {"1"}}
			return resp, nil
		})}))
	sharer{Client: refused}.mustSend(t, 1)
	refused.Close() // The cooldown must be in the file before Do returns.
	other.mustBlock(t)
	other.mustSend(t, 1)
}

func TestCompactRecords(t *testing.T) {
	const hour = int64(time.Hour)
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{0, 10, keepSharedRecords, 100_000} {
		now := 100 * 24 * hour
		horizon := 24 * hour
		records := make([]sharedRecord, n)
		var want [5]uint64
		at := now - horizon + 1
		for i := range records {
			at += rng.Int64N(horizon / int64(n))
			records[i] = sharedRecord{at: at, cost: uint32(1 + rng.IntN(3)), priority: Priority(rng.IntN(5))}
			want[records[i].priority] += uint64(records[i].cost)
		}
		expired := sharedRecord{at: now - horizon, cost: 1}
		got := compactRecords(append([]sharedRecord{expired}, records...), now, horizon)
		if len(got) > keepSharedRecords {
			t.Errorf("%d records became %d, want at most %d", n, len(got), keepSharedRecords)
		}
		if n <= keepSharedRecords && len(got) != n {
			t.Errorf("%d records became %d, want all of them", n, len(got))
		}
		var sum [5]uint64
		for i, r := range got {
			sum[r.priority] += uint64(r.cost)
			if i > 0 && r.at < got[i-1].at {
				t.Fatalf("records are out of order at %d", i)
			}
		}
		if sum != want {
			t.Errorf("%d records cost %v after merging, want %v", n, sum, want)
		}
		checkNeverEarlier(t, records, got)
	}
}

// checkNeverEarlier checks that at no time less is counted than was sent, looking
// back from the end.
func checkNeverEarlier(t *testing.T, sent, merged []sharedRecord) {
	t.Helper()
	var sentCost, mergedCost uint64
	j := len(merged) - 1
	for i := len(sent) - 1; i >= 0; i-- {
		sentCost += uint64(sent[i].cost)
		for ; j >= 0 && merged[j].at >= sent[i].at; j-- {
			mergedCost += uint64(merged[j].cost)
		}
		if mergedCost < sentCost {
			t.Fatalf("since %d, %d was sent and %d is counted", sent[i].at, sentCost, mergedCost)
		}
	}
}
