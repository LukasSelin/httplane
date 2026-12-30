package httplane

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// sharedWorkerEnv makes the test binary act as another process: "role path url".
const sharedWorkerEnv = "HTTPLANE_TEST_SHARED_WORKER"

// startWorker starts the test binary in a role. It ends when it is killed, when
// the test ends, or when this process does, because that closes its input.
func startWorker(tb testing.TB, role, path, url string) (cmd *exec.Cmd, output *bufio.Reader) {
	tb.Helper()
	cmd = exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestSharedQuotaWorker$")
	cmd.Env = append(os.Environ(), sharedWorkerEnv+"="+strings.Join([]string{role, path, url}, "\n"))
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		tb.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		tb.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd, bufio.NewReader(stdout)
}

// The limits of the workers, and how many requests each has in flight at most.
const (
	workerBurst  = 3
	workerWindow = 50 * time.Millisecond
	workerTotal  = 90
	workerFlight = 4
)

// TestSharedQuotaWorker is what startWorker runs. On its own it does nothing.
func TestSharedQuotaWorker(t *testing.T) {
	role, rest, ok := strings.Cut(os.Getenv(sharedWorkerEnv), "\n")
	if !ok {
		t.Skip("only runs in a process of its own")
	}
	path, url, _ := strings.Cut(rest, "\n")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	report := func(err error) {
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", role, err)
		}
	}
	switch role {
	case "hold": // Takes the lock and keeps it.
		if _, err := lockShared(path + ".lock"); err != nil {
			t.Fatal(err)
		}
		fmt.Println("locked")
		<-ctx.Done()
	case "hammer": // Sends as fast as it can to a server that takes no time.
		client := instantClient(t, WithSharedQuota(path, report))
		fmt.Println("started")
		workUntil(ctx, t, client, "http://example.test", 1)
		client.Close()
	default:
		client := newTestClient(t, WithSharedQuota(path, report),
			WithRateLimit("burst", workerBurst, workerWindow),
			WithRateLimit("total", workerTotal, time.Hour),
			WithMaxInFlightRequests(workerFlight))
		workUntil(ctx, t, client, url+"/"+role, 2*workerFlight)
		client.Close()
	}
}

func workUntil(ctx context.Context, t *testing.T, client *Client, url string, callers int) {
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
				if err != nil {
					t.Error(err)
					return
				}
				resp, err := client.Do(ctx, req)
				if err != nil {
					if ctx.Err() == nil {
						t.Error(err)
					}
					return
				}
				_ = resp.Body.Close()
			}
		}()
	}
	wg.Wait()
}

// Four processes share a limit, and one is killed midway. What it had admitted but
// not sent yet stays counted; everything else is used, and nothing beyond it.
func TestSharedQuotaBetweenProcesses(t *testing.T) {
	var mu sync.Mutex
	var total int
	var first, last time.Time
	byWorker := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if last = time.Now(); total == 0 {
			first = last
		}
		total++
		byWorker[strings.Trim(r.URL.Path, "/")]++
	}))
	defer server.Close()
	// counts returns the requests of the worker to be killed, and of all of them.
	counts := func() (victim, all int) {
		mu.Lock()
		defer mu.Unlock()
		return byWorker["victim"], total
	}
	waitFor := func(what string, done func(victim, all int) bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); !done(counts()); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				victim, all := counts()
				t.Fatalf("%s did not happen; %d requests, %d of them by the victim", what, all, victim)
			}
		}
	}

	path := filepath.Join(t.TempDir(), "quota")
	victim, _ := startWorker(t, "victim", path, server.URL)
	waitFor("a request by the victim", func(victim, _ int) bool { return victim > 0 })
	for i := range 3 {
		startWorker(t, fmt.Sprintf("other%d", i), path, server.URL)
	}
	waitFor("a request by another", func(victim, all int) bool { return all > victim })
	if err := victim.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = victim.Wait()
	killedAt, atKill := counts()

	waitFor("use of the whole limit", func(_, all int) bool { return all >= workerTotal-workerFlight })
	time.Sleep(10 * workerWindow) // Anything more than the limit would come now.
	mu.Lock()
	defer mu.Unlock()
	t.Logf("%d requests in %v by %v; %d were sent when the victim was killed", total, last.Sub(first), byWorker, atKill)
	if total > workerTotal {
		t.Errorf("server got %d requests, want at most %d", total, workerTotal)
	}
	if byWorker["victim"] > killedAt+workerFlight {
		t.Errorf("victim sent %d requests, %d of them before it was killed", byWorker["victim"], killedAt)
	}
	if total-atKill < workerFlight {
		t.Errorf("%d requests came after the victim was killed, want the others to go on", total-atKill)
	}
	// The first request may have been slow to arrive, so leave some room.
	windows := (workerTotal-workerFlight)/workerBurst - 1
	if least := time.Duration(windows) * workerWindow / 2; last.Sub(first) < least {
		t.Errorf("the requests came within %v, want at least %v", last.Sub(first), least)
	}
}

// The system must release the lock of a process that dies while it has it.
func TestSharedQuotaLockOfKilledProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quota")
	holder, output := startWorker(t, "hold", path, "")
	if line, err := output.ReadString('\n'); err != nil || strings.TrimSpace(line) != "locked" {
		t.Fatalf("holder printed %q, error %v", line, err)
	}
	if _, err := lockShared(path + ".lock"); !errors.Is(err, errSharedBusy) {
		t.Fatalf("lock error = %v while another process has it, want errSharedBusy", err)
	}
	if err := holder.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = holder.Wait()
	client := newSharer(t, path, 1, func(q *sharedQuota) { q.lockWait = 10 * time.Second })
	client.mustSend(t, 1)
	client.wantNoChange(t)
}

// instantClient has a server that takes no time and limits that never block. They
// look back an hour, so the file fills up and is compacted as it would be.
func instantClient(tb testing.TB, options ...Option) *Client {
	return newTestClient(tb, append([]Option{
		WithRateLimit("hour", 1<<30, time.Hour),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return responseFor(req, "ok"), nil
		})}),
	}, options...)...)
}

// BenchmarkSharedQuota measures one request at a time with a server that takes no
// time, so the difference to "not shared" is what sharing adds. The other processes
// do the same without a pause, which is far more contention than a rate limit
// allows.
func BenchmarkSharedQuota(b *testing.B) {
	run := func(b *testing.B, client *Client) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test", nil)
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			resp, err := client.Do(context.Background(), req)
			if err != nil {
				b.Fatal(err)
			}
			_ = resp.Body.Close()
		}
		b.StopTimer()
		client.Close()
	}
	b.Run("not shared", func(b *testing.B) { run(b, instantClient(b)) })
	for _, others := range []int{0, 1, 3} {
		b.Run(fmt.Sprintf("other processes=%d", others), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "quota")
			for range others {
				_, output := startWorker(b, "hammer", path, "")
				if _, err := output.ReadString('\n'); err != nil {
					b.Fatal(err)
				}
			}
			var written int64
			client := instantClient(b,
				WithSharedQuota(path, func(err error) { b.Errorf("sharing: %v", err) }),
				withSharedHook(func(q *sharedQuota) {
					q.writeAt = func(f *os.File, content []byte, offset int64) error {
						written += int64(len(content))
						return writeSharedAt(f, content, offset)
					}
				}))
			run(b, client)
			b.ReportMetric(float64(written)/float64(b.N), "written-B/op")
		})
	}
}
