// Package fallbacktest holds the fallback-store end-to-end scenarios, run
// against a real pushq server (PUSHQ_BIN) by the core module's tests with a
// DirectoryStore and by the test-only module internal/e2es3 with an S3
// store. Test code only: nothing outside tests imports it.
package fallbacktest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pushq "github.com/blissfulrays/pushq/sdks/go"
)

// StartPushq runs `pushq dev --memory` on a free port and returns its URL.
// It skips the test when PUSHQ_BIN is not set.
func StartPushq(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("PUSHQ_BIN")
	if bin == "" {
		t.Skip("PUSHQ_BIN not set")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(bin, "dev", "--listen", addr, "--memory")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	base := "http://" + addr
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return base
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("pushq did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// StoreFactory prepares an empty store location for one test and returns a
// function that opens a store on it; each call may return a new instance
// over the same records (as separate processes would have).
type StoreFactory func(t *testing.T) (open func() pushq.Store)

const (
	modeDown     = iota // answer 503
	modeUp              // forward
	modeLoseResp        // forward, but answer 502 to creates
)

// proxy sits between the client and pushq.
type proxy struct {
	mode atomic.Int32
	url  string
}

func newProxy(t *testing.T, base string) *proxy {
	backend, _ := url.Parse(base)
	rp := httputil.NewSingleHostReverseProxy(backend)
	p := &proxy{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch p.mode.Load() {
		case modeDown:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case modeLoseResp:
			if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/tasks") {
				body, _ := io.ReadAll(r.Body)
				req, _ := http.NewRequest(r.Method, base+r.URL.RequestURI(), bytes.NewReader(body))
				req.Header = r.Header.Clone()
				if resp, err := http.DefaultClient.Do(req); err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	p.url = srv.URL
	return p
}

var tinyRetry = pushq.WithRetry(pushq.RetryConfig{MaxElapsed: 50 * time.Millisecond, InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})

// deliveries counts OnDelivered calls per task id.
type deliveries struct {
	mu      sync.Mutex
	fresh   map[string]int
	existed map[string]int
}

func (d *deliveries) cfg(st pushq.Store) pushq.FallbackConfig {
	d.mu.Lock()
	if d.fresh == nil {
		d.fresh, d.existed = map[string]int{}, map[string]int{}
	}
	d.mu.Unlock()
	return pushq.FallbackConfig{Store: st, DisableAutoFlush: true,
		OnDelivered: func(info pushq.FallbackInfo, _ *pushq.Task, existed bool) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if existed {
				d.existed[info.TaskID]++
			} else {
				d.fresh[info.TaskID]++
			}
		}}
}

// newTask is a task that won't be dispatched during the test.
func newTask() pushq.TaskCreate {
	return pushq.TaskCreate{URL: "http://127.0.0.1:1/never", DelaySeconds: pushq.Float64(3600), CreateQueue: &pushq.QueueConfig{}}
}

func pending(t *testing.T, c *pushq.Client) int {
	t.Helper()
	n, err := c.PendingCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// queueTasks lists every task id in queue on the real server.
func queueTasks(t *testing.T, base, queue string) []string {
	t.Helper()
	tasks, _, err := pushq.New(base, "").ListTasks(context.Background(), queue, pushq.ListTasksParams{PageSize: 500})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{}
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	return ids
}

// RunE2E runs the fallback scenarios with stores from newStore.
func RunE2E(t *testing.T, newStore StoreFactory) {
	ctx := context.Background()

	t.Run("Outage", func(t *testing.T) {
		base := StartPushq(t)
		p := newProxy(t, base)
		st := newStore(t)()
		var d deliveries
		c := pushq.New(p.url, "", tinyRetry, pushq.WithFallback(d.cfg(st)))
		res, err := c.Enqueue(ctx, "outage", newTask())
		if err != nil || res.Status != pushq.EnqueueDeferred || !pushq.IsCode(res.Err, "internal") {
			t.Fatalf("enqueue: %+v %v", res, err)
		}
		if n := pending(t, c); n != 1 {
			t.Fatalf("pending = %d", n)
		}
		// Still down: the pass stops and keeps the record.
		if rep, err := c.Flush(ctx); err != nil || rep.Remaining != 1 || rep.Delivered != 0 {
			t.Fatalf("flush while down: %+v %v", rep, err)
		}
		p.mode.Store(modeUp)
		rep, err := c.Flush(ctx)
		if err != nil || rep.Delivered != 1 || rep.Remaining != 0 || len(rep.Errors) != 0 {
			t.Fatalf("flush: %+v %v", rep, err)
		}
		if n := pending(t, c); n != 0 {
			t.Errorf("pending after flush = %d", n)
		}
		if ids := queueTasks(t, base, "outage"); len(ids) != 1 || ids[0] != res.TaskID {
			t.Errorf("tasks = %v, want [%s]", ids, res.TaskID)
		}
		if d.fresh[res.TaskID] != 1 {
			t.Errorf("deliveries = %v", d.fresh)
		}
	})

	t.Run("LostResponse", func(t *testing.T) {
		base := StartPushq(t)
		p := newProxy(t, base)
		p.mode.Store(modeLoseResp)
		st := newStore(t)()
		var d deliveries
		c := pushq.New(p.url, "", tinyRetry, pushq.WithFallback(d.cfg(st)))
		res, err := c.Enqueue(ctx, "lost", newTask())
		if err != nil || res.Status != pushq.EnqueueDeferred {
			t.Fatalf("enqueue: %+v %v", res, err)
		}
		keys, _ := st.List(ctx)
		if len(keys) != 1 {
			t.Fatalf("keys = %v", keys)
		}
		data, _ := st.Get(ctx, keys[0])
		var rec struct {
			MayHaveApplied bool `json:"may_have_applied"`
		}
		if json.Unmarshal(data, &rec) != nil || !rec.MayHaveApplied {
			t.Errorf("record = %s", data)
		}
		p.mode.Store(modeUp)
		rep, err := c.Flush(ctx)
		if err != nil || rep.Delivered != 1 || d.existed[res.TaskID] != 1 {
			t.Fatalf("flush: %+v %v, existed %v", rep, err, d.existed)
		}
		if ids := queueTasks(t, base, "lost"); len(ids) != 1 || ids[0] != res.TaskID {
			t.Errorf("tasks = %v", ids)
		}
	})

	t.Run("TwoClients", func(t *testing.T) {
		base := StartPushq(t)
		p := newProxy(t, base)
		open := newStore(t)
		var d deliveries
		a := pushq.New(p.url, "", tinyRetry, pushq.WithFallback(d.cfg(open())))
		b := pushq.New(p.url, "", tinyRetry, pushq.WithFallback(d.cfg(open())))
		const n = 12
		want := map[string]bool{}
		for i := 0; i < n; i++ {
			c := a
			if i%2 == 1 {
				c = b
			}
			res, err := c.Enqueue(ctx, "shared", newTask())
			if err != nil || res.Status != pushq.EnqueueDeferred {
				t.Fatalf("enqueue: %+v %v", res, err)
			}
			want[res.TaskID] = true
		}
		p.mode.Store(modeUp)
		var wg sync.WaitGroup
		var delivered atomic.Int32
		for _, c := range []*pushq.Client{a, b} {
			wg.Add(1)
			go func(c *pushq.Client) {
				defer wg.Done()
				rep, err := c.Flush(ctx)
				if err != nil {
					t.Error(err)
				}
				delivered.Add(int32(rep.Delivered))
			}(c)
		}
		wg.Wait()
		if delivered.Load() != n || len(d.fresh) != n || len(d.existed) != 0 {
			t.Errorf("delivered %d, fresh %v, existed %v", delivered.Load(), d.fresh, d.existed)
		}
		for id, k := range d.fresh {
			if k != 1 || !want[id] {
				t.Errorf("%s delivered %d times", id, k)
			}
		}
		if n := pending(t, a); n != 0 {
			t.Errorf("pending = %d", n)
		}
		ids := queueTasks(t, base, "shared")
		if len(ids) != n {
			t.Errorf("server has %d tasks", len(ids))
		}
		for _, id := range ids {
			if !want[id] {
				t.Errorf("unexpected task %s", id)
			}
		}
	})

	t.Run("Fixture", func(t *testing.T) {
		base := StartPushq(t)
		st := newStore(t)()
		var d deliveries
		c := pushq.New(base, "", tinyRetry, pushq.WithFallback(d.cfg(st)))
		var rec map[string]any
		if err := json.Unmarshal(readFixture(t, "record-v1.json"), &rec); err != nil {
			t.Fatal(err)
		}
		id := "fixture-" + randHex()
		req := rec["request"].(map[string]any)
		rec["base_url"], rec["task_id"], req["task_id"] = base, id, id
		rec["saved_at"] = time.Now().UTC().Format(time.RFC3339)
		// Keep the fixture's times, moved whole days ahead if they have passed.
		sched, _ := time.Parse(time.RFC3339, req["schedule_time"].(string))
		exp, _ := time.Parse(time.RFC3339, req["expires_at"].(string))
		for sched.Before(time.Now().Add(time.Hour)) {
			sched, exp = sched.Add(24*time.Hour), exp.Add(24*time.Hour)
		}
		req["schedule_time"], req["expires_at"] = sched.Format(time.RFC3339), exp.Format(time.RFC3339)
		data, _ := json.Marshal(rec)
		queue := rec["queue"].(string)
		sum := sha256.Sum256([]byte(base + "\n" + queue + "\n" + id))
		if err := st.Put(ctx, hex.EncodeToString(sum[:])[:32], data); err != nil {
			t.Fatal(err)
		}
		rep, err := c.Flush(ctx)
		if err != nil || rep.Delivered != 1 || d.fresh[id] != 1 {
			t.Fatalf("flush: %+v %v", rep, err)
		}
		task, err := c.GetTaskFull(ctx, queue, id)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := task.Body()
		if !strings.HasSuffix(task.URL, "/hooks/send-welcome") || task.Method != "POST" || task.Headers["X-Source"] != "signup" ||
			!task.ScheduleTime.Equal(sched) || task.ExpiresAt == nil || !task.ExpiresAt.Equal(exp) ||
			task.Retry == nil || task.Retry.MaxAttempts == nil || *task.Retry.MaxAttempts != -1 {
			t.Errorf("task = %+v", task)
		}
		var jb map[string]any
		if json.Unmarshal(body, &jb) != nil || jb["user_id"] != float64(42) || jb["plan"] != "pro" {
			t.Errorf("body = %s", body)
		}
		q, err := c.GetQueue(ctx, queue)
		if err != nil || q.RateLimitsSet.MaxDispatchesPerSecond != 10 || q.TargetSet.BaseURL != "https://app.example.com" {
			t.Errorf("queue = %+v %v", q, err)
		}
	})
}

func readFixture(t *testing.T, name string) []byte {
	_, file, _, _ := runtime.Caller(0)
	data, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "..", "testdata", "fallback", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func randHex() string {
	b := make([]byte, 6)
	rand.Read(b)
	return hex.EncodeToString(b)
}
