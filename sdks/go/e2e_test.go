package pushq

// End-to-end tests against a real pushq server. Skipped unless PUSHQ_BIN
// points at a built binary, e.g.
//
//	go build -o /tmp/pushq ./cmd/pushq && (cd sdks/go && PUSHQ_BIN=/tmp/pushq go test ./...)

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// startPushq runs `pushq dev --memory` on a free port and returns its URL.
func startPushq(t *testing.T) string {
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

var e2eRetry = WithRetry(RetryConfig{MaxElapsed: 10 * time.Second, InitialDelay: 5 * time.Millisecond, MaxDelay: 50 * time.Millisecond})

func TestE2ELostResponse(t *testing.T) {
	base := startPushq(t)
	backend, _ := url.Parse(base)
	rp := httputil.NewSingleHostReverseProxy(backend)
	var dropped atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/tasks") && dropped.CompareAndSwap(false, true) {
			// Forward to the real server, throw its answer away, report 502.
			body, _ := io.ReadAll(r.Body)
			req, _ := http.NewRequest(r.Method, base+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("forward: %v", err)
			} else {
				if resp.StatusCode != 201 {
					t.Errorf("real create status %d", resp.StatusCode)
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		rp.ServeHTTP(w, r)
	}))
	defer proxy.Close()

	c := New(proxy.URL, "", e2eRetry)
	ctx := context.Background()
	task, err := c.CreateTask(ctx, "lost", TaskCreate{
		URL: "http://127.0.0.1:1/never", DelaySeconds: Float64(3600), CreateQueue: &QueueConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !dropped.Load() {
		t.Fatal("proxy never dropped a response")
	}
	if !uuidV7.MatchString(task.ID) || task.Queue != "lost" {
		t.Fatalf("task = %+v", task)
	}
	tasks, _, err := New(base, "").ListTasks(ctx, "lost", ListTasksParams{})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].ID != task.ID {
		t.Fatalf("want exactly task %s, got %+v", task.ID, tasks)
	}
}

// closeFirst closes the first n accepted connections without a response.
type closeFirst struct {
	net.Listener
	mu sync.Mutex
	n  int
}

func (l *closeFirst) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		l.mu.Lock()
		drop := l.n > 0
		if drop {
			l.n--
		}
		l.mu.Unlock()
		if !drop {
			return conn, nil
		}
		conn.Close()
	}
}

func TestE2EConnectionRefusedThenSuccess(t *testing.T) {
	base := startPushq(t)
	backend, _ := url.Parse(base)

	// Nothing listens on addr at first (connection refused); then a proxy
	// starts that hangs up on its first two connections, then forwards.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	proxy := httptest.NewUnstartedServer(httputil.NewSingleHostReverseProxy(backend))
	cf := &closeFirst{n: 2}
	started := make(chan struct{})
	time.AfterFunc(150*time.Millisecond, func() {
		defer close(started)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("listen: %v", err)
			return
		}
		cf.Listener = l
		proxy.Listener = cf
		proxy.Start()
	})
	t.Cleanup(func() { <-started; proxy.Close() })

	c := New("http://"+addr, "", e2eRetry)
	ctx := context.Background()
	task, err := c.CreateTask(ctx, "refused", TaskCreate{
		TaskID: "r1", URL: "http://127.0.0.1:1/never", DelaySeconds: Float64(3600), CreateQueue: &QueueConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if task.ID != "r1" {
		t.Fatalf("task = %+v", task)
	}
	cf.mu.Lock()
	if cf.n != 0 {
		t.Errorf("proxy dropped %d connections, want 2", 2-cf.n)
	}
	cf.mu.Unlock()
	// Purge is retried on refusal too (the proxy is up now, so just check it works).
	if _, err := c.PurgeQueue(ctx, "refused"); err != nil {
		t.Fatal(err)
	}
}

func TestE2EParity(t *testing.T) {
	base := startPushq(t)
	c := New(base, "", e2eRetry)
	ctx := context.Background()

	if _, err := c.UpsertQueue(ctx, "par-dlq", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpsertQueue(ctx, "par-a", QueueConfig{
		Target:          &Target{BaseURL: "http://127.0.0.1:1", Method: "PUT", Headers: map[string]string{"X-A": "1"}},
		DeadLetterQueue: "par-dlq",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTask(ctx, "par-a", TaskCreate{Path: "/x", Body: []byte("hi"), DelaySeconds: Float64(3600)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PauseQueue(ctx, "par-dlq"); err != nil {
		t.Fatal(err)
	}

	counts, err := c.CountQueues(ctx, "par-")
	if err != nil || *counts != (QueueCounts{Total: 2, Running: 1, Paused: 1}) {
		t.Fatalf("counts = %+v, %v", counts, err)
	}
	qs, _, err := c.ListQueues(ctx, ListQueuesParams{NamePrefix: "par-", State: "running", TaskCounts: true})
	if err != nil || len(qs) != 1 || qs[0].Name != "par-a" || qs[0].TaskCount == nil || *qs[0].TaskCount != 1 {
		t.Fatalf("list = %+v, %v", qs, err)
	}
	qs, _, err = c.ListQueues(ctx, ListQueuesParams{NamePrefix: "par-"})
	if err != nil || len(qs) != 2 || qs[0].TaskCount != nil {
		t.Fatalf("list without counts = %+v, %v", qs, err)
	}

	tasks, _, err := c.ListTasks(ctx, "par-a", ListTasksParams{View: "full"})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = %+v, %v", tasks, err)
	}
	if b, err := tasks[0].Body(); err != nil || string(b) != "hi" {
		t.Errorf("Body() = %q, %v", b, err)
	}

	q, err := c.PatchQueue(ctx, "par-a", QueueConfig{
		Target:               &Target{ClearMethod: true, ClearHeaders: true},
		ClearDeadLetterQueue: true,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if q.TargetSet.Method == "PUT" || len(q.TargetSet.Headers) != 0 || q.DeadLetterQueue != "" || q.TargetSet.BaseURL == "" {
		t.Errorf("after clears: target=%+v dlq=%q", q.TargetSet, q.DeadLetterQueue)
	}
	// base_url can be cleared once no task needs it.
	if err := c.DeleteTask(ctx, "par-a", tasks[0].ID); err != nil {
		t.Fatal(err)
	}
	q, err = c.PatchQueue(ctx, "par-a", QueueConfig{Target: &Target{ClearBaseURL: true}}, "")
	if err != nil || q.TargetSet.BaseURL != "" {
		t.Fatalf("clear base_url: %+v, %v", q.TargetSet, err)
	}
}
