package pushq

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

var fastRetry = WithRetry(RetryConfig{MaxElapsed: 2 * time.Second, InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})

// script is a test server that answers each request with the next step for
// its method+path key, or the last step once they run out.
type script struct {
	mu     sync.Mutex
	steps  map[string][]func(w http.ResponseWriter, r *http.Request, body map[string]json.RawMessage)
	calls  map[string]int
	bodies map[string][]map[string]json.RawMessage
}

func newScript(t *testing.T) (*script, *httptest.Server) {
	s := &script{steps: map[string][]func(http.ResponseWriter, *http.Request, map[string]json.RawMessage){},
		calls: map[string]int{}, bodies: map[string][]map[string]json.RawMessage{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b map[string]json.RawMessage
		json.NewDecoder(r.Body).Decode(&b)
		key := r.Method + " " + r.URL.Path
		s.mu.Lock()
		n := s.calls[key]
		s.calls[key]++
		s.bodies[key] = append(s.bodies[key], b)
		steps := s.steps[key]
		s.mu.Unlock()
		if len(steps) == 0 {
			t.Errorf("unexpected request %s", key)
			w.WriteHeader(500)
			return
		}
		if n >= len(steps) {
			n = len(steps) - 1
		}
		steps[n](w, r, b)
	}))
	t.Cleanup(srv.Close)
	return s, srv
}

func (s *script) on(key string, steps ...func(http.ResponseWriter, *http.Request, map[string]json.RawMessage)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.steps[key] = steps
}

func (s *script) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[key]
}

func (s *script) body(key string, i int) map[string]json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bodies[key][i]
}

func status(code int, errCode string, hdr ...string) func(http.ResponseWriter, *http.Request, map[string]json.RawMessage) {
	return func(w http.ResponseWriter, _ *http.Request, _ map[string]json.RawMessage) {
		for i := 0; i+1 < len(hdr); i += 2 {
			w.Header().Set(hdr[i], hdr[i+1])
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(map[string]any{"code": errCode, "detail": errCode + " detail", "status": code})
	}
}

func ok(code int, v any) func(http.ResponseWriter, *http.Request, map[string]json.RawMessage) {
	return func(w http.ResponseWriter, _ *http.Request, _ map[string]json.RawMessage) {
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(v)
	}
}

// echoTask answers with a task carrying the request's task_id.
func echoTask(w http.ResponseWriter, _ *http.Request, b map[string]json.RawMessage) {
	var id string
	json.Unmarshal(b["task_id"], &id)
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(map[string]any{"id": id, "queue": "q", "state": "pending"})
}

// hangUp closes the connection without a response.
func hangUp(w http.ResponseWriter, _ *http.Request, _ map[string]json.RawMessage) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		conn.Close()
	}
}

const tasksPath = "POST /v1/queues/q/tasks"

var uuidV7 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestUUIDv7(t *testing.T) {
	taskID := regexp.MustCompile(`^[A-Za-z0-9_-]{1,500}$`)
	seen := map[string]bool{}
	before := time.Now().UnixMilli()
	for i := 0; i < 1000; i++ {
		id, err := newUUIDv7()
		if err != nil {
			t.Fatal(err)
		}
		if !uuidV7.MatchString(id) || !taskID.MatchString(id) || seen[id] {
			t.Fatalf("bad or duplicate id %q", id)
		}
		seen[id] = true
	}
	id, _ := newUUIDv7()
	var ms int64
	for _, c := range strings.ReplaceAll(id, "-", "")[:12] {
		ms = ms<<4 | int64(strings.IndexRune("0123456789abcdef", c))
	}
	if ms < before || ms > time.Now().UnixMilli() {
		t.Errorf("timestamp %d not in [%d, now]", ms, before)
	}
}

func TestCreateTaskRetriesWithSameID(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"), status(502, "bad_gateway"), echoTask)
	c := New(srv.URL, "k", fastRetry)

	in := TaskCreate{Path: "/p"}
	task, err := c.CreateTask(context.Background(), "q", in)
	if err != nil {
		t.Fatal(err)
	}
	if n := s.count(tasksPath); n != 3 {
		t.Fatalf("attempts = %d, want 3", n)
	}
	first := string(s.body(tasksPath, 0)["task_id"])
	for i := 1; i < 3; i++ {
		if got := string(s.body(tasksPath, i)["task_id"]); got != first {
			t.Fatalf("attempt %d task_id %s != %s", i, got, first)
		}
	}
	if `"`+task.ID+`"` != first || !uuidV7.MatchString(task.ID) {
		t.Fatalf("returned id %q, sent %s", task.ID, first)
	}
	if in.TaskID != "" {
		t.Error("caller's TaskCreate was mutated")
	}

	// A caller-provided id is kept.
	task, err = c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p", TaskID: "mine"})
	if err != nil || task.ID != "mine" {
		t.Fatalf("task=%+v err=%v", task, err)
	}
}

func TestCreateTaskConflictAfterRetryFetchesTask(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(502, "bad_gateway"), status(409, "already_exists"))
	s.on("GET /v1/queues/q/tasks/t-1", ok(200, map[string]any{"id": "t-1", "queue": "q", "state": "succeeded"}))
	c := New(srv.URL, "k", fastRetry)

	task, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p", TaskID: "t-1"})
	if err != nil || task.ID != "t-1" || task.State != "succeeded" {
		t.Fatalf("task=%+v err=%v", task, err)
	}

	// 409 on the first attempt is a real conflict.
	s2, srv2 := newScript(t)
	s2.on(tasksPath, status(409, "already_exists"))
	c2 := New(srv2.URL, "k", fastRetry)
	if _, err := c2.CreateTask(context.Background(), "q", TaskCreate{Path: "/p", TaskID: "t-1"}); !IsCode(err, "already_exists") {
		t.Fatalf("want already_exists, got %v", err)
	}
	if s2.count(tasksPath) != 1 {
		t.Errorf("attempts = %d", s2.count(tasksPath))
	}

	// If the GET fails, the 409 is returned.
	s3, srv3 := newScript(t)
	s3.on(tasksPath, status(503, "unavailable"), status(409, "already_exists"))
	s3.on("GET /v1/queues/q/tasks/t-1", status(404, "not_found"))
	c3 := New(srv3.URL, "k", fastRetry)
	if _, err := c3.CreateTask(context.Background(), "q", TaskCreate{Path: "/p", TaskID: "t-1"}); !IsCode(err, "already_exists") {
		t.Fatalf("want already_exists, got %v", err)
	}
}

func TestNoRetryOn4xx(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(400, "invalid_argument"))
	c := New(srv.URL, "k", fastRetry)
	_, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"})
	var pe *Error
	if !errors.As(err, &pe) || pe.Status != 400 || pe.Code != "invalid_argument" {
		t.Fatalf("err = %v", err)
	}
	if s.count(tasksPath) != 1 {
		t.Errorf("attempts = %d", s.count(tasksPath))
	}
}

func TestRetryOn500AndTransport(t *testing.T) {
	s, srv := newScript(t)
	s.on("GET /v1/queues/q", status(500, "internal"), hangUp, ok(200, map[string]any{"name": "q"}))
	c := New(srv.URL, "k", fastRetry)
	q, err := c.GetQueue(context.Background(), "q")
	if err != nil || q.Name != "q" {
		t.Fatalf("q=%+v err=%v", q, err)
	}
	if n := s.count("GET /v1/queues/q"); n != 3 {
		t.Errorf("attempts = %d", n)
	}
}

func Test429RetryAfter(t *testing.T) {
	// Retry-After: 0 is honoured (retried at once).
	s, srv := newScript(t)
	s.on(tasksPath, status(429, "resource_exhausted", "Retry-After", "0"), echoTask)
	c := New(srv.URL, "k", fastRetry)
	if _, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"}); err != nil {
		t.Fatal(err)
	}
	if s.count(tasksPath) != 2 {
		t.Errorf("attempts = %d", s.count(tasksPath))
	}

	// Retry-After: 1 is waited for.
	s.on(tasksPath, status(429, "resource_exhausted", "Retry-After", "1"), echoTask)
	s.mu.Lock()
	s.calls[tasksPath] = 0
	s.mu.Unlock()
	start := time.Now()
	if _, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"}); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el < 900*time.Millisecond {
		t.Errorf("returned after %v, want >= 1s", el)
	}

	// Retry-After beyond the budget: the 429 is returned without waiting.
	s.on(tasksPath, status(429, "resource_exhausted", "Retry-After", "60"), echoTask)
	s.mu.Lock()
	s.calls[tasksPath] = 0
	s.mu.Unlock()
	start = time.Now()
	_, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"})
	var pe *Error
	if !errors.As(err, &pe) || pe.Status != 429 {
		t.Fatalf("err = %v", err)
	}
	if el := time.Since(start); el > 500*time.Millisecond || s.count(tasksPath) != 1 {
		t.Errorf("waited %v, attempts %d", el, s.count(tasksPath))
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for v, want := range map[string]time.Duration{
		"":                              -1,
		"soon":                          -1,
		"3":                             3 * time.Second,
		"-5":                            0,
		"Fri, 18 Dec 2026 12:00:07 GMT": 7 * time.Second,
		"Fri, 18 Dec 2026 11:00:00 GMT": 0,
	} {
		if got := parseRetryAfter(v, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestRetryBudget(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	c := New(srv.URL, "k", WithRetry(RetryConfig{MaxElapsed: 100 * time.Millisecond, InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}))
	start := time.Now()
	_, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"})
	var pe *Error
	if !errors.As(err, &pe) || pe.Status != 503 || pe.Code != "unavailable" {
		t.Fatalf("err = %v", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Errorf("took %v", el)
	}
	if s.count(tasksPath) < 2 {
		t.Errorf("attempts = %d, want several", s.count(tasksPath))
	}
}

func TestRetryDisabled(t *testing.T) {
	for _, opt := range []Option{WithoutRetry(), WithRetry(RetryConfig{MaxElapsed: 0})} {
		s, srv := newScript(t)
		s.on(tasksPath, status(503, "unavailable"))
		c := New(srv.URL, "k", opt)
		if _, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"}); !IsCode(err, "unavailable") {
			t.Fatalf("err = %v", err)
		}
		if s.count(tasksPath) != 1 {
			t.Errorf("attempts = %d", s.count(tasksPath))
		}
	}
}

func TestRetryStopsOnCancel(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	c := New(srv.URL, "k", WithRetry(RetryConfig{MaxElapsed: time.Minute, InitialDelay: 10 * time.Second, MaxDelay: 10 * time.Second}))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	_, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Error("cancel did not stop the backoff")
	}

	// A ctx deadline before the next retry returns the last error at once.
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start = time.Now()
	if _, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p"}); !IsCode(err, "unavailable") && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if time.Since(start) > 2500*time.Millisecond {
		t.Error("deadline not respected")
	}
}

func TestPurgeAndRunNotRetriedOn503(t *testing.T) {
	s, srv := newScript(t)
	s.on("POST /v1/queues/q:purge", status(503, "unavailable"))
	s.on("POST /v1/queues/q/tasks/t:run", hangUp)
	c := New(srv.URL, "k", fastRetry)
	if _, err := c.PurgeQueue(context.Background(), "q"); !IsCode(err, "unavailable") {
		t.Fatalf("purge err = %v", err)
	}
	if _, err := c.RunTask(context.Background(), "q", "t"); err == nil {
		t.Fatal("run: want transport error")
	}
	if s.count("POST /v1/queues/q:purge") != 1 || s.count("POST /v1/queues/q/tasks/t:run") != 1 {
		t.Errorf("purge %d, run %d attempts", s.count("POST /v1/queues/q:purge"), s.count("POST /v1/queues/q/tasks/t:run"))
	}

	// 429 means not executed: retried.
	s.on("POST /v1/queues/q:purge", status(429, "resource_exhausted", "Retry-After", "0"), ok(202, map[string]any{"name": "q"}))
	s.mu.Lock()
	s.calls["POST /v1/queues/q:purge"] = 0
	s.mu.Unlock()
	if _, err := c.PurgeQueue(context.Background(), "q"); err != nil {
		t.Fatal(err)
	}
}

// lateServer reserves a port with nothing listening (connection refused) and
// starts h on it after delay.
func lateServer(t *testing.T, delay time.Duration, h http.Handler) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	srv := httptest.NewUnstartedServer(h)
	done := make(chan struct{})
	time.AfterFunc(delay, func() {
		defer close(done)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("relisten: %v", err)
			return
		}
		srv.Listener = l
		srv.Start()
	})
	t.Cleanup(func() { <-done; srv.Close() })
	return "http://" + addr
}

func TestPurgeAndRunRetriedOnConnectionRefused(t *testing.T) {
	s, srv := newScript(t)
	s.on("POST /v1/queues/q:purge", ok(202, map[string]any{"name": "q"}))
	s.on("POST /v1/queues/q/tasks/t:run", ok(200, map[string]any{"id": "t"}))
	base := lateServer(t, 100*time.Millisecond, srv.Config.Handler)
	c := New(base, "k", fastRetry)
	if _, err := c.PurgeQueue(context.Background(), "q"); err != nil {
		t.Fatalf("purge: %v", err)
	}
	if task, err := c.RunTask(context.Background(), "q", "t"); err != nil || task.ID != "t" {
		t.Fatalf("run: %+v %v", task, err)
	}
	if s.count("POST /v1/queues/q:purge") != 1 {
		t.Errorf("purge attempts reaching server = %d", s.count("POST /v1/queues/q:purge"))
	}

	// Without retries the refusal is returned.
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	if _, err := New("http://"+addr, "k", WithoutRetry()).PurgeQueue(context.Background(), "q"); err == nil || !definitelyNotSent(err) {
		t.Fatalf("want connection refused, got %v", err)
	}
}

func TestBatchRetry(t *testing.T) {
	const batch = "POST /v1/queues/q/tasks:batch"
	s, srv := newScript(t)
	s.on(batch, status(503, "unavailable"), func(w http.ResponseWriter, _ *http.Request, b map[string]json.RawMessage) {
		var items []struct {
			TaskID string `json:"task_id"`
		}
		json.Unmarshal(b["tasks"], &items)
		json.NewEncoder(w).Encode(map[string]any{"results": []any{
			map[string]any{"index": 0, "task": map[string]any{"id": items[0].TaskID, "state": "pending"}},
			map[string]any{"index": 1, "error": map[string]any{"code": "already_exists", "detail": "exists"}},
			map[string]any{"index": 2, "error": map[string]any{"code": "invalid_argument", "detail": "bad"}},
		}})
	})
	s.on("GET /v1/queues/q/tasks/given", ok(200, map[string]any{"id": "given", "state": "succeeded"}))
	c := New(srv.URL, "k", fastRetry)
	in := []TaskCreate{{Path: "/a"}, {Path: "/b", TaskID: "given"}, {Path: "/c"}}
	res, err := c.CreateTasks(context.Background(), "q", in)
	if err != nil {
		t.Fatal(err)
	}
	if s.count(batch) != 2 {
		t.Fatalf("attempts = %d", s.count(batch))
	}
	if in[0].TaskID != "" || in[2].TaskID != "" {
		t.Error("caller's slice was mutated")
	}
	var first, second []struct {
		TaskID string `json:"task_id"`
	}
	json.Unmarshal(s.body(batch, 0)["tasks"], &first)
	json.Unmarshal(s.body(batch, 1)["tasks"], &second)
	var ids []string
	for i := range first {
		ids = append(ids, second[i].TaskID)
		if first[i].TaskID != second[i].TaskID {
			t.Errorf("item %d id changed between attempts: %s -> %s", i, first[i].TaskID, second[i].TaskID)
		}
	}
	if !uuidV7.MatchString(ids[0]) || ids[1] != "given" {
		t.Errorf("ids = %v", ids)
	}
	if res[0].Task == nil || res[0].Task.ID != ids[0] {
		t.Errorf("res[0] = %+v", res[0])
	}
	if res[1].Error != nil || res[1].Task == nil || res[1].Task.ID != "given" {
		t.Errorf("res[1] already_exists on retry not resolved: %+v", res[1])
	}
	if res[2].Error == nil || res[2].Error.Code != "invalid_argument" {
		t.Errorf("res[2] = %+v", res[2])
	}

	// First-attempt already_exists items are left as errors.
	s2, srv2 := newScript(t)
	s2.on(batch, ok(200, map[string]any{"results": []any{
		map[string]any{"index": 0, "error": map[string]any{"code": "already_exists", "detail": "exists"}}}}))
	res, err = New(srv2.URL, "k", fastRetry).CreateTasks(context.Background(), "q", []TaskCreate{{Path: "/a", TaskID: "x"}})
	if err != nil || res[0].Error == nil || res[0].Error.Code != "already_exists" {
		t.Fatalf("res=%+v err=%v", res, err)
	}
}

func TestDeleteNotFoundOnRetry(t *testing.T) {
	s, srv := newScript(t)
	s.on("DELETE /v1/queues/q/tasks/t", status(504, "gateway_timeout"), status(404, "not_found"))
	s.on("DELETE /v1/queues/q", hangUp, status(404, "not_found"))
	c := New(srv.URL, "k", fastRetry)
	if err := c.DeleteTask(context.Background(), "q", "t"); err != nil {
		t.Fatalf("delete task: %v", err)
	}
	if err := c.DeleteQueue(context.Background(), "q"); err != nil {
		t.Fatalf("delete queue: %v", err)
	}
	// 404 on the first attempt is still an error.
	s2, srv2 := newScript(t)
	s2.on("DELETE /v1/queues/q/tasks/t", status(404, "not_found"))
	if err := New(srv2.URL, "k", fastRetry).DeleteTask(context.Background(), "q", "t"); !IsCode(err, "not_found") {
		t.Fatalf("err = %v", err)
	}
}

func TestCreateQueueConflictOnRetry(t *testing.T) {
	s, srv := newScript(t)
	s.on("POST /v1/queues", status(502, "bad_gateway"), status(409, "already_exists"))
	s.on("GET /v1/queues/q", ok(200, map[string]any{"name": "q", "state": "running"}))
	c := New(srv.URL, "k", fastRetry)
	q, err := c.CreateQueue(context.Background(), "q", QueueConfig{})
	if err != nil || q.Name != "q" {
		t.Fatalf("q=%+v err=%v", q, err)
	}
	s2, srv2 := newScript(t)
	s2.on("POST /v1/queues", status(409, "already_exists"))
	if _, err := New(srv2.URL, "k", fastRetry).CreateQueue(context.Background(), "q", QueueConfig{}); !IsCode(err, "already_exists") {
		t.Fatalf("err = %v", err)
	}
}

func TestBackoffBounds(t *testing.T) {
	cfg := RetryConfig{InitialDelay: 500 * time.Millisecond, MaxDelay: 10 * time.Second}
	for n := 0; n < 100; n++ {
		ceil := 500 * time.Millisecond << min(n, 10)
		if ceil > 10*time.Second || n > 10 {
			ceil = 10 * time.Second
		}
		if d := backoff(cfg, n); d < 0 || d > ceil {
			t.Fatalf("backoff(%d) = %v, ceil %v", n, d, ceil)
		}
	}
}

func TestWithTimeout(t *testing.T) {
	if got := New("", "k").http.Timeout; got != 30*time.Second {
		t.Errorf("default timeout = %v", got)
	}
	if got := New("", "k", WithTimeout(5*time.Second)).http.Timeout; got != 5*time.Second {
		t.Errorf("WithTimeout = %v", got)
	}
	h := &http.Client{Timeout: time.Second}
	for _, opts := range [][]Option{{WithTimeout(5 * time.Second), WithHTTPClient(h)}, {WithHTTPClient(h), WithTimeout(5 * time.Second)}} {
		if c := New("", "k", opts...); c.http != h || h.Timeout != time.Second {
			t.Errorf("WithHTTPClient should win: %v", c.http.Timeout)
		}
	}
}

// Amendment 1: a 409/404 is only treated as "an earlier attempt did it" when
// some earlier attempt may have reached the server.
func TestConflictAfterOnlyNotSentFailuresIsAnError(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(429, "resource_exhausted", "Retry-After", "0"), status(409, "already_exists"))
	s.on("DELETE /v1/queues/q/tasks/t", status(429, "resource_exhausted", "Retry-After", "0"), status(404, "not_found"))
	s.on("POST /v1/queues", status(429, "resource_exhausted", "Retry-After", "0"), status(409, "already_exists"))
	c := New(srv.URL, "k", fastRetry)
	ctx := context.Background()
	if _, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p", TaskID: "t"}); !IsCode(err, "already_exists") {
		t.Errorf("create after 429: %v", err)
	}
	if err := c.DeleteTask(ctx, "q", "t"); !IsCode(err, "not_found") {
		t.Errorf("delete after 429: %v", err)
	}
	if _, err := c.CreateQueue(ctx, "q", QueueConfig{}); !IsCode(err, "already_exists") {
		t.Errorf("create queue after 429: %v", err)
	}
	if s.count("GET /v1/queues/q/tasks/t") != 0 || s.count("GET /v1/queues/q") != 0 {
		t.Error("fetched after a genuine conflict")
	}

	// Connection refused, then 409: genuine too.
	s2, srv2 := newScript(t)
	s2.on(tasksPath, status(409, "already_exists"))
	base := lateServer(t, 50*time.Millisecond, srv2.Config.Handler)
	if _, err := New(base, "k", fastRetry).CreateTask(ctx, "q", TaskCreate{Path: "/p", TaskID: "t"}); !IsCode(err, "already_exists") {
		t.Errorf("create after refused: %v", err)
	}

	// 429 then 503 then 409: the 503 may have been applied -> fetched.
	s3, srv3 := newScript(t)
	s3.on(tasksPath, status(429, "resource_exhausted", "Retry-After", "0"), status(503, "unavailable"), status(409, "already_exists"))
	s3.on("GET /v1/queues/q/tasks/t", ok(200, map[string]any{"id": "t"}))
	if task, err := New(srv3.URL, "k", fastRetry).CreateTask(ctx, "q", TaskCreate{Path: "/p", TaskID: "t"}); err != nil || task.ID != "t" {
		t.Errorf("create after 503: %+v %v", task, err)
	}
}

// Amendment 2: only the first occurrence of a duplicated id is converted.
func TestBatchDuplicateIDs(t *testing.T) {
	const batch = "POST /v1/queues/q/tasks:batch"
	s, srv := newScript(t)
	s.on(batch, status(502, "bad_gateway"), ok(200, map[string]any{"results": []any{
		map[string]any{"index": 0, "error": map[string]any{"code": "already_exists", "detail": "exists"}},
		map[string]any{"index": 1, "error": map[string]any{"code": "already_exists", "detail": "exists"}},
	}}))
	s.on("GET /v1/queues/q/tasks/d", ok(200, map[string]any{"id": "d"}))
	res, err := New(srv.URL, "k", fastRetry).CreateTasks(context.Background(), "q",
		[]TaskCreate{{Path: "/a", TaskID: "d"}, {Path: "/b", TaskID: "d"}})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Task == nil || res[0].Error != nil {
		t.Errorf("first occurrence not converted: %+v", res[0])
	}
	if res[1].Task != nil || res[1].Error == nil || res[1].Error.Code != "already_exists" {
		t.Errorf("duplicate converted: %+v", res[1])
	}
	if s.count("GET /v1/queues/q/tasks/d") != 1 {
		t.Errorf("GETs = %d", s.count("GET /v1/queues/q/tasks/d"))
	}
}

// Amendment 3: with retries off, no task_id is generated.
func TestNoGeneratedIDWithoutRetry(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, echoTask)
	s.on("POST /v1/queues/q/tasks:batch", ok(200, map[string]any{"results": []any{}}))
	c := New(srv.URL, "k", WithoutRetry())
	if _, err := c.CreateTask(context.Background(), "q", TaskCreate{Path: "/p"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.body(tasksPath, 0)["task_id"]; ok {
		t.Error("task_id generated with retries off")
	}
	if _, err := c.CreateTasks(context.Background(), "q", []TaskCreate{{Path: "/p"}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(s.body("POST /v1/queues/q/tasks:batch", 0)["tasks"]), "task_id") {
		t.Error("batch task_id generated with retries off")
	}
}

func TestPermanentTransportErrorsNotRetried(t *testing.T) {
	start := time.Now()
	if _, err := New("ftp://example.invalid", "k", fastRetry).GetQueue(context.Background(), "q"); err == nil {
		t.Fatal("want error")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Error("unsupported scheme was retried")
	}
}
