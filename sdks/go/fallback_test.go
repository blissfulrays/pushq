package pushq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// tinyRetry exhausts its budget within a few ms.
var tinyRetry = WithRetry(RetryConfig{MaxElapsed: 30 * time.Millisecond, InitialDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond})

// memStore is an in-memory Store with failure injection.
type memStore struct {
	mu     sync.Mutex
	recs   map[string][]byte
	locks  map[string]lockFile
	putErr error
}

func newMemStore() *memStore {
	return &memStore{recs: map[string][]byte{}, locks: map[string]lockFile{}}
}

func (m *memStore) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.putErr != nil {
		return m.putErr
	}
	m.recs[key] = append([]byte(nil), data...)
	return nil
}

func (m *memStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.recs[key], nil
}

func (m *memStore) List(context.Context) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := []string{}
	for k := range m.recs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, nil
}

func (m *memStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.recs, key)
	delete(m.locks, key)
	return nil
}

func (m *memStore) TryClaim(_ context.Context, key, owner string, lease time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.locks[key]; ok {
		if exp, _ := time.Parse(time.RFC3339Nano, l.ExpiresAt); time.Now().Before(exp) {
			return false, nil
		}
	}
	m.locks[key] = lockFile{Owner: owner, ExpiresAt: formatTime(time.Now().Add(lease))}
	return true, nil
}

func (m *memStore) Release(_ context.Context, key, owner string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locks[key].Owner == owner {
		delete(m.locks, key)
	}
	return nil
}

func (m *memStore) only(t *testing.T) *record {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.recs) != 1 {
		t.Fatalf("store has %d records, want 1", len(m.recs))
	}
	for k, v := range m.recs {
		r, err := parseRecord(v)
		if err != nil {
			t.Fatal(err)
		}
		if r.key() != k {
			t.Fatalf("stored under %s, key is %s", k, r.key())
		}
		return r
	}
	return nil
}

func (m *memStore) len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.recs)
}

// put stores rec under its key.
func (m *memStore) put(t *testing.T, r *record) string {
	t.Helper()
	data, err := r.marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put(context.Background(), r.key(), data); err != nil {
		t.Fatal(err)
	}
	return r.key()
}

func closedAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

func manual(st Store, opts ...func(*FallbackConfig)) Option {
	cfg := FallbackConfig{Store: st, DisableAutoFlush: true}
	for _, o := range opts {
		o(&cfg)
	}
	return WithFallback(cfg)
}

func TestRecordFixture(t *testing.T) {
	data, err := os.ReadFile("../testdata/fallback/record-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	wantKey, err := os.ReadFile("../testdata/fallback/record-v1.key")
	if err != nil {
		t.Fatal(err)
	}
	r, err := parseRecord(data)
	if err != nil {
		t.Fatal(err)
	}
	if r.key() != strings.TrimSpace(string(wantKey)) {
		t.Errorf("key = %s, want %s", r.key(), wantKey)
	}
	if r.Queue != "emails/welcome" || r.Attempts != 4 || !r.MayHaveApplied || r.LastError != "502 Bad Gateway" ||
		!r.SavedAt.Equal(time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)) {
		t.Errorf("parsed %+v", r)
	}
	if exp, ok := r.expiresAt(); !ok || !exp.Equal(time.Date(2026, 12, 19, 15, 0, 0, 0, time.UTC)) {
		t.Errorf("expires_at = %v %v", exp, ok)
	}
	out, err := r.marshal()
	if err != nil {
		t.Fatal(err)
	}
	var a, b any
	json.Unmarshal(data, &a)
	json.Unmarshal(out, &b)
	if !reflect.DeepEqual(a, b) {
		t.Errorf("round trip changed the record:\n%s\n%s", data, out)
	}

	// Unknown top-level fields are ignored, and kept on rewrite.
	var m map[string]any
	json.Unmarshal(data, &m)
	m["future"] = "x"
	data2, _ := json.Marshal(m)
	r2, err := parseRecord(data2)
	if err != nil {
		t.Fatal(err)
	}
	out2, _ := r2.marshal()
	if !bytes.Contains(out2, []byte(`"future":"x"`)) {
		t.Errorf("unknown field lost: %s", out2)
	}

	// Other versions are rejected.
	m["v"] = 2
	data3, _ := json.Marshal(m)
	if _, err := parseRecord(data3); err == nil {
		t.Error("v=2 accepted")
	}

	lock, err := os.ReadFile("../testdata/fallback/lock-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	l, exp, err := parseLock(lock)
	if err != nil || l.Owner != "3f6c2a9e8b7d4c1a" || !exp.Equal(time.Date(2026, 12, 18, 14, 1, 0, 0, time.UTC)) {
		t.Errorf("lock = %+v %v %v", l, exp, err)
	}
}

func TestEnqueueCreated(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, echoTask)
	for _, opt := range []Option{manual(newMemStore()), WithRetry(defaultRetry)} { // with and without a store
		c := New(srv.URL, "k", opt)
		res, err := c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"})
		if err != nil || res.Status != EnqueueCreated || res.Task == nil || !uuidV7.MatchString(res.TaskID) || res.Task.ID != res.TaskID || res.Err != nil {
			t.Fatalf("res = %+v, %v", res, err)
		}
	}
}

func TestEnqueueDeferred(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)

	for _, tc := range []struct {
		name    string
		base    string
		opts    []Option
		reached bool
		check   func(error) bool
	}{
		{"503", srv.URL, nil, true, func(err error) bool { return IsCode(err, "unavailable") }},
		{"refused", closedAddr(t), nil, false, func(err error) bool { return definitelyNotSent(err) }},
		{"timeout", slow.URL, []Option{WithTimeout(30 * time.Millisecond), WithRetry(RetryConfig{MaxElapsed: 200 * time.Millisecond, InitialDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond})}, true, func(err error) bool { return err != nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newMemStore()
			var deferred []FallbackInfo
			opts := append([]Option{tinyRetry, manual(st, func(c *FallbackConfig) {
				c.OnDeferred = func(info FallbackInfo, err error) {
					deferred = append(deferred, info)
					panic("ignored")
				}
			})}, tc.opts...)
			c := New(tc.base, "secret-api-key", opts...)
			before := time.Now()
			res, err := c.Enqueue(context.Background(), "q", TaskCreate{
				Path: "/p", JSONBody: map[string]string{"secret": "body-marker"},
				DelaySeconds: Float64(3600), ExpireAfterSeconds: Float64(7200),
			})
			if err != nil || res.Status != EnqueueDeferred || !uuidV7.MatchString(res.TaskID) || res.Task != nil || !tc.check(res.Err) {
				t.Fatalf("res = %+v, %v", res, err)
			}
			rec := st.only(t)
			if rec.TaskID != res.TaskID || rec.Queue != "q" || rec.BaseURL != c.baseURL || rec.Attempts < 2 || rec.MayHaveApplied != tc.reached {
				t.Errorf("record = %+v", rec)
			}
			if len(deferred) != 1 || deferred[0].TaskID != res.TaskID || deferred[0].Key != rec.key() {
				t.Errorf("OnDeferred = %+v", deferred)
			}
			raw, _ := st.Get(context.Background(), rec.key())
			if bytes.Contains(raw, []byte("secret-api-key")) {
				t.Error("API key stored")
			}
			if strings.Contains(rec.LastError, "body-marker") || rec.LastError == "" {
				t.Errorf("last_error = %q", rec.LastError)
			}
			var req map[string]any
			json.Unmarshal(rec.Request, &req)
			if _, ok := req["delay_seconds"]; ok {
				t.Error("delay_seconds kept")
			}
			if _, ok := req["expire_after_seconds"]; ok {
				t.Error("expire_after_seconds kept")
			}
			sched, err1 := time.Parse(time.RFC3339, req["schedule_time"].(string))
			exp, err2 := time.Parse(time.RFC3339, req["expires_at"].(string))
			if err1 != nil || err2 != nil || !strings.HasSuffix(req["schedule_time"].(string), "Z") {
				t.Fatalf("times: %v %v %v", req["schedule_time"], err1, err2)
			}
			if d := sched.Sub(before.Add(time.Hour)); d < -time.Millisecond || d > time.Second {
				t.Errorf("schedule_time off by %v", d)
			}
			if d := exp.Sub(sched); d != time.Hour {
				t.Errorf("expires_at - schedule_time = %v", d)
			}
			if req["task_id"] != res.TaskID || req["path"] != "/p" {
				t.Errorf("request = %v", req)
			}
		})
	}
}

func TestEnqueueNotDeferred(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		code    int
		errCode string
	}{{400, "invalid_argument"}, {401, "unauthenticated"}, {404, "not_found"}, {409, "already_exists"}} {
		s, srv := newScript(t)
		s.on(tasksPath, status(tc.code, tc.errCode))
		st := newMemStore()
		c := New(srv.URL, "k", tinyRetry, manual(st))
		if _, err := c.Enqueue(ctx, "q", TaskCreate{Path: "/p"}); !IsCode(err, tc.errCode) {
			t.Errorf("%d: err = %v", tc.code, err)
		}
		if st.len() != 0 || s.count(tasksPath) != 1 {
			t.Errorf("%d: saved %d, attempts %d", tc.code, st.len(), s.count(tasksPath))
		}
	}

	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	st := newMemStore()
	c := New(srv.URL, "k", WithRetry(RetryConfig{MaxElapsed: time.Minute, InitialDelay: time.Second}), manual(st))
	if _, err := c.Enqueue(ctx, "q", TaskCreate{URL: "https://x", Path: "/p"}); err == nil {
		t.Error("validation passed")
	}
	cctx, cancel := context.WithCancel(ctx)
	time.AfterFunc(50*time.Millisecond, cancel)
	if _, err := c.Enqueue(cctx, "q", TaskCreate{Path: "/p"}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: err = %v", err)
	}
	if st.len() != 0 {
		t.Error("saved after validation error or cancel")
	}
}

func TestEnqueueStoreFailure(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	st := newMemStore()
	st.putErr = ErrStoreFull
	var onErr []error
	c := New(srv.URL, "k", tinyRetry, manual(st, func(c *FallbackConfig) { c.OnError = func(err error) { onErr = append(onErr, err) } }))
	_, err := c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"})
	var fe *FallbackError
	if !IsCode(err, "unavailable") || !IsStoreFull(err) || !errors.As(err, &fe) {
		t.Fatalf("err = %v", err)
	}
	var pe *Error
	if !errors.As(err, &pe) || pe.Status != 503 {
		t.Errorf("errors.As *Error: %v", pe)
	}
	if len(onErr) != 1 || !IsStoreFull(onErr[0]) {
		t.Errorf("OnError = %v", onErr)
	}
}

func TestEnqueueWithoutStore(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	c := New(srv.URL, "k", tinyRetry)
	if _, err := c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"}); !IsCode(err, "unavailable") {
		t.Fatalf("err = %v", err)
	}
	if _, err := c.Flush(context.Background()); err != ErrNoFallback {
		t.Errorf("Flush err = %v", err)
	}
	if n, err := c.PendingCount(context.Background()); n != 0 || err != nil {
		t.Errorf("PendingCount = %d %v", n, err)
	}
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

func TestEnqueueGeneratesIDWithoutRetry(t *testing.T) {
	s, srv := newScript(t)
	s.on(tasksPath, status(503, "unavailable"))
	st := newMemStore()
	c := New(srv.URL, "k", WithoutRetry(), manual(st))
	res, err := c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"})
	if err != nil || res.Status != EnqueueDeferred || !uuidV7.MatchString(res.TaskID) {
		t.Fatalf("res = %+v %v", res, err)
	}
	var sent string
	json.Unmarshal(s.body(tasksPath, 0)["task_id"], &sent)
	if sent != res.TaskID || s.count(tasksPath) != 1 || st.only(t).Attempts != 1 {
		t.Errorf("sent id %q, attempts %d", sent, s.count(tasksPath))
	}
}

func TestEnqueueTasks(t *testing.T) {
	const batch = "POST /v1/queues/q/tasks:batch"
	ctx := context.Background()

	// Whole request fails: every item saved, with the batch's create_queue.
	s, srv := newScript(t)
	s.on(batch, status(502, "internal"))
	st := newMemStore()
	c := New(srv.URL, "k", tinyRetry, manual(st))
	res, err := c.EnqueueTasks(ctx, "q", []TaskCreate{{Path: "/a"}, {Path: "/b", TaskID: "b"}},
		WithCreateQueue(QueueConfig{RateLimits: &RateLimits{MaxDispatchesPerSecond: Float64(5)}}))
	if err != nil || len(res) != 2 || res[0].Status != EnqueueDeferred || res[1].Status != EnqueueDeferred || res[1].TaskID != "b" {
		t.Fatalf("res = %+v %v", res, err)
	}
	if st.len() != 2 {
		t.Fatalf("saved %d", st.len())
	}
	data, _ := st.Get(ctx, recordKey(c.baseURL, "q", "b"))
	rec, err := parseRecord(data)
	if err != nil || !bytes.Contains(rec.Request, []byte(`"create_queue":{"rate_limits":{"max_dispatches_per_second":5}}`)) {
		t.Errorf("record = %s %v", data, err)
	}

	// A store failure saves nothing and returns the error.
	st2 := newMemStore()
	c2 := New(srv.URL, "k", tinyRetry, manual(st2))
	st2.putErr = errors.New("disk on fire")
	if _, err := c2.EnqueueTasks(ctx, "q", []TaskCreate{{Path: "/a"}}); !IsCode(err, "internal") {
		t.Errorf("err = %v", err)
	}

	// Per-item errors: internal is saved, others are returned.
	s.on(batch, ok(200, map[string]any{"results": []any{
		map[string]any{"index": 0, "task": map[string]any{"id": "a", "queue": "q"}},
		map[string]any{"index": 1, "error": map[string]any{"code": "internal", "detail": "boom"}},
		map[string]any{"index": 2, "error": map[string]any{"code": "invalid_argument", "detail": "bad"}},
	}}))
	st3 := newMemStore()
	c3 := New(srv.URL, "k", tinyRetry, manual(st3))
	res, err = c3.EnqueueTasks(ctx, "q", []TaskCreate{{Path: "/a", TaskID: "a"}, {Path: "/b", TaskID: "b"}, {Path: "/c", TaskID: "c"}})
	if err != nil || len(res) != 3 {
		t.Fatalf("res = %+v %v", res, err)
	}
	if res[0].Status != EnqueueCreated || res[0].Task.ID != "a" || res[1].Status != EnqueueDeferred || !IsCode(res[1].Err, "internal") ||
		res[2].Status != EnqueueFailed || !IsCode(res[2].Err, "invalid_argument") {
		t.Errorf("res = %+v", res)
	}
	if rec := st3.only(t); rec.TaskID != "b" || !rec.MayHaveApplied {
		t.Errorf("record = %+v", rec)
	}

	// Not deferrable: returned as is.
	s.on(batch, status(400, "invalid_argument"))
	if _, err := c3.EnqueueTasks(ctx, "q", []TaskCreate{{Path: "/a"}}); !IsCode(err, "invalid_argument") {
		t.Errorf("err = %v", err)
	}
}

// --- DirectoryStore ---

func TestDirectoryStore(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "a", "b")
	st, err := NewDirectoryStore(dir, DirectoryStoreOptions{MaxRecords: 2, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, "k1", []byte(`{"x":1}`)); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if fi, _ := os.Stat(dir); fi.Mode().Perm() != 0o700 {
			t.Errorf("dir mode %v", fi.Mode().Perm())
		}
		if fi, _ := os.Stat(filepath.Join(dir, "k1.json")); fi.Mode().Perm() != 0o600 {
			t.Errorf("file mode %v", fi.Mode().Perm())
		}
	}
	if got, err := st.Get(ctx, "k1"); err != nil || string(got) != `{"x":1}` {
		t.Errorf("get = %s %v", got, err)
	}
	if got, err := st.Get(ctx, "nope"); err != nil || got != nil {
		t.Errorf("missing = %s %v", got, err)
	}
	if err := st.Put(ctx, "../x", nil); err == nil {
		t.Error("path traversal key accepted")
	}

	// Limits: count, then bytes; replacing an existing key is fine.
	if err := st.Put(ctx, "k2", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, "k3", []byte("{}")); !IsStoreFull(err) || !errors.Is(err, ErrStoreFull) {
		t.Errorf("count limit: %v", err)
	}
	if err := st.Put(ctx, "k1", bytes.Repeat([]byte("x"), 90)); err != nil {
		t.Errorf("replace: %v", err)
	}
	st.Delete(ctx, "k2")
	if err := st.Put(ctx, "k2", bytes.Repeat([]byte("x"), 20)); !IsStoreFull(err) {
		t.Errorf("byte limit: %v", err)
	}

	// Temp files are ignored; old ones are cleaned up.
	os.WriteFile(filepath.Join(dir, ".k9.abc.tmp"), []byte("partial"), 0o600)
	old := filepath.Join(dir, ".k8.abc.tmp")
	os.WriteFile(old, []byte("partial"), 0o600)
	os.Chtimes(old, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour))
	keys, err := st.List(ctx)
	if err != nil || !reflect.DeepEqual(keys, []string{"k1"}) {
		t.Errorf("list = %v %v", keys, err)
	}
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Error("old temp file kept")
	}
	if _, err := os.Stat(filepath.Join(dir, ".k9.abc.tmp")); err != nil {
		t.Error("fresh temp file removed")
	}

	// Locks.
	if ok, err := st.TryClaim(ctx, "k1", "a", time.Minute); !ok || err != nil {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if ok, _ := st.TryClaim(ctx, "k1", "b", time.Minute); ok {
		t.Error("held lock claimed")
	}
	if ok, _ := st.TryClaim(ctx, "k1", "a", time.Minute); ok {
		t.Error("held lock claimed again by its owner")
	}
	st.Release(ctx, "k1", "b") // not the owner: no effect
	if ok, _ := st.TryClaim(ctx, "k1", "b", time.Minute); ok {
		t.Error("released by non-owner")
	}
	st.Release(ctx, "k1", "a")
	if ok, _ := st.TryClaim(ctx, "k1", "b", -time.Second); !ok { // expires at once
		t.Error("claim after release failed")
	}
	if ok, _ := st.TryClaim(ctx, "k1", "c", time.Minute); !ok {
		t.Error("expired lock not taken over")
	}
	if l, _, _ := parseLock(must(os.ReadFile(filepath.Join(dir, "k1.lock")))); l.Owner != "c" {
		t.Errorf("lock owner = %s", l.Owner)
	}
	// A lock that isn't JSON expires one lease after its mtime.
	os.WriteFile(filepath.Join(dir, "k1.lock"), []byte("garbage"), 0o600)
	if ok, _ := st.TryClaim(ctx, "k1", "d", time.Minute); ok {
		t.Error("fresh non-JSON lock taken over")
	}
	os.Chtimes(filepath.Join(dir, "k1.lock"), time.Now().Add(-2*time.Minute), time.Now().Add(-2*time.Minute))
	if ok, _ := st.TryClaim(ctx, "k1", "d", time.Minute); !ok {
		t.Error("old non-JSON lock not taken over")
	}
	if err := st.Delete(ctx, "k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "k1.lock")); !errors.Is(err, os.ErrNotExist) {
		t.Error("lock not deleted with record")
	}
	if err := st.Delete(ctx, "k1"); err != nil {
		t.Errorf("delete missing: %v", err)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestDirectoryStoreAtomicWrite(t *testing.T) {
	ctx := context.Background()
	st, err := NewDirectoryStore(t.TempDir(), DirectoryStoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a := bytes.Repeat([]byte("a"), 1<<20)
	b := bytes.Repeat([]byte("b"), 1<<20)
	st.Put(ctx, "k", a)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 30; i++ {
			if i%2 == 0 {
				st.Put(ctx, "k", b)
			} else {
				st.Put(ctx, "k", a)
			}
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		got, err := st.Get(ctx, "k")
		if err != nil && runtime.GOOS == "windows" {
			continue // rename over an open file can fail transiently there
		}
		if err != nil || !(bytes.Equal(got, a) || bytes.Equal(got, b)) {
			t.Fatalf("partial read: %d bytes, %v", len(got), err)
		}
	}
}

// --- flusher ---

// flushServer is a fake pushq for flusher tests.
type flushServer struct {
	*script
	srv *httptest.Server
}

func newFlushServer(t *testing.T) *flushServer {
	s, srv := newScript(t)
	return &flushServer{s, srv}
}

func testRecord(base, id string, mod ...func(*record)) *record {
	r := &record{BaseURL: base, Queue: "q", TaskID: id, Request: json.RawMessage(`{"task_id":"` + id + `","path":"/p"}`),
		SavedAt: time.Now(), Attempts: 1, LastError: "503 Service Unavailable"}
	for _, m := range mod {
		m(r)
	}
	return r
}

type events struct {
	mu        sync.Mutex
	delivered []string
	existed   []bool
	dropped   []string
	errs      []error
}

func (e *events) opts(c *FallbackConfig) {
	c.OnDelivered = func(info FallbackInfo, task *Task, existed bool) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.delivered = append(e.delivered, info.TaskID)
		e.existed = append(e.existed, existed)
	}
	c.OnDropped = func(info FallbackInfo, reason string, err error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.dropped = append(e.dropped, info.TaskID+":"+reason)
	}
	c.OnError = func(err error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.errs = append(e.errs, err)
	}
}

func TestFlushDelivers(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, echoTask)
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	st.put(t, testRecord(c.baseURL, "t1"))
	st.put(t, testRecord(c.baseURL, "t2"))
	if n, _ := c.PendingCount(context.Background()); n != 2 {
		t.Fatalf("pending = %d", n)
	}
	rep, err := c.Flush(context.Background())
	if err != nil || rep.Delivered != 2 || rep.Remaining != 0 || st.len() != 0 {
		t.Fatalf("rep = %+v %v", rep, err)
	}
	sort.Strings(ev.delivered)
	if !reflect.DeepEqual(ev.delivered, []string{"t1", "t2"}) || ev.existed[0] || ev.existed[1] {
		t.Errorf("delivered = %v %v", ev.delivered, ev.existed)
	}
	if string(fs.body(tasksPath, 0)["path"]) != `"/p"` {
		t.Errorf("sent %v", fs.body(tasksPath, 0))
	}
}

func TestFlushStopsOnOutage(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, status(503, "unavailable"))
	st := newMemStore()
	c := New(fs.srv.URL, "k", manual(st))
	for _, id := range []string{"t1", "t2", "t3"} {
		st.put(t, testRecord(c.baseURL, id))
	}
	rep, err := c.Flush(context.Background())
	if err != nil || rep.Remaining != 3 || rep.Delivered != 0 || fs.count(tasksPath) != 1 {
		t.Fatalf("rep = %+v %v, sends %d", rep, err, fs.count(tasksPath))
	}
	updated := 0
	for _, k := range must(st.List(context.Background())) {
		r, _ := parseRecord(must(st.Get(context.Background(), k)))
		if r.Attempts == 2 {
			updated++
			if !r.MayHaveApplied || r.LastError != "503 Service Unavailable (unavailable)" {
				t.Errorf("updated record = %+v", r)
			}
		}
		if ok, _ := st.TryClaim(context.Background(), k, "other", time.Minute); !ok {
			t.Error("claim not released")
		}
	}
	if updated != 1 {
		t.Errorf("%d records updated", updated)
	}

	// Connection refused: may_have_applied stays false.
	st2 := newMemStore()
	c2 := New(closedAddr(t), "k", manual(st2))
	st2.put(t, testRecord(c2.baseURL, "t1"))
	if rep, _ := c2.Flush(context.Background()); rep.Remaining != 1 {
		t.Errorf("rep = %+v", rep)
	}
	if r := st2.only(t); r.MayHaveApplied || r.Attempts != 2 {
		t.Errorf("record = %+v", r)
	}
}

func TestFlushAuthKeeps(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, status(401, "unauthenticated"))
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	st.put(t, testRecord(c.baseURL, "t1"))
	st.put(t, testRecord(c.baseURL, "t2"))
	rep, _ := c.Flush(context.Background())
	if rep.Remaining != 2 || len(rep.Errors) != 1 || len(ev.errs) != 1 || fs.count(tasksPath) != 1 || st.len() != 2 {
		t.Errorf("rep = %+v, sends %d", rep, fs.count(tasksPath))
	}
}

func TestFlushUnknownFailureKeeps(t *testing.T) {
	fs := newFlushServer(t)
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	for _, step := range []func(http.ResponseWriter, *http.Request, map[string]json.RawMessage){
		status(501, "unimplemented"),
		func(w http.ResponseWriter, _ *http.Request, _ map[string]json.RawMessage) {
			w.WriteHeader(201)
			w.Write([]byte("{not json"))
		},
	} {
		fs.on(tasksPath, step)
		st.put(t, testRecord(c.baseURL, "t1"))
		st.put(t, testRecord(c.baseURL, "t2"))
		ev.errs = nil
		before := fs.count(tasksPath)
		rep, _ := c.Flush(context.Background())
		if rep.Remaining != 2 || rep.Dropped != 0 || rep.Delivered != 0 || len(ev.errs) != 1 || fs.count(tasksPath) != before+1 || st.len() != 2 {
			t.Errorf("rep = %+v, errs %v", rep, ev.errs)
		}
	}
}

func TestFlushRejectedDrops(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, status(400, "invalid_argument"))
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	st.put(t, testRecord(c.baseURL, "t1"))
	rep, _ := c.Flush(context.Background())
	if rep.Dropped != 1 || st.len() != 0 || !reflect.DeepEqual(ev.dropped, []string{"t1:rejected: invalid_argument"}) {
		t.Errorf("rep = %+v, dropped %v", rep, ev.dropped)
	}
}

func TestFlushConflictIsDelivered(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, status(409, "already_exists"))
	fs.on("GET /v1/queues/q/tasks/t1", ok(200, map[string]any{"id": "t1", "queue": "q"}))
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	st.put(t, testRecord(c.baseURL, "t1"))
	rep, _ := c.Flush(context.Background())
	if rep.Delivered != 1 || st.len() != 0 || !reflect.DeepEqual(ev.existed, []bool{true}) {
		t.Errorf("rep = %+v, %v", rep, ev.existed)
	}
}

func TestFlushExpiredAndMaxAge(t *testing.T) {
	fs := newFlushServer(t)
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts, func(c *FallbackConfig) { c.MaxAge = time.Hour }))
	st.put(t, testRecord(c.baseURL, "exp", func(r *record) {
		r.Request = json.RawMessage(`{"task_id":"exp","path":"/p","expires_at":"` + formatTime(time.Now().Add(-time.Second)) + `"}`)
	}))
	st.put(t, testRecord(c.baseURL, "old", func(r *record) { r.SavedAt = time.Now().Add(-2 * time.Hour) }))
	rep, _ := c.Flush(context.Background())
	sort.Strings(ev.dropped)
	if rep.Dropped != 2 || st.len() != 0 || !reflect.DeepEqual(ev.dropped, []string{"exp:expired", "old:max_age"}) {
		t.Errorf("rep = %+v, dropped %v", rep, ev.dropped)
	}
	if fs.count(tasksPath) != 0 {
		t.Error("sent a dropped record")
	}
}

func TestFlushDedupGuard(t *testing.T) {
	fs := newFlushServer(t)
	fs.on("GET /v1/queues/q/tasks/exists", ok(200, map[string]any{"id": "exists", "queue": "q"}))
	fs.on("GET /v1/queues/q/tasks/missing", status(404, "not_found"))
	fs.on("GET /v1/queues/q/tasks/down", status(503, "unavailable"))
	fs.on(tasksPath, echoTask)
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts, func(c *FallbackConfig) { c.DedupCheckAfter = time.Nanosecond }))
	applied := func(r *record) { r.MayHaveApplied = true; r.SavedAt = time.Now().Add(-time.Second) }
	st.put(t, testRecord(c.baseURL, "exists", applied))
	st.put(t, testRecord(c.baseURL, "missing", applied))
	st.put(t, testRecord(c.baseURL, "fresh", func(r *record) { r.MayHaveApplied = false }))
	rep, _ := c.Flush(context.Background())
	if rep.Delivered != 3 || fs.count(tasksPath) != 2 || fs.count("GET /v1/queues/q/tasks/fresh") != 0 {
		t.Fatalf("rep = %+v, sends %d", rep, fs.count(tasksPath))
	}
	for i, id := range ev.delivered {
		if ev.existed[i] != (id == "exists") {
			t.Errorf("%s existed = %v", id, ev.existed[i])
		}
	}
	// A failing lookup is handled like a failed send.
	st.put(t, testRecord(c.baseURL, "down", applied))
	rep, _ = c.Flush(context.Background())
	if rep.Remaining != 1 || st.only(t).Attempts != 2 || fs.count(tasksPath) != 2 {
		t.Errorf("rep = %+v", rep)
	}
}

func TestFlushSkips(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, echoTask)
	st := newMemStore()
	var ev events
	c := New(fs.srv.URL, "k", manual(st, ev.opts))
	other := st.put(t, testRecord("http://other-server", "t1"))
	held := st.put(t, testRecord(c.baseURL, "held"))
	st.TryClaim(context.Background(), held, "someone-else", time.Minute)
	st.Put(context.Background(), "badjson", []byte("{not json"))
	v2, _ := json.Marshal(map[string]any{"v": 2, "base_url": c.baseURL})
	st.Put(context.Background(), "v2", v2)
	rep, err := c.Flush(context.Background())
	if err != nil || rep.Remaining != 4 || rep.Delivered != 0 || fs.count(tasksPath) != 0 || len(ev.errs) != 2 {
		t.Fatalf("rep = %+v %v, errs %v", rep, err, ev.errs)
	}
	// Skipped records are released (the held one stays held).
	for _, k := range []string{other, "badjson", "v2"} {
		if ok, _ := st.TryClaim(context.Background(), k, "x", time.Minute); !ok {
			t.Errorf("%s not released", k)
		}
	}
}

func TestFlushConcurrentNoDoubleSend(t *testing.T) {
	var sends atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		time.Sleep(5 * time.Millisecond)
		var b map[string]any
		json.NewDecoder(r.Body).Decode(&b)
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(map[string]any{"id": b["task_id"], "queue": "q"})
	}))
	t.Cleanup(srv.Close)
	st, err := NewDirectoryStore(t.TempDir(), DirectoryStoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c := New(srv.URL, "k", manual(st))
	for i := 0; i < 20; i++ {
		r := testRecord(c.baseURL, "t"+string(rune('a'+i)))
		data, _ := r.marshal()
		st.Put(context.Background(), r.key(), data)
	}
	var wg sync.WaitGroup
	var delivered atomic.Int32
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, _ := c.Flush(context.Background())
			delivered.Add(int32(rep.Delivered))
		}()
	}
	wg.Wait()
	if sends.Load() != 20 || delivered.Load() != 20 {
		t.Errorf("sends %d, delivered %d", sends.Load(), delivered.Load())
	}
	if n, _ := c.PendingCount(context.Background()); n != 0 {
		t.Errorf("pending = %d", n)
	}
}

func TestBackgroundFlusher(t *testing.T) {
	var up atomic.Bool
	var sends atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		if !up.Load() {
			w.WriteHeader(503)
			return
		}
		var b map[string]any
		json.NewDecoder(r.Body).Decode(&b)
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(map[string]any{"id": b["task_id"], "queue": "q"})
	}))
	t.Cleanup(srv.Close)
	st := newMemStore()
	delivered := make(chan string, 10)
	c := New(srv.URL, "k", WithoutRetry(), WithFallback(FallbackConfig{Store: st, PollInterval: -1,
		OnDelivered: func(info FallbackInfo, _ *Task, _ bool) { delivered <- info.TaskID }}),
		func(c *Client) { c.fb.kick = 20 * time.Millisecond })
	defer c.Close()
	res, err := c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"})
	if err != nil || res.Status != EnqueueDeferred {
		t.Fatalf("res = %+v %v", res, err)
	}
	// The flusher retries with backoff while pushq is down...
	deadline := time.Now().Add(5 * time.Second)
	for sends.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if sends.Load() < 3 {
		t.Fatalf("flusher sent %d times", sends.Load())
	}
	// ...and delivers once it is back.
	up.Store(true)
	select {
	case id := <-delivered:
		if id != res.TaskID {
			t.Errorf("delivered %s", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("not delivered")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c.Close() // idempotent

	// After Close nothing runs.
	up.Store(false)
	n := sends.Load()
	c.Enqueue(context.Background(), "q", TaskCreate{Path: "/p"})
	time.Sleep(100 * time.Millisecond)
	if sends.Load() != n+1 {
		t.Errorf("sends after close: %d", sends.Load()-n)
	}
}

func TestBackgroundFlusherStartup(t *testing.T) {
	fs := newFlushServer(t)
	fs.on(tasksPath, echoTask)
	st := newMemStore()
	st.put(t, testRecord(strings.TrimRight(fs.srv.URL, "/"), "t1"))
	done := make(chan struct{})
	c := New(fs.srv.URL, "k", WithFallback(FallbackConfig{Store: st,
		OnDelivered: func(FallbackInfo, *Task, bool) { close(done) }}))
	defer c.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("startup pass did not deliver")
	}
}
