package dispatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/blissfulrays/pushq/internal/metrics"
	"github.com/blissfulrays/pushq/internal/store"
	"github.com/blissfulrays/pushq/internal/store/sqlite"
)

// fakeEnv runs a dispatcher on a fake clock against a real SQLite store and
// an HTTP receiver. HTTP happens in real time; every scheduling decision
// (cooldowns, rates, retries, expiry) uses the fake clock, so hours pass in
// one Advance.
type fakeEnv struct {
	t   *testing.T
	ctx context.Context
	st  *sqlite.Store
	fc  *clockwork.FakeClock
	d   *Dispatcher
	srv *httptest.Server

	mu      sync.Mutex
	reqs    []fakeReq
	counts  map[string]int
	handler func(task string, n int, r *http.Request, w http.ResponseWriter)
}

type fakeReq struct {
	task    string
	at      time.Time // fake clock
	attempt string    // X-Pushq-Attempt
	dlq     bool
}

var fakeT0 = time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)

func newFakeEnv(t *testing.T) *fakeEnv {
	t.Helper()
	st, err := sqlite.Open("sqlite:" + filepath.Join(t.TempDir(), "f.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	if err := st.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	e := &fakeEnv{t: t, ctx: context.Background(), st: st, fc: clockwork.NewFakeClockAt(fakeT0), counts: map[string]int{}}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		task := r.Header.Get("X-Pushq-Task-Id")
		dlq := r.Header.Get("X-Pushq-Deadletter-Source-Queue") != ""
		e.mu.Lock()
		e.counts[task]++
		n := e.counts[task]
		e.reqs = append(e.reqs, fakeReq{task: task, at: e.fc.Now(), attempt: r.Header.Get("X-Pushq-Attempt"), dlq: dlq})
		h := e.handler
		e.mu.Unlock()
		if h != nil && !dlq {
			h(task, n, r, w)
			return
		}
		w.WriteHeader(200)
	}))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *fakeEnv) queue(name string, edit func(u *store.QueueUpsert)) store.Queue {
	e.t.Helper()
	u := store.QueueUpsert{Name: name, RateLimits: store.DefaultRateLimits(), Retry: store.DefaultRetryConfig(),
		Target: store.HTTPTarget{BaseURL: e.srv.URL}}
	if edit != nil {
		edit(&u)
	}
	q, err := e.st.CreateQueue(e.ctx, u, e.fc.Now())
	if err != nil {
		e.t.Fatal(err)
	}
	return q
}

func (e *fakeEnv) task(queue, id string, edit func(nt *store.NewTask)) {
	e.t.Helper()
	nt := store.NewTask{Queue: queue, ID: id, URL: "/hook", ScheduleTime: e.fc.Now()}
	if edit != nil {
		edit(&nt)
	}
	if _, err := e.st.CreateTask(e.ctx, nt, e.fc.Now()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *fakeEnv) start(opts Options) {
	opts.Clock = e.fc
	if opts.GlobalConcurrency == 0 {
		opts.GlobalConcurrency = 16
	}
	e.d = New(e.st, opts, quietLog(), metrics.New())
	e.d.Start(context.Background())
	e.t.Cleanup(e.d.Stop)
	e.settle()
}

// settle waits until no delivery is in flight and the dispatcher loop is
// idle on its (fake) timer, so the next Advance acts on a stable state.
func (e *fakeEnv) settle() {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	stable := 0
	last := -1
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		blocked := e.fc.BlockUntilContext(ctx, 1) == nil
		cancel()
		n := e.count("")
		if blocked && gaugeValue(e.d.met.Inflight) == 0 && n == last {
			if stable++; stable >= 3 {
				return
			}
		} else {
			stable = 0
		}
		last = n
		time.Sleep(5 * time.Millisecond)
	}
	e.t.Fatal("dispatcher did not settle")
}

func (e *fakeEnv) advance(d time.Duration) {
	e.t.Helper()
	e.fc.Advance(d)
	e.settle()
}

func (e *fakeEnv) count(task string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if task == "" {
		return len(e.reqs)
	}
	return e.counts[task]
}

func (e *fakeEnv) requests() []fakeReq {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]fakeReq(nil), e.reqs...)
}

func (e *fakeEnv) getQueue(name string) store.Queue {
	e.t.Helper()
	q, err := e.st.GetQueue(e.ctx, name)
	if err != nil {
		e.t.Fatal(err)
	}
	return q
}

func (e *fakeEnv) getTask(queue, id string) store.Task {
	e.t.Helper()
	task, err := e.st.GetTask(e.ctx, queue, id, store.ViewFull)
	if err != nil {
		e.t.Fatal(err)
	}
	return task
}

func retryAfter(secs int, factor string) func(string, int, *http.Request, http.ResponseWriter) {
	return func(_ string, _ int, _ *http.Request, w http.ResponseWriter) {
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		if factor != "" {
			w.Header().Set(RateFactorHeader, factor)
		}
		w.WriteHeader(429)
	}
}

// --- Feature 1: long Retry-After cooldowns ---

func TestLongRetryAfterStopsQueueAndRetriesSameTask(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if task == "a" && n == 1 {
			retryAfter(1800, "")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("acct", func(u *store.QueueUpsert) {
		u.Retry.MaxCooldown = time.Hour
		u.Retry.RetryAfterUncounted = true
		u.RateLimits.MaxConcurrentDispatches = 10
	})
	e.task("acct", "a", nil)
	e.start(Options{})

	if e.count("a") != 1 {
		t.Fatalf("a delivered %d times", e.count("a"))
	}
	q := e.getQueue("acct")
	if q.Throttle.CooldownUntil == nil || !q.Throttle.CooldownUntil.Equal(fakeT0.Add(1800*time.Second)) ||
		q.Throttle.CooldownStatus != 429 || q.Throttle.CooldownTaskID != "a" {
		t.Fatalf("cooldown = %+v", q.Throttle)
	}
	a := e.getTask("acct", "a")
	if a.State != store.TaskPending || a.DispatchCount != 0 || a.RetryAfterRetries != 1 ||
		!a.ScheduleTime.Equal(fakeT0.Add(1800*time.Second)) {
		t.Fatalf("a after 429: state=%s dispatch=%d retry_after=%d sched=%v", a.State, a.DispatchCount, a.RetryAfterRetries, a.ScheduleTime)
	}

	// The whole queue stops: a task enqueued now waits for the cooldown.
	e.task("acct", "b", nil)
	e.settle()
	e.advance(1799 * time.Second)
	if n := e.count(""); n != 1 {
		t.Fatalf("%d deliveries during the cooldown", n)
	}

	e.advance(2 * time.Second)
	if e.count("a") != 2 || e.count("b") != 1 {
		t.Fatalf("after cooldown: a=%d b=%d", e.count("a"), e.count("b"))
	}
	for _, r := range e.requests() {
		if r.task == "a" && r.attempt != "1" {
			t.Fatalf("uncounted retry changed X-Pushq-Attempt to %s", r.attempt)
		}
		if r.at.Before(fakeT0.Add(1800*time.Second)) && r.task == "b" {
			t.Fatalf("b delivered during the cooldown at %v", r.at)
		}
	}
	if a := e.getTask("acct", "a"); a.State != store.TaskSucceeded || a.DispatchCount != 1 || a.RetryAfterRetries != 1 {
		t.Fatalf("a final: state=%s dispatch=%d retry_after=%d", a.State, a.DispatchCount, a.RetryAfterRetries)
	}
}

// With no new fields set, Retry-After behaves exactly as before: the queue
// pauses at most 30 s, the attempt counts, and the task waits
// min(Retry-After, max_backoff).
func TestRetryAfterDefaultsUnchanged(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if n == 1 {
			retryAfter(60, "")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("q", nil)
	e.task("q", "a", nil)
	e.start(Options{})

	q := e.getQueue("q")
	if q.Throttle.CooldownUntil == nil || !q.Throttle.CooldownUntil.Equal(fakeT0.Add(30*time.Second)) {
		t.Fatalf("default cooldown = %v, want 30s", q.Throttle.CooldownUntil)
	}
	a := e.getTask("q", "a")
	if a.DispatchCount != 1 || a.RetryAfterRetries != 0 || !a.ScheduleTime.Equal(fakeT0.Add(60*time.Second)) {
		t.Fatalf("task: dispatch=%d retry_after=%d sched=%v", a.DispatchCount, a.RetryAfterRetries, a.ScheduleTime)
	}
	// Another task runs once the 30 s cooldown is over.
	e.task("q", "b", nil)
	e.settle()
	e.advance(31 * time.Second)
	if e.count("b") != 1 || e.count("a") != 1 {
		t.Fatalf("at 31s: a=%d b=%d", e.count("a"), e.count("b"))
	}
	e.advance(30 * time.Second)
	if e.count("a") != 2 {
		t.Fatalf("a not retried at 60s")
	}
	if a := e.getTask("q", "a"); a.DispatchCount != 2 {
		t.Fatalf("Retry-After did not count as an attempt: dispatch_count=%d", a.DispatchCount)
	}
}

func TestMaxRetryAfterRetriesEnforced(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = retryAfter(10, "")
	e.queue("dead", nil)
	e.queue("acct", func(u *store.QueueUpsert) {
		u.Retry.RetryAfterUncounted = true
		u.Retry.MaxRetryAfterRetries = 2
		u.Retry.MaxAttempts = 1 // uncounted retries go past it
		u.DeadLetterQueue = "dead"
	})
	e.task("acct", "a", nil)
	e.start(Options{})
	for i := 0; i < 4; i++ {
		e.advance(11 * time.Second)
	}
	var originals int
	var dlq bool
	for _, r := range e.requests() {
		if r.dlq {
			dlq = true
		} else {
			originals++
		}
	}
	if originals != 3 {
		t.Fatalf("delivered %d times, want 3 (1 + 2 uncounted retries)", originals)
	}
	a := e.getTask("acct", "a")
	if a.State != store.TaskFailed || a.RetryAfterRetries != 2 || a.DispatchCount != 1 {
		t.Fatalf("a: state=%s retry_after=%d dispatch=%d", a.State, a.RetryAfterRetries, a.DispatchCount)
	}
	if !dlq {
		t.Fatal("not dead-lettered")
	}
	tasks, _, err := e.st.ListTasks(e.ctx, store.ListTasksOpts{Queue: "dead", View: store.ViewFull})
	if err != nil || len(tasks) != 1 || tasks[0].Headers["X-Pushq-Deadletter-Reason"] != "retry_after_limit" {
		t.Fatalf("dead letter: %+v err=%v", tasks, err)
	}
}

// Several 429s at once extend the cooldown to the latest end, whatever
// order they finish in.
func TestOverlappingRetryAftersExtendCooldown(t *testing.T) {
	e := newFakeEnv(t)
	var arrived sync.WaitGroup
	arrived.Add(3)
	secs := map[string]int{"a": 100, "b": 300, "c": 200}
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if n == 1 {
			arrived.Done()
			arrived.Wait() // all three in flight together
			retryAfter(secs[task], "")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("acct", func(u *store.QueueUpsert) {
		u.Retry.MaxCooldown = time.Hour
		u.RateLimits.MaxConcurrentDispatches = 3
	})
	for _, id := range []string{"a", "b", "c"} {
		e.task("acct", id, nil)
	}
	e.start(Options{})

	q := e.getQueue("acct")
	if q.Throttle.CooldownUntil == nil || !q.Throttle.CooldownUntil.Equal(fakeT0.Add(300*time.Second)) || q.Throttle.CooldownTaskID != "b" {
		t.Fatalf("cooldown = %v (task %s), want +300s from b", q.Throttle.CooldownUntil, q.Throttle.CooldownTaskID)
	}
	// Every task waits for the latest end: nothing at 299 s, all at 300 s.
	e.advance(299 * time.Second)
	if n := e.count(""); n != 3 {
		t.Fatalf("%d deliveries before the cooldown ended", n)
	}
	e.advance(2 * time.Second)
	if n := e.count(""); n != 6 {
		t.Fatalf("%d deliveries after the cooldown, want 6", n)
	}
}

func TestResumeEndsCooldown(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if n == 1 {
			retryAfter(1800, "")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("acct", func(u *store.QueueUpsert) { u.Retry.MaxCooldown = time.Hour })
	e.task("acct", "a", nil)
	e.start(Options{})
	if !e.getQueue("acct").CoolingDown(e.fc.Now()) {
		t.Fatal("no cooldown")
	}

	if _, err := e.st.SetQueueState(e.ctx, "acct", store.QueueRunning, e.fc.Now()); err != nil {
		t.Fatal(err)
	}
	e.settle()
	if e.count("a") != 2 {
		t.Fatalf(":resume did not end the cooldown (a delivered %d times)", e.count("a"))
	}
}

func TestPauseAndCooldownAreIndependent(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if n == 1 {
			retryAfter(100, "")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("acct", func(u *store.QueueUpsert) { u.Retry.MaxCooldown = time.Hour })
	e.task("acct", "a", nil)
	e.start(Options{})

	if _, err := e.st.SetQueueState(e.ctx, "acct", store.QueuePaused, e.fc.Now()); err != nil {
		t.Fatal(err)
	}
	e.settle()
	if !e.getQueue("acct").CoolingDown(e.fc.Now()) {
		t.Fatal("pausing ended the cooldown")
	}
	e.advance(200 * time.Second)
	if e.count("a") != 1 || e.getQueue("acct").State != store.QueuePaused {
		t.Fatalf("paused queue delivered after its cooldown ended (a=%d)", e.count("a"))
	}
	if _, err := e.st.SetQueueState(e.ctx, "acct", store.QueueRunning, e.fc.Now()); err != nil {
		t.Fatal(err)
	}
	e.settle()
	if e.count("a") != 2 {
		t.Fatalf("not delivered after resume (a=%d)", e.count("a"))
	}
}

// --- Feature 2: rate factor ---

// A factor halves the rate until the override expires, then the base rate
// comes back; during the cooldown nothing is delivered and afterwards there
// is no burst beyond the configured one.
func TestRateFactorHalvesThenRestores(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if task == "first" && n == 1 {
			retryAfter(5, "0.5")("", 0, r, w)
			return
		}
		w.WriteHeader(200)
	}
	e.queue("acct", func(u *store.QueueUpsert) {
		u.RateLimits = store.RateLimits{MaxDispatchesPerSecond: 1, MaxBurstSize: 1, MaxConcurrentDispatches: 10,
			OverrideDuration: 60 * time.Second}
		u.Retry.MaxCooldown = time.Minute
	})
	e.task("acct", "first", nil)
	e.start(Options{})

	q := e.getQueue("acct")
	if eff := q.EffectiveRateLimits(e.fc.Now()); eff.MaxDispatchesPerSecond != 0.5 || eff.MaxBurstSize != 1 {
		t.Fatalf("effective after factor: %+v", eff)
	}
	if o := q.Throttle.RateOverride; o == nil || o.Source != store.OverrideSourceResponse || !o.ExpiresAt.Equal(fakeT0.Add(time.Minute)) {
		t.Fatalf("override: %+v", o)
	}
	for i := 0; i < 80; i++ {
		e.task("acct", "t"+strconv.Itoa(i), nil)
	}
	e.settle()
	for i := 0; i < 90; i++ {
		e.advance(time.Second)
	}
	in := func(from, to time.Duration) int {
		n := 0
		for _, r := range e.requests() {
			if !r.at.Before(fakeT0.Add(from)) && r.at.Before(fakeT0.Add(to)) {
				n++
			}
		}
		return n
	}
	if n := in(0, 5*time.Second); n != 1 {
		t.Fatalf("%d deliveries during the 5s cooldown, want only the first 429", n)
	}
	if n := in(5*time.Second, 6*time.Second); n > 1 {
		t.Fatalf("burst of %d when the cooldown ended (burst is 1)", n)
	}
	if n := in(10*time.Second, 50*time.Second); n < 19 || n > 21 {
		t.Fatalf("%d deliveries in 40s at the halved rate, want ~20", n)
	}
	if n := in(61*time.Second, 81*time.Second); n < 19 || n > 21 {
		t.Fatalf("%d deliveries in 20s after the override expired, want ~20 (base 1/s)", n)
	}
}

// Parallel 429s carrying a factor halve the rate once; a later hit (after
// the cooldown) compounds.
func TestParallelRateFactorsApplyOnce(t *testing.T) {
	e := newFakeEnv(t)
	var arrived sync.WaitGroup
	arrived.Add(3)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		switch {
		case n == 1:
			arrived.Done()
			arrived.Wait()
			retryAfter(10, "0.5")("", 0, r, w)
		case task == "a" && n == 2:
			retryAfter(10, "0.5")("", 0, r, w)
		default:
			w.WriteHeader(200)
		}
	}
	e.queue("acct", func(u *store.QueueUpsert) {
		u.RateLimits.SetPerHour(36000) // 10/s: burst 10, so all three start together
		u.RateLimits.MaxConcurrentDispatches = 3
		u.Retry.MaxCooldown = time.Minute
	})
	for _, id := range []string{"a", "b", "c"} {
		e.task("acct", id, nil)
	}
	e.start(Options{})
	if got := e.getQueue("acct").EffectiveRateLimits(e.fc.Now()).MaxDispatchesPerHour; got != 18000 {
		t.Fatalf("three parallel factors: rate %d/h, want 18000 (halved once)", got)
	}
	for i := 0; i < 30; i++ {
		e.advance(time.Second)
	}
	if got := e.getQueue("acct").EffectiveRateLimits(e.fc.Now()).MaxDispatchesPerHour; got != 9000 {
		t.Fatalf("second hit after the cooldown: rate %d/h, want 9000", got)
	}
}

// --- Feature 3: expiry ---

func TestRetryPastExpiryExpires(t *testing.T) {
	e := newFakeEnv(t)
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		if task == "cooldown" {
			retryAfter(1000, "")("", 0, r, w)
			return
		}
		w.WriteHeader(500)
	}
	e.queue("dead", nil)
	e.queue("acct", func(u *store.QueueUpsert) {
		u.Retry.MinBackoff = 100 * time.Second
		u.Retry.MaxBackoff = time.Hour
		u.Retry.MaxCooldown = time.Hour
		u.RateLimits.MaxConcurrentDispatches = 2
		u.DeadLetterQueue = "dead"
	})
	exp := fakeT0.Add(50 * time.Second)
	e.task("acct", "backoff", func(nt *store.NewTask) { nt.ExpiresAt = &exp })
	e.start(Options{})

	b := e.getTask("acct", "backoff")
	if b.State != store.TaskExpired || b.DispatchCount != 1 || b.FinishedAt == nil {
		t.Fatalf("backoff past expiry: state=%s dispatch=%d", b.State, b.DispatchCount)
	}

	// A cooldown that ends after expires_at expires the task too.
	exp2 := e.fc.Now().Add(500 * time.Second)
	e.task("acct", "cooldown", func(nt *store.NewTask) { nt.ExpiresAt = &exp2 })
	e.settle()
	if c := e.getTask("acct", "cooldown"); c.State != store.TaskExpired {
		t.Fatalf("cooldown past expiry: state=%s", c.State)
	}
	dead, _, err := e.st.ListTasks(e.ctx, store.ListTasksOpts{Queue: "dead", View: store.ViewFull})
	if err != nil || len(dead) != 2 {
		t.Fatalf("dead letters: %d err=%v", len(dead), err)
	}
	for _, d := range dead {
		if d.Headers["X-Pushq-Deadletter-Reason"] != "expired" || d.ExpiresAt != nil {
			t.Fatalf("dead letter: %+v", d.Headers)
		}
	}
}

func TestUndeliveredTaskExpires(t *testing.T) {
	e := newFakeEnv(t)
	e.queue("acct", nil)
	if _, err := e.st.SetQueueState(e.ctx, "acct", store.QueuePaused, e.fc.Now()); err != nil {
		t.Fatal(err)
	}
	exp := fakeT0.Add(10 * time.Second)
	e.task("acct", "a", func(nt *store.NewTask) { nt.ExpiresAt = &exp })
	e.task("acct", "b", nil)
	e.start(Options{SweepInterval: 5 * time.Second})
	e.advance(6 * time.Second)
	if a := e.getTask("acct", "a"); a.State != store.TaskPending {
		t.Fatalf("expired early: %s", a.State)
	}
	e.advance(5 * time.Second) // sweep at 10 s
	if a := e.getTask("acct", "a"); a.State != store.TaskExpired || a.DispatchCount != 0 {
		t.Fatalf("a: state=%s dispatch=%d", a.State, a.DispatchCount)
	}
	if _, err := e.st.SetQueueState(e.ctx, "acct", store.QueueRunning, e.fc.Now()); err != nil {
		t.Fatal(err)
	}
	e.settle()
	if e.count("a") != 0 || e.count("b") != 1 {
		t.Fatalf("after resume: a=%d b=%d", e.count("a"), e.count("b"))
	}
}

func TestInflightDeliveryFinishesPastExpiry(t *testing.T) {
	e := newFakeEnv(t)
	release := make(chan struct{})
	arrived := make(chan struct{})
	e.handler = func(task string, n int, r *http.Request, w http.ResponseWriter) {
		close(arrived)
		<-release
		w.WriteHeader(200)
	}
	e.queue("acct", nil)
	exp := fakeT0.Add(5 * time.Second)
	e.task("acct", "a", func(nt *store.NewTask) { nt.ExpiresAt = &exp })
	e.d = New(e.st, Options{Clock: e.fc, SweepInterval: time.Second}, quietLog(), metrics.New())
	e.d.Start(context.Background())
	t.Cleanup(e.d.Stop)
	<-arrived
	e.fc.Advance(30 * time.Second) // well past expires_at while in flight
	time.Sleep(50 * time.Millisecond)
	close(release)
	e.settle()
	if a := e.getTask("acct", "a"); a.State != store.TaskSucceeded {
		t.Fatalf("in-flight delivery: state=%s", a.State)
	}
}
