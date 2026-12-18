package pushq

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"
)

// FallbackConfig turns on the fallback store (see WithFallback).
type FallbackConfig struct {
	// Store keeps the tasks that couldn't be created (required):
	// a DirectoryStore, an s3store.Store, or your own.
	Store Store
	// MaxAge drops records older than this (default 24h).
	MaxAge time.Duration
	// PollInterval is how often the background flusher looks for records
	// while idle (default 60s). Negative turns periodic polling off: it then
	// runs only at startup and after a deferral.
	PollInterval time.Duration
	// DedupCheckAfter: a record older than this whose create may have
	// reached pushq is looked up (GetTask) before it is sent again
	// (default 50m).
	DedupCheckAfter time.Duration
	// DisableAutoFlush turns the background flusher off; call Flush
	// yourself.
	DisableAutoFlush bool

	// Callbacks (all optional). A panic in one is recovered and ignored.

	// OnDeferred is called when Enqueue saves a task instead of failing;
	// err is the pushq error that caused it.
	OnDeferred func(info FallbackInfo, err error)
	// OnDelivered is called when a saved task reaches pushq. task is nil
	// if it already existed and couldn't be fetched.
	OnDelivered func(info FallbackInfo, task *Task, alreadyExisted bool)
	// OnDropped is called when a record is deleted unsent: reason is
	// "expired", "max_age" or "rejected: <code>" (err is then the
	// rejection).
	OnDropped func(info FallbackInfo, reason string, err error)
	// OnError reports store and flusher errors.
	OnError func(err error)
}

// FallbackInfo describes a saved task.
type FallbackInfo struct {
	Queue    string
	TaskID   string
	SavedAt  time.Time
	Attempts int
	// Key is the record's store key.
	Key string
}

// WithFallback saves tasks that Enqueue/EnqueueTasks couldn't create
// because pushq was unreachable or failing (after the client's retries) in
// cfg.Store, and sends them later. New panics if cfg.Store is nil. Call
// Close to stop the background flusher.
func WithFallback(cfg FallbackConfig) Option {
	return func(c *Client) {
		if cfg.Store == nil {
			panic("pushq: WithFallback needs a Store")
		}
		if cfg.MaxAge <= 0 {
			cfg.MaxAge = 24 * time.Hour
		}
		if cfg.PollInterval == 0 {
			cfg.PollInterval = 60 * time.Second
		}
		if cfg.DedupCheckAfter <= 0 {
			cfg.DedupCheckAfter = 50 * time.Minute
		}
		c.fb = &fallback{
			cfg:     cfg,
			owner:   randomHex(8),
			kick:    time.Second,
			passSem: make(chan struct{}, 1),
			wake:    make(chan struct{}, 1),
			stop:    make(chan struct{}),
			done:    make(chan struct{}),
		}
	}
}

const (
	claimLease     = 60 * time.Second
	maxPassRecords = 500
	storeTimeout   = 30 * time.Second
)

type fallback struct {
	cfg   FallbackConfig
	owner string
	// kick is the wait before the background pass after a deferral, and
	// the first backoff step.
	kick      time.Duration
	passSem   chan struct{}
	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	started   bool
	closeOnce sync.Once
}

// start runs the background flusher if it is enabled.
func (c *Client) startFallback() {
	if c.fb == nil || c.fb.cfg.DisableAutoFlush {
		return
	}
	c.fb.started = true
	go c.flushLoop()
}

// Close stops the background flusher, letting a record being sent finish.
// It doesn't close the store. It is a no-op without WithFallback.
func (c *Client) Close() error {
	if c.fb == nil || !c.fb.started {
		return nil
	}
	c.fb.closeOnce.Do(func() { close(c.fb.stop) })
	<-c.fb.done
	return nil
}

// --- records ---

// record is a saved task, format v1 (shared by every pushq SDK).
type record struct {
	BaseURL        string
	Queue          string
	TaskID         string
	Request        json.RawMessage
	SavedAt        time.Time
	MayHaveApplied bool
	Attempts       int
	LastError      string
	extra          map[string]json.RawMessage // unknown fields, kept on rewrite
}

type recordWire struct {
	V              int             `json:"v"`
	BaseURL        string          `json:"base_url"`
	Queue          string          `json:"queue"`
	TaskID         string          `json:"task_id"`
	Request        json.RawMessage `json:"request"`
	SavedAt        string          `json:"saved_at"`
	MayHaveApplied bool            `json:"may_have_applied"`
	Attempts       int             `json:"attempts"`
	LastError      string          `json:"last_error"`
}

var recordFields = []string{"v", "base_url", "queue", "task_id", "request", "saved_at", "may_have_applied", "attempts", "last_error"}

// recordKey is the store key: the first 32 hex chars of
// SHA-256(base_url "\n" queue "\n" task_id).
func recordKey(baseURL, queue, taskID string) string {
	sum := sha256.Sum256([]byte(baseURL + "\n" + queue + "\n" + taskID))
	return hex.EncodeToString(sum[:])[:32]
}

func (r *record) key() string { return recordKey(r.BaseURL, r.Queue, r.TaskID) }

func (r *record) info(key string) FallbackInfo {
	return FallbackInfo{Queue: r.Queue, TaskID: r.TaskID, SavedAt: r.SavedAt, Attempts: r.Attempts, Key: key}
}

// formatTime is RFC 3339 in UTC with at most millisecond precision.
func formatTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.999Z07:00") }

func parseRecord(data []byte) (*record, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("invalid record: %w", err)
	}
	var v int
	if err := json.Unmarshal(raw["v"], &v); err != nil || v != 1 {
		return nil, fmt.Errorf("unsupported record version %s", raw["v"])
	}
	var w recordWire
	if err := json.Unmarshal(data, &w); err != nil {
		return nil, fmt.Errorf("invalid record: %w", err)
	}
	var req map[string]json.RawMessage
	if w.BaseURL == "" || w.Queue == "" || w.TaskID == "" || json.Unmarshal(w.Request, &req) != nil || req == nil {
		return nil, errors.New("invalid record: base_url, queue, task_id and request are required")
	}
	saved, err := time.Parse(time.RFC3339Nano, w.SavedAt)
	if err != nil {
		return nil, fmt.Errorf("invalid record saved_at: %w", err)
	}
	r := &record{BaseURL: w.BaseURL, Queue: w.Queue, TaskID: w.TaskID, Request: w.Request, SavedAt: saved,
		MayHaveApplied: w.MayHaveApplied, Attempts: w.Attempts, LastError: w.LastError}
	for _, f := range recordFields {
		delete(raw, f)
	}
	if len(raw) > 0 {
		r.extra = raw
	}
	return r, nil
}

func (r *record) marshal() ([]byte, error) {
	m := map[string]any{}
	for k, v := range r.extra {
		m[k] = v
	}
	m["v"] = 1
	m["base_url"] = r.BaseURL
	m["queue"] = r.Queue
	m["task_id"] = r.TaskID
	m["request"] = r.Request
	m["saved_at"] = formatTime(r.SavedAt)
	m["may_have_applied"] = r.MayHaveApplied
	m["attempts"] = r.Attempts
	m["last_error"] = r.LastError
	return json.Marshal(m)
}

// expiresAt is request.expires_at, if set.
func (r *record) expiresAt() (time.Time, bool) {
	var req struct {
		ExpiresAt string `json:"expires_at"`
	}
	if json.Unmarshal(r.Request, &req) != nil || req.ExpiresAt == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, req.ExpiresAt)
	return t, err == nil
}

// newRecord builds the record for a create request (wire, as sent). Relative
// timing becomes absolute from the first attempt's time, so a late replay
// keeps the caller's intent.
func (c *Client) newRecord(queue, taskID string, wire map[string]any, first time.Time, reached bool, attempts int, cause error) (*record, error) {
	req := make(map[string]any, len(wire)+1)
	for k, v := range wire {
		req[k] = v
	}
	req["task_id"] = taskID
	if d, ok := req["delay_seconds"].(float64); ok {
		delete(req, "delay_seconds")
		req["schedule_time"] = formatTime(first.Add(seconds(d)))
	}
	if d, ok := req["expire_after_seconds"].(float64); ok {
		delete(req, "expire_after_seconds")
		req["expires_at"] = formatTime(first.Add(seconds(d)))
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	return &record{BaseURL: c.baseURL, Queue: queue, TaskID: taskID, Request: body, SavedAt: time.Now(),
		MayHaveApplied: reached, Attempts: attempts, LastError: lastErrorString(cause)}, nil
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// lastErrorString summarises err for a record: status and code for API
// errors (never a response or request body), a truncated message otherwise.
func lastErrorString(err error) string {
	if err == nil {
		return ""
	}
	var pe *Error
	if asErr(err, &pe) {
		s := fmt.Sprintf("%d %s", pe.Status, http.StatusText(pe.Status))
		if pe.Code != "" && pe.Code != "internal" {
			s += " (" + pe.Code + ")"
		}
		return s
	}
	s := err.Error()
	if len(s) > 200 {
		s = s[:200]
		for !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	return s
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// --- enqueue ---

// EnqueueStatus says what Enqueue did with a task.
type EnqueueStatus string

const (
	// EnqueueCreated: pushq created the task.
	EnqueueCreated EnqueueStatus = "created"
	// EnqueueDeferred: pushq was unreachable or failing; the task was saved
	// in the fallback store and will be sent later.
	EnqueueDeferred EnqueueStatus = "deferred"
	// EnqueueFailed: EnqueueTasks only, the item was rejected (Err).
	EnqueueFailed EnqueueStatus = "error"
)

// EnqueueResult is the outcome of Enqueue, or of one EnqueueTasks item.
type EnqueueResult struct {
	Status EnqueueStatus
	// TaskID is the task's id (generated if the TaskCreate had none).
	TaskID string
	// Task is set when Status is EnqueueCreated.
	Task *Task
	// Err is the pushq error that caused the deferral (EnqueueDeferred) or
	// the item's error (EnqueueFailed; a per-item *Error has Status 0).
	Err error
}

// FallbackError is returned by Enqueue/EnqueueTasks when the task couldn't
// be created and couldn't be saved in the fallback store either. It unwraps
// to both errors: errors.As(err, &pushqErr) finds the pushq error and
// IsStoreFull(err) tells a full store.
type FallbackError struct {
	// Err is the error the create failed with.
	Err error
	// StoreErr is the store's error.
	StoreErr error
}

func (e *FallbackError) Error() string {
	return e.Err.Error() + " (fallback store: " + e.StoreErr.Error() + ")"
}

func (e *FallbackError) Unwrap() []error { return []error{e.Err, e.StoreErr} }

// Enqueue creates a task like CreateTask, but when it fails because pushq is
// unreachable or failing (transport error, 429, 500, 502, 503 or 504 after
// the client's retries) and WithFallback is set, it saves the task and
// returns EnqueueDeferred instead of the error; the task is sent later.
// Other errors (other 4xx, validation, ctx cancelled) are returned as by
// CreateTask. A task without TaskID always gets a generated UUIDv7, even
// with retries off, so a replay can't duplicate it. Without WithFallback it
// behaves like CreateTask.
func (c *Client) Enqueue(ctx context.Context, queue string, t TaskCreate) (EnqueueResult, error) {
	if err := validateTaskCreate(t); err != nil {
		return EnqueueResult{}, err
	}
	if t.CreateQueue != nil {
		if err := patchOnly(*t.CreateQueue); err != nil {
			return EnqueueResult{}, err
		}
	}
	if t.TaskID == "" {
		id, err := newUUIDv7()
		if err != nil {
			return EnqueueResult{}, err
		}
		t.TaskID = id
	}
	first := time.Now()
	task, r, err := c.createTask(ctx, queue, t)
	if err == nil {
		return EnqueueResult{Status: EnqueueCreated, TaskID: t.TaskID, Task: task}, nil
	}
	if c.fb == nil || !deferrable(err, r) {
		return EnqueueResult{}, err
	}
	cause := deferralCause(err, r)
	rec, rerr := c.newRecord(queue, t.TaskID, taskCreateWire(t), first, r.reached, r.attempts, cause)
	if rerr == nil {
		rerr = c.fb.save(ctx, rec)
	}
	if rerr != nil {
		c.fb.onError(rerr)
		return EnqueueResult{}, &FallbackError{Err: err, StoreErr: rerr}
	}
	c.fb.deferred(rec, cause)
	return EnqueueResult{Status: EnqueueDeferred, TaskID: t.TaskID, Err: cause}, nil
}

// deferralCause is the pushq error behind a deferrable failure (the last
// attempt's, if the call ended at the ctx deadline while waiting to retry).
func deferralCause(err error, r callResult) error {
	if errors.Is(err, context.DeadlineExceeded) && r.lastErr != nil {
		return r.lastErr
	}
	return err
}

// EnqueueTasks creates tasks like CreateTasks, with Enqueue's fallback: if
// the whole request fails because pushq is unreachable or failing, every
// task is saved (EnqueueDeferred); items that fail with code "internal" are
// saved too. Other item errors are EnqueueFailed. Results are in input
// order. Tasks without TaskID always get a generated UUIDv7.
func (c *Client) EnqueueTasks(ctx context.Context, queue string, tasks []TaskCreate, opts ...CreateTasksOption) ([]EnqueueResult, error) {
	first := time.Now()
	results, sent, err := c.createTasks(ctx, queue, tasks, true, opts...)
	if err != nil {
		if sent == nil || c.fb == nil || !deferrable(err, sent.call) {
			return nil, err
		}
		cause := deferralCause(err, sent.call)
		out := make([]EnqueueResult, len(tasks))
		recs := make([]*record, len(tasks))
		for i := range tasks {
			rec, rerr := c.newRecord(queue, sent.ids[i], batchItemWire(sent, i), first, sent.call.reached, sent.call.attempts, cause)
			if rerr == nil {
				rerr = c.fb.save(ctx, rec)
			}
			if rerr != nil {
				// All or nothing: the caller gets the error and may retry.
				for _, saved := range recs[:i] {
					c.fb.cfg.Store.Delete(context.WithoutCancel(ctx), saved.key())
				}
				c.fb.onError(rerr)
				return nil, &FallbackError{Err: err, StoreErr: rerr}
			}
			recs[i] = rec
			out[i] = EnqueueResult{Status: EnqueueDeferred, TaskID: sent.ids[i], Err: cause}
		}
		for _, rec := range recs {
			c.fb.deferred(rec, cause)
		}
		return out, nil
	}
	out := make([]EnqueueResult, len(tasks))
	for i := range out {
		out[i] = EnqueueResult{Status: EnqueueFailed, TaskID: sent.ids[i], Err: errors.New("pushq: no result for this item")}
	}
	for _, br := range results {
		i := br.Index
		if i < 0 || i >= len(out) {
			continue
		}
		if br.Error == nil {
			out[i] = EnqueueResult{Status: EnqueueCreated, TaskID: sent.ids[i], Task: br.Task}
			if br.Task != nil && br.Task.ID != "" {
				out[i].TaskID = br.Task.ID
			}
			continue
		}
		pe := &Error{Code: br.Error.Code, Detail: br.Error.Detail}
		out[i] = EnqueueResult{Status: EnqueueFailed, TaskID: sent.ids[i], Err: pe}
		if br.Error.Code != "internal" || c.fb == nil {
			continue
		}
		rec, rerr := c.newRecord(queue, sent.ids[i], batchItemWire(sent, i), first, true, sent.call.attempts, pe)
		if rerr == nil {
			rerr = c.fb.save(ctx, rec)
		}
		if rerr != nil {
			c.fb.onError(rerr)
			out[i].Err = &FallbackError{Err: pe, StoreErr: rerr}
			continue
		}
		c.fb.deferred(rec, pe)
		out[i] = EnqueueResult{Status: EnqueueDeferred, TaskID: sent.ids[i], Err: pe}
	}
	return out, nil
}

// batchItemWire is item i's create body, with the batch's create_queue.
func batchItemWire(sent *sentBatch, i int) map[string]any {
	w := sent.wire[i]
	if sent.createQueue == nil {
		return w
	}
	m := make(map[string]any, len(w)+1)
	for k, v := range w {
		m[k] = v
	}
	m["create_queue"] = sent.createQueue
	return m
}

func (fb *fallback) save(ctx context.Context, rec *record) error {
	data, err := rec.marshal()
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	return fb.cfg.Store.Put(sctx, rec.key(), data)
}

// deferred reports a saved record and wakes the background flusher.
func (fb *fallback) deferred(rec *record, cause error) {
	if f := fb.cfg.OnDeferred; f != nil {
		safeCall(func() { f(rec.info(rec.key()), cause) })
	}
	select {
	case fb.wake <- struct{}{}:
	default:
	}
}

func (fb *fallback) onError(err error) {
	if f := fb.cfg.OnError; f != nil {
		safeCall(func() { f(err) })
	}
}

func safeCall(f func()) {
	defer func() { _ = recover() }()
	f()
}

// PendingCount returns the number of records in the fallback store (0
// without WithFallback).
func (c *Client) PendingCount(ctx context.Context) (int, error) {
	if c.fb == nil {
		return 0, nil
	}
	keys, err := c.fb.cfg.Store.List(ctx)
	return len(keys), err
}

// --- flushing ---

// FlushReport counts what a Flush pass did. Remaining is the records left
// in the store (skipped, kept, or not reached this pass).
type FlushReport struct {
	Delivered int
	Dropped   int
	Remaining int
	Errors    []error
}

// ErrNoFallback is returned by Flush on a client without WithFallback.
var ErrNoFallback = errors.New("pushq: no fallback store configured (WithFallback)")

// Flush makes one pass over the fallback store, sending saved tasks (at
// most 500 per pass). It stops early when pushq is still unreachable or
// failing, or rejects the API key. Passes of one client run one at a time,
// and records are claimed, so it is safe alongside the background flusher
// and other clients sharing the store. Short-lived processes should call it
// before exiting. The error is set when the store can't be listed or ctx
// ends; per-record problems are in the report's Errors.
func (c *Client) Flush(ctx context.Context) (FlushReport, error) {
	if c.fb == nil {
		return FlushReport{}, ErrNoFallback
	}
	rep, _, err := c.flushPass(ctx, nil)
	return rep, err
}

type flushOutcome int

const (
	outSkip      flushOutcome = iota // left in the store
	outDelivered                     // sent (or found already created), deleted
	outDropped                       // deleted unsent
	outOutage                        // pushq unreachable or failing: stop the pass
	outStop                          // stop the pass, keep the record (auth, config)
)

// flushPass runs one pass; outage reports that it stopped because pushq
// was unreachable or failing with records left.
func (c *Client) flushPass(ctx context.Context, stop <-chan struct{}) (rep FlushReport, outage bool, err error) {
	fb := c.fb
	select {
	case fb.passSem <- struct{}{}:
	case <-ctx.Done():
		return rep, false, ctx.Err()
	case <-stop:
		return rep, false, nil
	}
	defer func() { <-fb.passSem }()
	keys, err := fb.cfg.Store.List(ctx)
	if err != nil {
		fb.onError(err)
		return rep, false, err
	}
	rep.Remaining = len(keys)
	if len(keys) > maxPassRecords {
		keys = keys[:maxPassRecords]
	}
loop:
	for _, key := range keys {
		select {
		case <-stop:
			break loop
		default:
		}
		if err := ctx.Err(); err != nil {
			return rep, false, err
		}
		switch c.flushOne(ctx, key, &rep) {
		case outDelivered:
			rep.Delivered++
			rep.Remaining--
		case outDropped:
			rep.Dropped++
			rep.Remaining--
		case outOutage:
			outage = true
			break loop
		case outStop:
			break loop
		}
	}
	return rep, outage && rep.Remaining > 0, ctx.Err()
}

func (fb *fallback) report(rep *FlushReport, err error) {
	rep.Errors = append(rep.Errors, err)
	fb.onError(err)
}

// flushOne handles one record (spec rules 1-8).
func (c *Client) flushOne(ctx context.Context, key string, rep *FlushReport) flushOutcome {
	fb := c.fb
	st := fb.cfg.Store
	// Store cleanup must happen even if ctx ends mid-record.
	bg := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	}
	release := func() {
		rctx, cancel := bg()
		defer cancel()
		if err := st.Release(rctx, key, fb.owner); err != nil {
			fb.report(rep, fmt.Errorf("pushq: fallback release %s: %w", key, err))
		}
	}
	ok, err := st.TryClaim(ctx, key, fb.owner, claimLease)
	if err != nil {
		fb.report(rep, fmt.Errorf("pushq: fallback claim %s: %w", key, err))
		return outSkip
	}
	if !ok {
		return outSkip
	}
	data, err := st.Get(ctx, key)
	if err != nil || data == nil {
		if err != nil {
			fb.report(rep, fmt.Errorf("pushq: fallback get %s: %w", key, err))
		}
		release()
		return outSkip
	}
	rec, err := parseRecord(data)
	if err != nil {
		fb.report(rep, fmt.Errorf("pushq: fallback record %s: %w", key, err))
		release()
		return outSkip
	}
	if rec.BaseURL != c.baseURL {
		release() // another server's record
		return outSkip
	}
	info := rec.info(key)
	remove := func() {
		dctx, cancel := bg()
		defer cancel()
		if err := st.Delete(dctx, key); err != nil {
			fb.report(rep, fmt.Errorf("pushq: fallback delete %s: %w", key, err))
		}
	}
	drop := func(reason string, err error) flushOutcome {
		remove()
		if f := fb.cfg.OnDropped; f != nil {
			safeCall(func() { f(info, reason, err) })
		}
		return outDropped
	}
	delivered := func(task *Task, existed bool) flushOutcome {
		remove()
		if f := fb.cfg.OnDelivered; f != nil {
			safeCall(func() { f(info, task, existed) })
		}
		return outDelivered
	}
	now := time.Now()
	if exp, ok := rec.expiresAt(); ok && !now.Before(exp) {
		return drop("expired", nil)
	}
	if now.Sub(rec.SavedAt) > fb.cfg.MaxAge {
		return drop("max_age", nil)
	}
	tasksPath := "/v1/queues/" + esc(rec.Queue) + "/tasks"
	getPath := tasksPath + "/" + esc(rec.TaskID) + "?view=basic"
	if rec.MayHaveApplied && now.Sub(rec.SavedAt) > fb.cfg.DedupCheckAfter {
		var task Task
		res, err := c.attempt(ctx, "GET", getPath, nil, false, &task)
		switch {
		case err == nil:
			return delivered(&task, true)
		case !isStatus(err, http.StatusNotFound):
			return c.sendFailed(ctx, rec, key, err, res, rep, release, drop, bg)
		}
	}
	var task Task
	res, err := c.attempt(ctx, "POST", tasksPath, rec.Request, true, &task)
	switch {
	case err == nil:
		return delivered(&task, false)
	case isStatus(err, http.StatusConflict) && IsCode(err, "already_exists"):
		var got Task
		if _, gerr := c.attempt(ctx, "GET", getPath, nil, false, &got); gerr == nil {
			return delivered(&got, true)
		}
		return delivered(nil, true)
	}
	return c.sendFailed(ctx, rec, key, err, res, rep, release, drop, bg)
}

// sendFailed handles a failed send (or dedup lookup) of rec.
func (c *Client) sendFailed(ctx context.Context, rec *record, key string, err error, res attemptResult, rep *FlushReport,
	release func(), drop func(string, error) flushOutcome, bg func() (context.Context, context.CancelFunc)) flushOutcome {
	fb := c.fb
	if ctx.Err() != nil {
		release()
		return outStop
	}
	if deferrable(err, callResult{lastErr: err, lastRes: res}) {
		rec.Attempts++
		rec.LastError = lastErrorString(err)
		rec.MayHaveApplied = rec.MayHaveApplied || couldHaveReached(err, res)
		data, merr := rec.marshal()
		if merr == nil {
			pctx, cancel := bg()
			merr = fb.cfg.Store.Put(pctx, key, data)
			cancel()
		}
		if merr != nil {
			fb.report(rep, fmt.Errorf("pushq: fallback update %s: %w", key, merr))
		}
		release()
		return outOutage
	}
	var pe *Error
	if asErr(err, &pe) && pe.Status >= 400 && pe.Status < 500 &&
		pe.Status != http.StatusUnauthorized && pe.Status != http.StatusForbidden {
		return drop("rejected: "+pe.Code, err)
	}
	// 401/403 (never drop: fix the key) or anything unexpected (bad TLS
	// certificate, 501, an unreadable response): keep the record and stop.
	// A task created despite an unreadable response is found by the next
	// pass (already_exists).
	release()
	fb.report(rep, fmt.Errorf("pushq: fallback send %s: %w", key, err))
	return outStop
}

// flushLoop is the background flusher: a pass at startup, ~kick after a
// deferral (then backing off while pushq stays down), and every
// PollInterval while idle.
func (c *Client) flushLoop() {
	fb := c.fb
	defer close(fb.done)
	// Not cancelled by Close: a record being sent is allowed to finish.
	ctx := context.Background()
	maxWait := fb.cfg.PollInterval
	if maxWait <= 0 {
		maxWait = 60 * time.Second
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	var deadline time.Time // when the timer fires; zero when not armed
	arm := func(d time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
		deadline = time.Now().Add(d)
	}
	deadline = time.Now()
	backoff := fb.kick
	for {
		select {
		case <-fb.stop:
			return
		case <-fb.wake:
			if deadline.IsZero() || time.Until(deadline) > fb.kick {
				arm(fb.kick)
			}
			continue
		case <-timer.C:
			deadline = time.Time{}
		}
		_, outage, _ := c.flushPass(ctx, fb.stop)
		select {
		case <-fb.stop:
			return
		default:
		}
		if outage {
			arm(backoff)
			backoff = min(backoff*2, maxWait)
			continue
		}
		backoff = fb.kick
		if fb.cfg.PollInterval > 0 {
			arm(fb.cfg.PollInterval)
		}
	}
}
