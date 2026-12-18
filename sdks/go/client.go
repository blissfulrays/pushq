// Package pushq is the Go client for pushq — a self-hosted HTTP push task
// queue (open-source Cloud Tasks alternative). Stdlib only.
package pushq

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Error is returned for any non-2xx API response (RFC 9457 problem+json).
type Error struct {
	Status int
	Code   string // already_exists, not_found, failed_precondition, …
	Detail string
}

func (e *Error) Error() string {
	return fmt.Sprintf("pushq: %s (%d): %s", e.Code, e.Status, e.Detail)
}

// IsCode reports whether err is a pushq *Error with the given code.
func IsCode(err error, code string) bool {
	var pe *Error
	ok := asErr(err, &pe)
	return ok && pe.Code == code
}

func asErr(err error, target **Error) bool {
	for err != nil {
		if pe, ok := err.(*Error); ok {
			*target = pe
			return true
		}
		switch u := err.(type) {
		case interface{ Unwrap() error }:
			err = u.Unwrap()
		case interface{ Unwrap() []error }:
			for _, e := range u.Unwrap() {
				if asErr(e, target) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// DefaultBaseURL is the hosted pushq API, used when New is given an empty
// base URL. Pass your own server's URL to use a self-hosted pushq.
const DefaultBaseURL = "https://api.pushqueue.dev"

type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
	timeout time.Duration
	retry   RetryConfig
	fb      *fallback
}

type Option func(*Client)

// WithHTTPClient makes the client send requests with h. h's own Timeout
// applies; WithTimeout does not change it.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithTimeout sets the per-attempt timeout of the default HTTP client
// (default 30s; each retry gets its own). It has no effect with
// WithHTTPClient, whose client's own Timeout wins.
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }

// New returns a client for baseURL, e.g. "http://localhost:8080" for a
// self-hosted server. An empty baseURL means the hosted API (DefaultBaseURL).
func New(baseURL, apiKey string, opts ...Option) *Client {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = DefaultBaseURL
	}
	c := &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		timeout: defaultTimeout,
		retry:   defaultRetry,
	}
	for _, o := range opts {
		o(c)
	}
	if c.http == nil {
		c.http = &http.Client{Timeout: c.timeout}
	}
	c.startFallback()
	return c
}

// --- queues ---

// UpsertQueue creates or replaces queue config (idempotent; never changes run
// state; keeps a stored signing secret unless Target.ClearSigningSecret or a
// new secret is set).
func (c *Client) UpsertQueue(ctx context.Context, name string, cfg QueueConfig) (*Queue, error) {
	if err := patchOnly(cfg); err != nil {
		return nil, err
	}
	var out Queue
	if err := c.do(ctx, "PUT", "/v1/queues/"+esc(name), queueConfigWire(cfg, ""), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateQueue(ctx context.Context, name string, cfg QueueConfig) (*Queue, error) {
	if err := patchOnly(cfg); err != nil {
		return nil, err
	}
	body := queueConfigWire(cfg, "")
	body["name"] = name
	var out Queue
	applied, err := c.call(ctx, retrySafe, "POST", "/v1/queues", body, &out)
	if applied && IsCode(err, "already_exists") {
		// An earlier attempt created it and its response was lost.
		if q, gerr := c.GetQueue(ctx, name); gerr == nil {
			return q, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) GetQueue(ctx context.Context, name string) (*Queue, error) {
	var out Queue
	if err := c.do(ctx, "GET", "/v1/queues/"+esc(name), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PatchQueue updates only provided fields; state may be
// "running"/"paused"/"disabled" ("running" also ends a Retry-After cooldown).
// cfg.RateLimitOverride sets a temporary rate and cfg.ClearRateLimitOverride
// clears it; with neither, the override is left unchanged.
func (c *Client) PatchQueue(ctx context.Context, name string, cfg QueueConfig, state string) (*Queue, error) {
	body, err := patchWire(cfg, state)
	if err != nil {
		return nil, err
	}
	var out Queue
	if err := c.do(ctx, "PATCH", "/v1/queues/"+esc(name), body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListQueues requires an admin-role key. p.TaskCounts fills each Queue's
// TaskCount.
func (c *Client) ListQueues(ctx context.Context, p ListQueuesParams) ([]Queue, string, error) {
	q := url.Values{}
	setIf(q, "name_prefix", p.NamePrefix)
	setIf(q, "state", p.State)
	if p.TaskCounts {
		q.Set("task_counts", "true")
	}
	if p.PageSize > 0 {
		q.Set("page_size", strconv.Itoa(p.PageSize))
	}
	setIf(q, "page_token", p.PageToken)
	var out struct {
		Queues        []Queue `json:"queues"`
		NextPageToken string  `json:"next_page_token"`
	}
	if err := c.do(ctx, "GET", withQuery("/v1/queues", q), nil, &out); err != nil {
		return nil, "", err
	}
	return out.Queues, out.NextPageToken, nil
}

// CountQueues counts queues by run state, optionally only those whose name
// starts with namePrefix ("" for all).
func (c *Client) CountQueues(ctx context.Context, namePrefix string) (*QueueCounts, error) {
	q := url.Values{}
	setIf(q, "name_prefix", namePrefix)
	var out QueueCounts
	if err := c.do(ctx, "GET", withQuery("/v1/queues:count", q), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteQueue deletes a queue. A not_found after a retried attempt that may
// have reached the server counts as success (that attempt deleted it).
func (c *Client) DeleteQueue(ctx context.Context, name string) error {
	applied, err := c.call(ctx, retrySafe, "DELETE", "/v1/queues/"+esc(name), nil, nil)
	if applied && IsCode(err, "not_found") {
		return nil
	}
	return err
}

func (c *Client) PauseQueue(ctx context.Context, name string) (*Queue, error) {
	var out Queue
	if err := c.do(ctx, "POST", "/v1/queues/"+esc(name)+":pause", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ResumeQueue resumes a paused queue; it also ends a Retry-After cooldown
// early.
func (c *Client) ResumeQueue(ctx context.Context, name string) (*Queue, error) {
	var out Queue
	if err := c.do(ctx, "POST", "/v1/queues/"+esc(name)+":resume", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PurgeQueue deletes every task created up to now (exact watermark). It is
// retried only when the request never reached the server (or on 429), since
// a repeat would move the watermark.
func (c *Client) PurgeQueue(ctx context.Context, name string) (*Queue, error) {
	var out Queue
	if _, err := c.call(ctx, retryNotSent, "POST", "/v1/queues/"+esc(name)+":purge", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) QueueStats(ctx context.Context, name, idPrefix string) (*QueueStats, error) {
	q := url.Values{}
	setIf(q, "id_prefix", idPrefix)
	var out QueueStats
	if err := c.do(ctx, "GET", withQuery("/v1/queues/"+esc(name)+"/stats", q), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- tasks ---

// CreateTask enqueues a task. If t.TaskID is empty and retries are enabled,
// a UUIDv7 is generated so that retries can't create duplicates; the
// returned Task carries it. When a retry gets already_exists after an earlier
// attempt that may have reached the server (its response was lost), the
// existing task is fetched and returned.
func (c *Client) CreateTask(ctx context.Context, queue string, t TaskCreate) (*Task, error) {
	if err := validateTaskCreate(t); err != nil {
		return nil, err
	}
	if t.CreateQueue != nil {
		if err := patchOnly(*t.CreateQueue); err != nil {
			return nil, err
		}
	}
	if t.TaskID == "" && c.retry.MaxElapsed > 0 { // t is a copy: the caller's value is untouched
		id, err := newUUIDv7()
		if err != nil {
			return nil, err
		}
		t.TaskID = id
	}
	task, _, err := c.createTask(ctx, queue, t)
	return task, err
}

// createTask sends a validated TaskCreate (with retries and lost-response
// recovery) and reports how the attempts went.
func (c *Client) createTask(ctx context.Context, queue string, t TaskCreate) (*Task, callResult, error) {
	var out Task
	r, err := c.callStats(ctx, retrySafe, "POST", "/v1/queues/"+esc(queue)+"/tasks", taskCreateWire(t), &out)
	if r.mayHaveApplied && IsCode(err, "already_exists") {
		if got, gerr := c.GetTask(ctx, queue, t.TaskID); gerr == nil {
			return got, r, nil
		}
	}
	if err != nil {
		return nil, r, err
	}
	return &out, r, nil
}

// CreateTasksOption configures CreateTasks.
type CreateTasksOption func(*createTasksOptions)

type createTasksOptions struct{ createQueue *QueueConfig }

// WithCreateQueue makes CreateTasks create the queue from cfg if it doesn't
// exist yet, as TaskCreate.CreateQueue does for CreateTask.
func WithCreateQueue(cfg QueueConfig) CreateTasksOption {
	return func(o *createTasksOptions) { o.createQueue = &cfg }
}

// CreateTasks enqueues up to 500 tasks; non-atomic, per-item results in
// order. With retries enabled, tasks without a TaskID get a generated UUIDv7
// (the caller's slice is not modified). If the batch was retried after an
// attempt that may have reached the server, items reported already_exists
// (the first occurrence of each id) were created by that attempt: they are
// fetched and returned as created.
func (c *Client) CreateTasks(ctx context.Context, queue string, tasks []TaskCreate, opts ...CreateTasksOption) ([]BatchResult, error) {
	res, _, err := c.createTasks(ctx, queue, tasks, false, opts...)
	return res, err
}

// createTasks is CreateTasks; alwaysID generates missing task ids even with
// retries disabled. The returned batch carries what was sent.
func (c *Client) createTasks(ctx context.Context, queue string, tasks []TaskCreate, alwaysID bool, opts ...CreateTasksOption) ([]BatchResult, *sentBatch, error) {
	var o createTasksOptions
	for _, opt := range opts {
		opt(&o)
	}
	wire := make([]map[string]any, len(tasks))
	ids := make([]string, len(tasks))
	for i, t := range tasks {
		if t.CreateQueue != nil {
			return nil, nil, errors.New("pushq: use WithCreateQueue for CreateTasks, not TaskCreate.CreateQueue")
		}
		if err := validateTaskCreate(t); err != nil {
			return nil, nil, fmt.Errorf("pushq: tasks[%d]: %s", i, strings.TrimPrefix(err.Error(), "pushq: "))
		}
		if t.TaskID == "" && (c.retry.MaxElapsed > 0 || alwaysID) {
			id, err := newUUIDv7()
			if err != nil {
				return nil, nil, err
			}
			t.TaskID = id
		}
		ids[i] = t.TaskID
		wire[i] = taskCreateWire(t)
	}
	body := map[string]any{"tasks": wire}
	if o.createQueue != nil {
		if err := patchOnly(*o.createQueue); err != nil {
			return nil, nil, err
		}
		body["create_queue"] = queueConfigWire(*o.createQueue, "")
	}
	sent := &sentBatch{ids: ids, wire: wire, createQueue: body["create_queue"]}
	var out struct {
		Results []BatchResult `json:"results"`
	}
	r, err := c.callStats(ctx, retrySafe, "POST", "/v1/queues/"+esc(queue)+"/tasks:batch", body, &out)
	sent.call = r
	if err != nil {
		return nil, sent, err
	}
	if r.mayHaveApplied {
		// Only the first occurrence of an id can have been created by an
		// earlier attempt; later duplicates in the batch are real conflicts.
		first := map[string]int{}
		for i, id := range ids {
			if _, ok := first[id]; !ok && id != "" {
				first[id] = i
			}
		}
		for i := range out.Results {
			r := &out.Results[i]
			if r.Error == nil || r.Error.Code != "already_exists" || r.Index < 0 || r.Index >= len(ids) ||
				ids[r.Index] == "" || first[ids[r.Index]] != r.Index {
				continue
			}
			if t, gerr := c.GetTask(ctx, queue, ids[r.Index]); gerr == nil {
				r.Task, r.Error = t, nil
			}
		}
	}
	return out.Results, sent, nil
}

// sentBatch is what createTasks sent: each item's id and wire body, the
// batch's create_queue config (nil if none) and how the call went.
type sentBatch struct {
	ids         []string
	wire        []map[string]any
	createQueue any
	call        callResult
}

func (c *Client) GetTask(ctx context.Context, queue, id string) (*Task, error) {
	return c.getTask(ctx, queue, id, "basic")
}

// GetTaskFull includes headers and body.
func (c *Client) GetTaskFull(ctx context.Context, queue, id string) (*Task, error) {
	return c.getTask(ctx, queue, id, "full")
}

func (c *Client) getTask(ctx context.Context, queue, id, view string) (*Task, error) {
	var out Task
	if err := c.do(ctx, "GET", "/v1/queues/"+esc(queue)+"/tasks/"+esc(id)+"?view="+view, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) ListTasks(ctx context.Context, queue string, p ListTasksParams) ([]Task, string, error) {
	q := url.Values{}
	setIf(q, "state", p.State)
	setIf(q, "id_prefix", p.IDPrefix)
	setIf(q, "view", p.View)
	if p.PageSize > 0 {
		q.Set("page_size", strconv.Itoa(p.PageSize))
	}
	setIf(q, "page_token", p.PageToken)
	var out struct {
		Tasks         []Task `json:"tasks"`
		NextPageToken string `json:"next_page_token"`
	}
	if err := c.do(ctx, "GET", withQuery("/v1/queues/"+esc(queue)+"/tasks", q), nil, &out); err != nil {
		return nil, "", err
	}
	return out.Tasks, out.NextPageToken, nil
}

// DeleteTask deletes a task. A not_found after a retried attempt that may
// have reached the server counts as success (that attempt deleted it).
func (c *Client) DeleteTask(ctx context.Context, queue, id string) error {
	applied, err := c.call(ctx, retrySafe, "DELETE", "/v1/queues/"+esc(queue)+"/tasks/"+esc(id), nil, nil)
	if applied && IsCode(err, "not_found") {
		return nil
	}
	return err
}

// RunTask forces immediate dispatch, bypassing rate limits and PAUSED state.
// It is retried only when the request never reached the server (or on 429),
// so a task is never dispatched twice by a retry.
func (c *Client) RunTask(ctx context.Context, queue, id string) (*Task, error) {
	var out Task
	if _, err := c.call(ctx, retryNotSent, "POST", "/v1/queues/"+esc(queue)+"/tasks/"+esc(id)+":run", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) ListAttempts(ctx context.Context, queue, id string) ([]Attempt, error) {
	var out struct {
		Attempts []Attempt `json:"attempts"`
	}
	if err := c.do(ctx, "GET", "/v1/queues/"+esc(queue)+"/tasks/"+esc(id)+"/attempts", nil, &out); err != nil {
		return nil, err
	}
	return out.Attempts, nil
}

// --- plumbing ---

// do sends a request in the safe retry class.
func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	_, err := c.call(ctx, retrySafe, method, path, body, out)
	return err
}

// attempt sends one request.
func (c *Client) attempt(ctx context.Context, method, path string, payload []byte, hasBody bool, out any) (res attemptResult, err error) {
	res.retryAfter = -1
	var rd io.Reader
	if hasBody {
		rd = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rd)
	if err != nil {
		return res, err
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		res.transport = true
		return res, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		res.transport = true
		return res, err
	}
	if resp.StatusCode >= 300 {
		res.retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		pe := &Error{Status: resp.StatusCode, Code: "internal", Detail: strings.TrimSpace(string(data))}
		var prob struct {
			Code   string `json:"code"`
			Detail string `json:"detail"`
			Title  string `json:"title"`
		}
		if json.Unmarshal(data, &prob) == nil && prob.Code != "" {
			pe.Code = prob.Code
			if prob.Detail != "" {
				pe.Detail = prob.Detail
			} else {
				pe.Detail = prob.Title
			}
		}
		return res, pe
	}
	if out == nil || len(data) == 0 {
		return res, nil
	}
	return res, json.Unmarshal(data, out)
}

func queueConfigWire(cfg QueueConfig, state string) map[string]any {
	m := map[string]any{}
	if state != "" {
		m["state"] = state
	}
	if cfg.RateLimits != nil {
		m["rate_limits"] = cfg.RateLimits
	}
	if cfg.Retry != nil {
		m["retry"] = cfg.Retry
	}
	if cfg.Target != nil {
		t := map[string]any{}
		if cfg.Target.ClearBaseURL {
			t["base_url"] = ""
		} else if cfg.Target.BaseURL != "" {
			t["base_url"] = cfg.Target.BaseURL
		}
		if cfg.Target.ClearMethod {
			t["method"] = ""
		} else if cfg.Target.Method != "" {
			t["method"] = cfg.Target.Method
		}
		if cfg.Target.ClearHeaders {
			t["headers"] = map[string]string{}
		} else if len(cfg.Target.Headers) > 0 {
			t["headers"] = cfg.Target.Headers
		}
		if cfg.Target.ClearSigningSecret {
			t["signing_secret"] = ""
		} else if cfg.Target.SigningSecret != "" {
			t["signing_secret"] = cfg.Target.SigningSecret
		}
		m["target"] = t
	}
	if cfg.ClearDeadLetterQueue {
		m["dead_letter_queue"] = ""
	} else if cfg.DeadLetterQueue != "" {
		m["dead_letter_queue"] = cfg.DeadLetterQueue
	}
	return m
}

// patchOnly rejects the PATCH-only override fields on PUT/POST configs.
func patchOnly(cfg QueueConfig) error {
	if cfg.RateLimitOverride != nil || cfg.ClearRateLimitOverride {
		return errors.New("pushq: RateLimitOverride and ClearRateLimitOverride are PatchQueue only")
	}
	return nil
}

func patchWire(cfg QueueConfig, state string) (map[string]any, error) {
	m := queueConfigWire(cfg, state)
	switch {
	case cfg.RateLimitOverride != nil && cfg.ClearRateLimitOverride:
		return nil, errors.New("pushq: set RateLimitOverride or ClearRateLimitOverride, not both")
	case cfg.ClearRateLimitOverride:
		m["rate_limit_override"] = nil // sent as JSON null: clear it
	case cfg.RateLimitOverride != nil:
		m["rate_limit_override"] = cfg.RateLimitOverride
	}
	return m, nil
}

// validateTaskCreate rejects mutually exclusive TaskCreate fields before
// anything is sent.
func validateTaskCreate(t TaskCreate) error {
	switch {
	case t.URL != "" && t.Path != "":
		return errors.New("pushq: provide URL or Path, not both")
	case len(t.Body) > 0 && t.JSONBody != nil:
		return errors.New("pushq: provide Body or JSONBody, not both")
	case t.ScheduleTime != nil && t.DelaySeconds != nil:
		return errors.New("pushq: provide ScheduleTime or DelaySeconds, not both")
	case t.ExpiresAt != nil && t.ExpireAfterSeconds != nil:
		return errors.New("pushq: provide ExpiresAt or ExpireAfterSeconds, not both")
	}
	return nil
}

func taskCreateWire(t TaskCreate) map[string]any {
	m := map[string]any{}
	set := func(k string, v any) { m[k] = v }
	if t.TaskID != "" {
		set("task_id", t.TaskID)
	}
	if t.URL != "" {
		set("url", t.URL)
	}
	if t.Path != "" {
		set("path", t.Path)
	}
	if t.Method != "" {
		set("method", t.Method)
	}
	if len(t.Headers) > 0 {
		set("headers", t.Headers)
	}
	if len(t.Body) > 0 {
		set("body_base64", base64.StdEncoding.EncodeToString(t.Body))
	}
	if t.JSONBody != nil {
		set("json_body", t.JSONBody)
	}
	if t.CreateQueue != nil {
		set("create_queue", queueConfigWire(*t.CreateQueue, ""))
	}
	if t.ScheduleTime != nil {
		set("schedule_time", t.ScheduleTime.UTC().Format(time.RFC3339Nano))
	}
	if t.DelaySeconds != nil {
		set("delay_seconds", *t.DelaySeconds)
	}
	if t.DispatchDeadlineSeconds != nil {
		set("dispatch_deadline_seconds", *t.DispatchDeadlineSeconds)
	}
	if t.Retry != nil {
		set("retry", t.Retry)
	}
	if t.ExpiresAt != nil {
		set("expires_at", t.ExpiresAt.UTC().Format(time.RFC3339Nano))
	}
	if t.ExpireAfterSeconds != nil {
		set("expire_after_seconds", *t.ExpireAfterSeconds)
	}
	return m
}

func esc(s string) string { return url.PathEscape(s) }

func setIf(q url.Values, k, v string) {
	if v != "" {
		q.Set(k, v)
	}
}

func withQuery(path string, q url.Values) string {
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}
