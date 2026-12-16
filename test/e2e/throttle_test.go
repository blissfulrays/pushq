package e2e

import (
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func num(v any) float64 {
	f, _ := v.(float64)
	return f
}

func obj(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// A queue created with no new fields reports today's behaviour.
func TestQueueDefaultsForNewFields(t *testing.T) {
	h := newHarness(t)
	h.upsertQueue("plain", nil)
	q := h.mustDo("GET", "/v1/queues/plain", nil, 200)
	retry := obj(q["retry"])
	if num(retry["max_cooldown_seconds"]) != 30 || retry["retry_after_counts_as_attempt"] != true ||
		num(retry["max_retry_after_retries"]) != 100 {
		t.Fatalf("retry defaults: %v", retry)
	}
	rl := obj(q["rate_limits"])
	if num(rl["override_duration_seconds"]) != 21600 || rl["min_dispatches_per_hour"] != nil ||
		num(rl["min_dispatches_per_second"]) != 1.0/3600 {
		t.Fatalf("rate limit defaults: %v", rl)
	}
	if v, ok := q["cooldown_until"]; !ok || v != nil {
		t.Fatalf("cooldown_until = %v (present=%v), want null", v, ok)
	}
	if v, ok := q["rate_limit_override"]; !ok || v != nil {
		t.Fatalf("rate_limit_override = %v (present=%v), want null", v, ok)
	}
	eff := obj(q["effective_rate_limits"])
	if num(eff["max_dispatches_per_second"]) != 500 || num(eff["max_concurrent_dispatches"]) != 1000 {
		t.Fatalf("effective: %v", eff)
	}
}

func TestQueueNewFieldsRoundTripAndValidation(t *testing.T) {
	h := newHarness(t)
	q := h.mustDo("PUT", "/v1/queues/ig", map[string]any{
		"rate_limits": map[string]any{"max_dispatches_per_hour": 500, "min_dispatches_per_hour": 50, "override_duration_seconds": 7200},
		"retry": map[string]any{"max_cooldown_seconds": 7200, "retry_after_counts_as_attempt": false,
			"max_retry_after_retries": 20, "max_attempts": 5},
	}, 201)
	rl, retry := obj(q["rate_limits"]), obj(q["retry"])
	if num(rl["min_dispatches_per_hour"]) != 50 || num(rl["override_duration_seconds"]) != 7200 {
		t.Fatalf("rate limits: %v", rl)
	}
	if num(retry["max_cooldown_seconds"]) != 7200 || retry["retry_after_counts_as_attempt"] != false ||
		num(retry["max_retry_after_retries"]) != 20 || num(retry["max_attempts"]) != 5 {
		t.Fatalf("retry: %v", retry)
	}
	q = h.mustDo("PATCH", "/v1/queues/ig", map[string]any{"retry": map[string]any{"retry_after_counts_as_attempt": true}}, 200)
	if obj(q["retry"])["retry_after_counts_as_attempt"] != true || num(obj(q["retry"])["max_cooldown_seconds"]) != 7200 {
		t.Fatalf("patch kept other fields? %v", q["retry"])
	}

	bad := []struct {
		method string
		body   map[string]any
		want   string
	}{
		{"PUT", map[string]any{"retry": map[string]any{"max_cooldown_seconds": 86401}}, "max_cooldown_seconds"},
		{"PUT", map[string]any{"retry": map[string]any{"max_cooldown_seconds": -1}}, "max_cooldown_seconds"},
		{"PUT", map[string]any{"retry": map[string]any{"max_retry_after_retries": 0}}, "max_retry_after_retries"},
		{"PATCH", map[string]any{"retry": map[string]any{"max_retry_after_retries": 10001}}, "max_retry_after_retries"},
		{"PUT", map[string]any{"rate_limits": map[string]any{"max_dispatches_per_hour": 10, "min_dispatches_per_second": 0.1}}, "min_dispatches_per_second"},
		{"PUT", map[string]any{"rate_limits": map[string]any{"min_dispatches_per_hour": 5}}, "min_dispatches_per_hour"},
		{"PATCH", map[string]any{"rate_limits": map[string]any{"min_dispatches_per_second": 1}}, "min_dispatches_per_second"},
		{"PUT", map[string]any{"rate_limits": map[string]any{"override_duration_seconds": 0}}, "override_duration_seconds"},
	}
	for _, b := range bad {
		status, body := h.do(b.method, "/v1/queues/ig", b.body)
		if status != 400 || body["code"] != "invalid_argument" || !strings.Contains(body["detail"].(string), b.want) {
			t.Errorf("%s %v = %d %v, want 400 mentioning %s", b.method, b.body, status, body, b.want)
		}
	}
}

func TestRateLimitOverrideAPI(t *testing.T) {
	h := newHarness(t)
	h.upsertQueue("hourly", map[string]any{"rate_limits": map[string]any{"max_dispatches_per_hour": 500}})

	before := time.Now()
	q := h.mustDo("PATCH", "/v1/queues/hourly", map[string]any{
		"rate_limit_override": map[string]any{"max_dispatches_per_hour": 250, "expires_in_seconds": 21600},
	}, 200)
	ov := obj(q["rate_limit_override"])
	if num(ov["max_dispatches_per_hour"]) != 250 || ov["source"] != "api" {
		t.Fatalf("override: %v", ov)
	}
	exp, _ := time.Parse(time.RFC3339Nano, ov["expires_at"].(string))
	if d := exp.Sub(before); d < 6*time.Hour-time.Minute || d > 6*time.Hour+time.Minute {
		t.Fatalf("expires_at %v is not ~6h ahead", exp)
	}
	eff := obj(q["effective_rate_limits"])
	if num(eff["max_dispatches_per_hour"]) != 250 || num(obj(q["rate_limits"])["max_dispatches_per_hour"]) != 500 {
		t.Fatalf("effective %v base %v", eff, q["rate_limits"])
	}

	// Changing the base keeps the override.
	q = h.mustDo("PATCH", "/v1/queues/hourly", map[string]any{"rate_limits": map[string]any{"max_dispatches_per_hour": 800}}, 200)
	if num(obj(q["rate_limits"])["max_dispatches_per_hour"]) != 800 || num(obj(q["effective_rate_limits"])["max_dispatches_per_hour"]) != 250 {
		t.Fatalf("base patch during override: base %v effective %v", q["rate_limits"], q["effective_rate_limits"])
	}
	// So does a PUT.
	h.upsertQueue("hourly", map[string]any{"rate_limits": map[string]any{"max_dispatches_per_hour": 900}})
	q = h.mustDo("GET", "/v1/queues/hourly", nil, 200)
	if q["rate_limit_override"] == nil || num(obj(q["effective_rate_limits"])["max_dispatches_per_hour"]) != 250 {
		t.Fatalf("PUT dropped the override: %v", q["rate_limit_override"])
	}

	// null clears it.
	q = h.mustDo("PATCH", "/v1/queues/hourly", map[string]any{"rate_limit_override": nil}, 200)
	if q["rate_limit_override"] != nil || num(obj(q["effective_rate_limits"])["max_dispatches_per_hour"]) != 900 {
		t.Fatalf("after clear: override %v effective %v", q["rate_limit_override"], q["effective_rate_limits"])
	}

	// Per-second queues take a per-second override (with an optional burst)
	// and expires_at.
	h.upsertQueue("persec", map[string]any{"rate_limits": map[string]any{"max_dispatches_per_second": 10, "max_burst_size": 20}})
	at := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	q = h.mustDo("PATCH", "/v1/queues/persec", map[string]any{
		"rate_limit_override": map[string]any{"max_dispatches_per_second": 2.5, "max_burst_size": 3, "expires_at": at.Format(time.RFC3339)},
	}, 200)
	ov, eff = obj(q["rate_limit_override"]), obj(q["effective_rate_limits"])
	if num(ov["max_dispatches_per_second"]) != 2.5 || num(eff["max_burst_size"]) != 3 || ov["max_dispatches_per_hour"] != nil {
		t.Fatalf("per-second override %v effective %v", ov, eff)
	}
	if got, _ := time.Parse(time.RFC3339Nano, ov["expires_at"].(string)); !got.Equal(at) {
		t.Fatalf("expires_at = %v, want %v", got, at)
	}

	bad := []struct {
		queue string
		body  any
		want  string
	}{
		{"hourly", map[string]any{"max_dispatches_per_second": 1, "expires_in_seconds": 60}, "max_dispatches_per_hour"},
		{"persec", map[string]any{"max_dispatches_per_hour": 100, "expires_in_seconds": 60}, "max_dispatches_per_second"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 100}, "expires_in_seconds or expires_at"},
		{"hourly", map[string]any{"expires_in_seconds": 60}, "needs max_dispatches_per_hour or max_dispatches_per_second"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 100, "expires_in_seconds": 60, "expires_at": at.Format(time.RFC3339)}, "not both"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 0, "expires_in_seconds": 60}, "max_dispatches_per_hour must be"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 100, "expires_in_seconds": 30*24*3600 + 1}, "expires_in_seconds"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 100, "expires_at": "2020-01-01T00:00:00Z"}, "future"},
		{"hourly", map[string]any{"max_dispatches_per_hour": 100, "max_burst_size": 2, "expires_in_seconds": 60}, "max_burst_size"},
	}
	for _, b := range bad {
		status, body := h.do("PATCH", "/v1/queues/"+b.queue, map[string]any{"rate_limit_override": b.body})
		if status != 400 || body["code"] != "invalid_argument" || !strings.Contains(body["detail"].(string), b.want) {
			t.Errorf("%s override %v = %d %v, want 400 mentioning %q", b.queue, b.body, status, body, b.want)
		}
	}
}

// The worked example from the docs: a handler answers 429 with
// Retry-After and Pushq-Rate-Factor; the queue cools down, halves its rate
// and retries the same task without spending an attempt.
func TestRetryAfterAndRateFactorThroughAPI(t *testing.T) {
	h := newHarness(t)
	var mu sync.Mutex
	calls := 0
	h.receiver.handler = func(n int, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		first := calls == 1
		mu.Unlock()
		if first {
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Pushq-Rate-Factor", "0.5")
			w.WriteHeader(429)
			return
		}
		w.WriteHeader(200)
	}
	h.upsertQueue("ig", map[string]any{
		"rate_limits": map[string]any{"max_dispatches_per_hour": 360000},
		"retry":       map[string]any{"max_cooldown_seconds": 3600, "retry_after_counts_as_attempt": false, "max_attempts": 1},
	})
	h.mustDo("POST", "/v1/queues/ig/tasks", map[string]any{"task_id": "dm-1", "path": "/send"}, 201)

	waitFor(t, 5*time.Second, "cooldown", func() bool {
		_, q := h.do("GET", "/v1/queues/ig", nil)
		return q["cooldown_until"] != nil
	})
	q := h.mustDo("GET", "/v1/queues/ig", nil, 200)
	last := obj(q["last_cooldown"])
	if num(last["status"]) != 429 || last["task_id"] != "dm-1" {
		t.Fatalf("last_cooldown: %v", last)
	}
	ov := obj(q["rate_limit_override"])
	if num(ov["max_dispatches_per_hour"]) != 180000 || ov["source"] != "response" {
		t.Fatalf("override: %v", ov)
	}

	waitFor(t, 5*time.Second, "retry", func() bool {
		_, task := h.do("GET", "/v1/queues/ig/tasks/dm-1", nil)
		return task["state"] == "succeeded"
	})
	task := h.mustDo("GET", "/v1/queues/ig/tasks/dm-1", nil, 200)
	if num(task["dispatch_count"]) != 1 || num(task["retry_after_retries"]) != 1 {
		t.Fatalf("task: dispatch_count=%v retry_after_retries=%v (max_attempts 1 must not stop it)",
			task["dispatch_count"], task["retry_after_retries"])
	}
	reqs := h.receiver.requests()
	if gap := reqs[1].At.Sub(reqs[0].At); gap < 900*time.Millisecond {
		t.Fatalf("retried after %v, before the 1s cooldown", gap)
	}
	q = h.mustDo("GET", "/v1/queues/ig", nil, 200)
	if q["cooldown_until"] != nil || q["last_cooldown"] == nil {
		t.Fatalf("after cooldown: cooldown_until=%v last_cooldown=%v", q["cooldown_until"], q["last_cooldown"])
	}

	// :resume during a cooldown ends it.
	mu.Lock()
	calls = 0
	mu.Unlock()
	h.mustDo("PATCH", "/v1/queues/ig", map[string]any{"retry": map[string]any{"max_cooldown_seconds": 3600}}, 200)
	h.receiver.handler = func(n int, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" && n == 1 {
			w.Header().Set("Retry-After", "1800")
			w.WriteHeader(429)
			return
		}
		w.WriteHeader(200)
	}
	h.mustDo("POST", "/v1/queues/ig/tasks", map[string]any{"task_id": "dm-2", "path": "/hold"}, 201)
	waitFor(t, 5*time.Second, "long cooldown", func() bool {
		_, q := h.do("GET", "/v1/queues/ig", nil)
		return q["cooldown_until"] != nil
	})
	q = h.mustDo("POST", "/v1/queues/ig:resume", nil, 200)
	if q["cooldown_until"] != nil {
		t.Fatalf(":resume kept cooldown_until %v", q["cooldown_until"])
	}
	waitFor(t, 5*time.Second, "redelivery after resume", func() bool { return h.receiver.count("/hold") >= 2 })
}

func TestTaskExpiryAPI(t *testing.T) {
	h := newHarness(t)
	h.upsertQueue("dead", nil)
	h.upsertQueue("dm", map[string]any{"dead_letter_queue": "dead"})
	h.upsertQueue("plain", nil)
	h.mustDo("POST", "/v1/queues/dm:pause", nil, 200)
	h.mustDo("POST", "/v1/queues/plain:pause", nil, 200)

	at := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	task := h.mustDo("POST", "/v1/queues/dm/tasks", map[string]any{"task_id": "abs", "path": "/x", "expires_at": at.Format(time.RFC3339Nano)}, 201)
	if got, _ := time.Parse(time.RFC3339Nano, task["expires_at"].(string)); !got.Equal(at) {
		t.Fatalf("expires_at = %v, want %v", task["expires_at"], at)
	}
	h.mustDo("POST", "/v1/queues/dm/tasks", map[string]any{"task_id": "soon", "path": "/x", "expire_after_seconds": 0.3}, 201)
	h.mustDo("POST", "/v1/queues/plain/tasks", map[string]any{"task_id": "soon", "path": "/x", "expire_after_seconds": 0.3}, 201)

	bad := []struct {
		body map[string]any
		want string
	}{
		{map[string]any{"expires_at": "2020-01-01T00:00:00Z"}, "future"},
		{map[string]any{"expire_after_seconds": 0}, "expire_after_seconds"},
		{map[string]any{"expire_after_seconds": -5}, "expire_after_seconds"},
		{map[string]any{"expire_after_seconds": 10, "expires_at": at.Format(time.RFC3339)}, "not both"},
		{map[string]any{"expire_after_seconds": 60, "delay_seconds": 120}, "after the task's scheduled time"},
		{map[string]any{"expire_after_seconds": 60, "delay_seconds": 60}, "after the task's scheduled time"},
	}
	for _, b := range bad {
		b.body["path"] = "/x"
		status, body := h.do("POST", "/v1/queues/dm/tasks", b.body)
		if status != 400 || body["code"] != "invalid_argument" || !strings.Contains(body["detail"].(string), b.want) {
			t.Errorf("%v = %d %v, want 400 mentioning %q", b.body, status, body, b.want)
		}
	}

	// Batch: per-item expiry and per-item validation errors.
	res := h.mustDo("POST", "/v1/queues/dm/tasks:batch", map[string]any{"tasks": []map[string]any{
		{"task_id": "b1", "path": "/x", "expire_after_seconds": 600},
		{"task_id": "b2", "path": "/x", "expires_at": "2020-01-01T00:00:00Z"},
		{"task_id": "b3", "path": "/x"},
	}}, 200)
	results := res["results"].([]any)
	if obj(obj(results[0])["task"])["expires_at"] == nil || obj(obj(results[1])["error"])["code"] != "invalid_argument" ||
		obj(obj(results[2])["task"])["expires_at"] != nil {
		t.Fatalf("batch results: %v", results)
	}

	// The undelivered tasks expire: to the DLQ when there is one, and to the
	// expired state either way.
	waitFor(t, 5*time.Second, "expiry", func() bool {
		_, a := h.do("GET", "/v1/queues/dm/tasks/soon", nil)
		_, b := h.do("GET", "/v1/queues/plain/tasks/soon", nil)
		return a["state"] == "expired" && b["state"] == "expired"
	})
	waitFor(t, 5*time.Second, "dead letter", func() bool {
		for _, r := range h.receiver.requests() {
			if r.Headers.Get("X-Pushq-Deadletter-Task-Id") == "soon" {
				return r.Headers.Get("X-Pushq-Deadletter-Reason") == "expired" &&
					r.Headers.Get("X-Pushq-Deadletter-Source-Queue") == "dm"
			}
		}
		return false
	})
	list := h.mustDo("GET", "/v1/queues/plain/tasks?state=expired", nil, 200)
	if n := len(list["tasks"].([]any)); n != 1 {
		t.Fatalf("state=expired listed %d", n)
	}
	if n := len(h.mustDo("GET", "/v1/queues/plain/tasks?state=failed", nil, 200)["tasks"].([]any)); n != 0 {
		t.Fatalf("state=failed listed %d expired tasks", n)
	}
	st := h.mustDo("GET", "/v1/queues/plain/stats", nil, 200)
	if num(st["expired"]) != 1 || num(st["expired_last_1m"]) != 1 || num(st["expired_last_1h"]) != 1 || num(st["failed"]) != 0 {
		t.Fatalf("stats: %v", st)
	}
	// An expired task can't be forced.
	h.mustDo("POST", "/v1/queues/plain/tasks/soon:run", nil, 404)

	// Resuming doesn't deliver what expired.
	h.mustDo("POST", "/v1/queues/plain:resume", nil, 200)
	time.Sleep(300 * time.Millisecond)
	if h.receiver.count("/x") != 0 {
		for _, r := range h.receiver.requests() {
			if r.Headers.Get("X-Pushq-Deadletter-Task-Id") == "" && r.Path == "/x" {
				t.Fatalf("expired task delivered: %v", r.Headers)
			}
		}
	}
}
