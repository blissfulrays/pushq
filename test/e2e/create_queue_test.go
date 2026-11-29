package e2e

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

// post sends a JSON POST and returns status, the X-Pushq-Queue header and the body.
func (h *harness) post(path string, body any) (int, string, map[string]any) {
	h.t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(h.api.URL+path, "application/json", bytes.NewReader(b))
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var parsed map[string]any
	_ = json.Unmarshal(raw, &parsed)
	return resp.StatusCode, resp.Header.Get("X-Pushq-Queue"), parsed
}

func TestCreateQueueOnEnqueue(t *testing.T) {
	h := newHarness(t)
	cfg := map[string]any{
		"rate_limits": map[string]any{"max_dispatches_per_second": 7, "max_concurrent_dispatches": 3},
		"target":      map[string]any{"base_url": h.receiver.URL},
	}

	// Without create_queue a missing queue is still an error.
	if st, _, _ := h.post("/v1/queues/acct-1/tasks", map[string]any{"path": "/hook"}); st != 404 {
		t.Fatalf("enqueue to missing queue without create_queue = %d, want 404", st)
	}

	// With it, the queue is created from the config and the task delivered.
	st, res, body := h.post("/v1/queues/acct-1/tasks", map[string]any{
		"path": "/hook", "json_body": map[string]any{"n": 1}, "create_queue": cfg,
	})
	if st != 201 || res != "created" {
		t.Fatalf("first enqueue = %d %q: %v", st, res, body)
	}
	q := h.mustDo("GET", "/v1/queues/acct-1", nil, 200)
	rl := q["rate_limits"].(map[string]any)
	if rl["max_dispatches_per_second"] != 7.0 || rl["max_concurrent_dispatches"] != 3.0 {
		t.Fatalf("queue created with %v", rl)
	}
	waitFor(t, 5*time.Second, "delivery", func() bool { return h.receiver.count("/hook") == 1 })

	// An existing queue is used as is: a different config is not applied.
	other := map[string]any{"rate_limits": map[string]any{"max_dispatches_per_second": 99}, "target": map[string]any{"base_url": h.receiver.URL}}
	st, res, _ = h.post("/v1/queues/acct-1/tasks", map[string]any{"path": "/hook", "create_queue": other})
	if st != 201 || res != "existing" {
		t.Fatalf("second enqueue = %d %q", st, res)
	}
	q = h.mustDo("GET", "/v1/queues/acct-1", nil, 200)
	if got := q["rate_limits"].(map[string]any)["max_dispatches_per_second"]; got != 7.0 {
		t.Fatalf("existing queue changed: rate %v", got)
	}

	// A bad config is rejected even when the queue already exists.
	bad := map[string]any{"rate_limits": map[string]any{"max_dispatches_per_second": 0}}
	if st, _, _ := h.post("/v1/queues/acct-1/tasks", map[string]any{"path": "/hook", "create_queue": bad}); st != 400 {
		t.Fatalf("bad create_queue on existing queue = %d, want 400", st)
	}
	if st, _, _ := h.post("/v1/queues/acct-2/tasks", map[string]any{"path": "/hook", "create_queue": bad}); st != 400 {
		t.Fatalf("bad create_queue on missing queue = %d, want 400", st)
	}

	// A bad task leaves no queue behind: path needs a target base_url.
	noTarget := map[string]any{"rate_limits": map[string]any{"max_dispatches_per_second": 5}}
	if st, _, _ := h.post("/v1/queues/acct-3/tasks", map[string]any{"path": "/hook", "create_queue": noTarget}); st != 400 {
		t.Fatalf("path task without base_url = %d, want 400", st)
	}
	for _, name := range []string{"acct-2", "acct-3"} {
		if st, _ := h.do("GET", "/v1/queues/"+name, nil); st != 404 {
			t.Fatalf("queue %s exists after a failed enqueue (status %d)", name, st)
		}
	}

	// Folder names work too.
	if st, res, body := h.post("/v1/queues/ig%2F42/tasks", map[string]any{"url": h.receiver.URL + "/abs", "create_queue": map[string]any{}}); st != 201 || res != "created" {
		t.Fatalf("folder queue = %d %q: %v", st, res, body)
	}
}

func TestCreateQueueOnBatchEnqueue(t *testing.T) {
	h := newHarness(t)
	cfg := map[string]any{"target": map[string]any{"base_url": h.receiver.URL}}

	st, res, body := h.post("/v1/queues/bulk/tasks:batch", map[string]any{
		"create_queue": cfg,
		"tasks": []any{
			map[string]any{"path": "/a"},
			map[string]any{"path": "/b", "create_queue": cfg},
		},
	})
	if st != 200 || res != "created" {
		t.Fatalf("batch = %d %q: %v", st, res, body)
	}
	results := body["results"].([]any)
	if results[0].(map[string]any)["task"] == nil {
		t.Fatalf("item 0 failed: %v", results[0])
	}
	if e, _ := results[1].(map[string]any)["error"].(map[string]any); e == nil || e["code"] != "invalid_argument" {
		t.Fatalf("item-level create_queue not rejected: %v", results[1])
	}

	// No valid task, no queue.
	st, _, _ = h.post("/v1/queues/empty/tasks:batch", map[string]any{
		"create_queue": map[string]any{}, "tasks": []any{map[string]any{"path": "/needs-base-url"}},
	})
	if st != 200 {
		t.Fatalf("all-invalid batch = %d", st)
	}
	if st, _ := h.do("GET", "/v1/queues/empty", nil); st != 404 {
		t.Fatalf("queue created by an all-invalid batch (status %d)", st)
	}
}

func TestCreateQueueOnEnqueueConcurrent(t *testing.T) {
	h := newHarness(t)
	cfg := map[string]any{"target": map[string]any{"base_url": h.receiver.URL}}
	const n = 20
	var wg sync.WaitGroup
	var mu sync.Mutex
	statuses := map[int]int{}
	outcomes := map[string]int{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, res, _ := h.post("/v1/queues/race/tasks", map[string]any{"path": "/r", "create_queue": cfg})
			mu.Lock()
			statuses[st]++
			outcomes[res]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	if statuses[201] != n || outcomes["created"] != 1 || outcomes["existing"] != n-1 {
		t.Fatalf("statuses %v, outcomes %v", statuses, outcomes)
	}
}
