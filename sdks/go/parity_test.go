package pushq

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestListAndCountQueues(t *testing.T) {
	var mu sync.Mutex
	var uris []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		uris = append(uris, r.URL.RequestURI())
		mu.Unlock()
		if r.URL.Path == "/v1/queues:count" {
			w.Write([]byte(`{"total":5,"running":3,"paused":1,"disabled":1}`))
			return
		}
		w.Write([]byte(`{"queues":[{"name":"a","state":"paused","task_count":7},{"name":"b","state":"paused"}],"next_page_token":"n"}`))
	}))
	defer srv.Close()
	c := New(srv.URL, "k")
	ctx := context.Background()

	qs, next, err := c.ListQueues(ctx, ListQueuesParams{NamePrefix: "a", State: "paused", TaskCounts: true, PageSize: 2})
	if err != nil || next != "n" || len(qs) != 2 {
		t.Fatalf("qs=%+v next=%q err=%v", qs, next, err)
	}
	if qs[0].TaskCount == nil || *qs[0].TaskCount != 7 || qs[1].TaskCount != nil {
		t.Errorf("task_count decode: %v %v", qs[0].TaskCount, qs[1].TaskCount)
	}
	if _, _, err := c.ListQueues(ctx, ListQueuesParams{}); err != nil {
		t.Fatal(err)
	}
	counts, err := c.CountQueues(ctx, "team/")
	if err != nil || *counts != (QueueCounts{Total: 5, Running: 3, Paused: 1, Disabled: 1}) {
		t.Fatalf("counts=%+v err=%v", counts, err)
	}
	if _, err := c.CountQueues(ctx, ""); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"/v1/queues?name_prefix=a&page_size=2&state=paused&task_counts=true",
		"/v1/queues",
		"/v1/queues:count?name_prefix=team%2F",
		"/v1/queues:count",
	}
	mu.Lock()
	defer mu.Unlock()
	for i, w := range want {
		if uris[i] != w {
			t.Errorf("request %d = %s, want %s", i, uris[i], w)
		}
	}
}

func TestTaskCreateExclusiveFields(t *testing.T) {
	c, bodies, _ := recorder(t)
	ctx := context.Background()
	now := time.Now()
	for _, tc := range []struct {
		t    TaskCreate
		want string
	}{
		{TaskCreate{URL: "https://x", Path: "/p"}, "pushq: provide URL or Path, not both"},
		{TaskCreate{Path: "/p", Body: []byte("x"), JSONBody: 1}, "pushq: provide Body or JSONBody, not both"},
		{TaskCreate{Path: "/p", ScheduleTime: &now, DelaySeconds: Float64(1)}, "pushq: provide ScheduleTime or DelaySeconds, not both"},
		{TaskCreate{Path: "/p", ExpiresAt: &now, ExpireAfterSeconds: Float64(1)}, "pushq: provide ExpiresAt or ExpireAfterSeconds, not both"},
	} {
		if _, err := c.CreateTask(ctx, "q", tc.t); err == nil || err.Error() != tc.want {
			t.Errorf("CreateTask err = %v, want %q", err, tc.want)
		}
		_, err := c.CreateTasks(ctx, "q", []TaskCreate{{Path: "/ok"}, tc.t})
		if err == nil || !strings.HasPrefix(err.Error(), "pushq: tasks[1]: provide ") {
			t.Errorf("CreateTasks err = %v", err)
		}
	}
	if len(*bodies) != 0 {
		t.Errorf("%d requests sent", len(*bodies))
	}
}

func TestWebhookBadSecret(t *testing.T) {
	h := http.Header{}
	h.Set("webhook-id", "q/t")
	h.Set("webhook-timestamp", "1700000000")
	h.Set("webhook-signature", "v1,AAAA")
	_, err := VerifySignature("whsec_!!!not-base64", h, []byte("x"), DefaultTolerance)
	if !errors.Is(err, ErrVerification) {
		t.Fatalf("err = %v, want ErrVerification", err)
	}
	if DefaultTolerance != 5*time.Minute {
		t.Errorf("DefaultTolerance = %v", DefaultTolerance)
	}
}

func TestPatchClearFields(t *testing.T) {
	c, bodies, methods := recorder(t)
	ctx := context.Background()
	clear := QueueConfig{
		Target:               &Target{ClearBaseURL: true, ClearMethod: true, ClearHeaders: true, BaseURL: "ignored"},
		ClearDeadLetterQueue: true,
	}
	if _, err := c.PatchQueue(ctx, "q", clear, ""); err != nil {
		t.Fatal(err)
	}
	if got := string((*bodies)[0]["target"]); got != `{"base_url":"","headers":{},"method":""}` {
		t.Errorf("target = %s", got)
	}
	if got := string((*bodies)[0]["dead_letter_queue"]); got != `""` {
		t.Errorf("dead_letter_queue = %s", got)
	}
	// Unset fields are not sent.
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{Target: &Target{}}, ""); err != nil {
		t.Fatal(err)
	}
	if got := string((*bodies)[1]["target"]); got != `{}` {
		t.Errorf("empty target = %s", got)
	}
	if _, ok := (*bodies)[1]["dead_letter_queue"]; ok {
		t.Error("dead_letter_queue sent when unset")
	}
	// Like ClearSigningSecret, the clears are accepted on UpsertQueue too.
	if _, err := c.UpsertQueue(ctx, "q", clear); err != nil {
		t.Fatal(err)
	}
	if (*methods)[2] != "PUT" || string((*bodies)[2]["target"]) != `{"base_url":"","headers":{},"method":""}` {
		t.Errorf("upsert %s target = %s", (*methods)[2], (*bodies)[2]["target"])
	}
}

func TestTaskBody(t *testing.T) {
	var task Task
	if err := json.Unmarshal([]byte(`{"id":"t","body_base64":"aGVsbG8="}`), &task); err != nil {
		t.Fatal(err)
	}
	if b, err := task.Body(); err != nil || string(b) != "hello" {
		t.Errorf("Body() = %q, %v", b, err)
	}
	if b, err := (&Task{}).Body(); err != nil || b != nil {
		t.Errorf("empty Body() = %q, %v", b, err)
	}
	if _, err := (&Task{BodyBase64: "!!"}).Body(); err == nil {
		t.Error("bad base64 decoded")
	}
}
