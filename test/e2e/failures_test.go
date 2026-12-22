package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/blissfulrays/pushq/internal/store"
)

func TestFailedTasksAcrossQueues(t *testing.T) {
	h := newHarness(t)
	h.receiver.handler = func(n int, w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/reply/"):
			// Same failure, different IDs per task.
			id := strings.TrimPrefix(r.URL.Path, "/reply/")
			w.WriteHeader(500)
			fmt.Fprintf(w, `{"error":{"message":"already has a reply","code":10900,"comment_id":"1793056001744%s","fbtrace_id":"AbX9kQ2mZpL7tR4w%s"}}`, id, id)
		case r.URL.Path == "/token":
			w.WriteHeader(401)
			fmt.Fprint(w, `{"error":"token expired"}`)
		default:
			w.WriteHeader(200)
		}
	}
	once := map[string]any{"retry": map[string]any{"max_attempts": 1}}
	h.upsertQueue("ig%2Facct-1", once)
	h.upsertQueue("ig%2Facct-2", once)
	h.upsertQueue("fb%2Facct-3", once)
	for i, q := range []string{"ig/acct-1", "ig/acct-1", "ig/acct-2", "fb/acct-3"} {
		h.mustDo("POST", "/v1/queues/"+url.PathEscape(q)+"/tasks", map[string]any{"task_id": fmt.Sprintf("r%d", i), "path": fmt.Sprintf("/reply/%04d", i)}, 201)
	}
	h.mustDo("POST", "/v1/queues/ig%2Facct-2/tasks", map[string]any{"task_id": "t1", "path": "/token"}, 201)
	h.mustDo("POST", "/v1/queues/ig%2Facct-2/tasks", map[string]any{"task_id": "ok", "path": "/fine"}, 201)

	waitFor(t, 10*time.Second, "5 failed tasks", func() bool {
		_, body := h.do("GET", "/v1/tasks?page_size=100", nil)
		tasks, _ := body["tasks"].([]any)
		return len(tasks) == 5
	})

	// List: newest first, filtered to a folder, last error included.
	_, body := h.do("GET", "/v1/tasks?queue_prefix=ig/&since=1h", nil)
	tasks := body["tasks"].([]any)
	if len(tasks) != 4 {
		t.Fatalf("ig/ failed tasks = %d", len(tasks))
	}
	for _, x := range tasks {
		task := x.(map[string]any)
		if task["state"] != "failed" || !strings.HasPrefix(task["queue"].(string), "ig/") {
			t.Errorf("unexpected task %v", task)
		}
		la := task["last_attempt"].(map[string]any)
		if !strings.HasPrefix(la["error"].(string), "non_2xx: ") {
			t.Errorf("last_attempt.error = %v", la["error"])
		}
	}
	// Paging returns every task once.
	_, p1 := h.do("GET", "/v1/tasks?page_size=3", nil)
	tok, _ := p1["next_page_token"].(string)
	if len(p1["tasks"].([]any)) != 3 || tok == "" {
		t.Fatalf("page 1: %v", p1)
	}
	_, p2 := h.do("GET", "/v1/tasks?page_size=3&page_token="+tok, nil)
	if len(p2["tasks"].([]any)) != 2 || p2["next_page_token"] != nil {
		t.Fatalf("page 2: %v", p2)
	}

	// Summary: the four replies group together despite different IDs.
	_, sum := h.do("GET", "/v1/tasks:failures?since=1h", nil)
	if sum["scanned"] != float64(5) || sum["complete"] != true {
		t.Fatalf("summary header: %v", sum)
	}
	groups := sum["groups"].([]any)
	if len(groups) != 2 {
		t.Fatalf("groups = %v", groups)
	}
	top := groups[0].(map[string]any)
	if top["count"] != float64(4) || top["status"] != float64(500) || top["queues"] != float64(3) {
		t.Fatalf("top group: %v", top)
	}
	if e := top["error"].(string); !strings.Contains(e, `"comment_id":"<n>"`) || !strings.Contains(e, `"fbtrace_id":"<id>"`) || !strings.Contains(e, "10900") {
		t.Errorf("normalized error = %s", e)
	}
	if tq := top["top_queues"].([]any)[0].(map[string]any); tq["queue"] != "ig/acct-1" || tq["count"] != float64(2) {
		t.Errorf("top queue = %v", tq)
	}
	if ex := top["examples"].([]any); len(ex) != 3 || !strings.Contains(ex[0].(map[string]any)["error"].(string), "1793056001744") {
		t.Errorf("examples = %v", ex)
	}
	if g := groups[1].(map[string]any); g["status"] != float64(401) || g["count"] != float64(1) {
		t.Errorf("second group = %v", g)
	}

	// Exact grouping, folder filter, group limit, and scan cap.
	_, exact := h.do("GET", "/v1/tasks:failures?normalize=false&queue_prefix=ig/&limit=1", nil)
	if len(exact["groups"].([]any)) != 1 || exact["other_groups"] != float64(3) {
		t.Errorf("exact: %v", exact)
	}
	_, capped := h.do("GET", "/v1/tasks:failures?max_tasks=2", nil)
	if capped["scanned"] != float64(2) || capped["complete"] != false || capped["oldest_scanned_at"] == nil {
		t.Errorf("capped: %v", capped)
	}

	// Window and parameter errors.
	_, none := h.do("GET", "/v1/tasks?until=1h", nil)
	if len(none["tasks"].([]any)) != 0 {
		t.Errorf("until=1h should be empty: %v", none)
	}
	for _, q := range []string{"state=pending", "since=yesterday", "since=1h&until=2h", "page_size=0"} {
		if st, _ := h.do("GET", "/v1/tasks?"+q, nil); st != 400 {
			t.Errorf("%s: status %d", q, st)
		}
	}
	if st, _ := h.do("GET", "/v1/tasks:failures?normalize=maybe", nil); st != 400 {
		t.Errorf("normalize=maybe: status %d", st)
	}
}

func TestFailedTasksStayInTheirApplication(t *testing.T) {
	base, st := newAccountsServerStore(t, nil)
	admin := newClient(t, base)
	admin.must("POST", "/v1/auth/setup", map[string]any{"email": "a@example.com", "name": "Ada", "password": "admin password"}, 201)
	billing := jsonNum(admin.must("POST", "/v1/apps", map[string]any{"name": "Billing"}, 201)["id"].(float64))

	admin.must("PUT", "/v1/queues/emails", map[string]any{}, 201)
	admin.must("POST", "/v1/queues/emails/tasks", map[string]any{"task_id": "default-task", "url": "http://127.0.0.1:1/x"}, 201)
	admin.app = billing
	admin.must("PUT", "/v1/queues/emails", map[string]any{}, 201)
	admin.must("POST", "/v1/queues/emails/tasks", map[string]any{"task_id": "billing-task", "url": "http://127.0.0.1:1/x"}, 201)

	// No dispatcher here: claim both tasks and fail them with a connection error.
	ctx := context.Background()
	seeds, err := st.SeedDispatch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var budgets []store.ClaimBudget
	for _, q := range seeds {
		budgets = append(budgets, store.ClaimBudget{QueueID: q.QueueID, N: 10})
	}
	now := time.Now()
	claimed, err := st.ClaimTasks(ctx, now, "tok", time.Minute, budgets)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claimed %d: %v", len(claimed), err)
	}
	for _, task := range claimed {
		att := store.Attempt{TaskPK: task.PK, QueueID: task.QueueID, Number: 1, DispatchTime: now,
			ErrorKind: "connection", ErrorSnippet: "connection refused"}
		if ok, err := st.FinishAttempt(ctx, now, task.PK, "tok", att, store.OutcomeFailed, time.Time{}); !ok || err != nil {
			t.Fatalf("finish %s: %v %v", task.ID, ok, err)
		}
	}

	for _, app := range []struct{ id, want string }{{billing, "billing-task"}, {"", "default-task"}} {
		admin.app = app.id
		tasks := admin.must("GET", "/v1/tasks", nil, 200)["tasks"].([]any)
		if len(tasks) != 1 || tasks[0].(map[string]any)["id"] != app.want || tasks[0].(map[string]any)["queue"] != "emails" {
			t.Fatalf("app %q tasks: %v", app.id, tasks)
		}
		sum := admin.must("GET", "/v1/tasks:failures", nil, 200)
		groups := sum["groups"].([]any)
		if sum["scanned"] != float64(1) || len(groups) != 1 {
			t.Fatalf("app %q summary: %v", app.id, sum)
		}
		g := groups[0].(map[string]any)
		if _, ok := g["status"]; ok || g["error"] != "connection: connection refused" ||
			g["top_queues"].([]any)[0].(map[string]any)["queue"] != "emails" {
			t.Errorf("app %q group: %v", app.id, g)
		}
	}
}
