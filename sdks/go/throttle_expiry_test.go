package pushq

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Wire format and models for cooldowns, rate overrides and task expiry.

const queueJSON = `{
  "name": "ig/1/dm", "state": "running",
  "rate_limits": {"max_dispatches_per_second": 0.1388, "max_dispatches_per_hour": 500,
    "max_burst_size": 1, "max_concurrent_dispatches": 1,
    "min_dispatches_per_second": 0.0138, "min_dispatches_per_hour": 50,
    "override_duration_seconds": 21600},
  "retry": {"max_attempts": 5, "max_retry_duration_seconds": 0, "min_backoff_seconds": 0.1,
    "max_backoff_seconds": 3600, "max_doublings": 16, "max_cooldown_seconds": 3600,
    "retry_after_counts_as_attempt": false, "max_retry_after_retries": 100},
  "rate_limit_override": {"max_dispatches_per_second": 0.0694, "max_dispatches_per_hour": 250,
    "max_burst_size": 1, "expires_at": "2026-12-16T18:00:00Z", "source": "response"},
  "effective_rate_limits": {"max_dispatches_per_second": 0.0694, "max_dispatches_per_hour": 250,
    "max_burst_size": 1, "max_concurrent_dispatches": 1},
  "cooldown_until": "2026-12-16T12:30:00Z",
  "last_cooldown": {"status": 429, "task_id": "dm-1",
    "started_at": "2026-12-16T12:00:00Z", "until": "2026-12-16T12:30:00Z"},
  "target": {}
}`

func TestQueueReadsNewFields(t *testing.T) {
	var q Queue
	if err := json.Unmarshal([]byte(queueJSON), &q); err != nil {
		t.Fatal(err)
	}
	rl := q.RateLimitsSet
	if rl.MinDispatchesPerHour == nil || *rl.MinDispatchesPerHour != 50 || rl.MinDispatchesPerSecond != 0.0138 || rl.OverrideDurationSeconds != 21600 {
		t.Errorf("rate_limits = %+v", rl)
	}
	r := q.RetrySet
	if r.MaxCooldownSeconds != 3600 || r.RetryAfterCountsAsAttempt || r.MaxRetryAfterRetries != 100 {
		t.Errorf("retry = %+v", r)
	}
	o := q.RateLimitOverride
	if o == nil || o.MaxDispatchesPerHour == nil || *o.MaxDispatchesPerHour != 250 || o.MaxBurstSize != 1 ||
		o.Source != "response" || !o.ExpiresAt.Equal(time.Date(2026, 12, 16, 18, 0, 0, 0, time.UTC)) {
		t.Errorf("rate_limit_override = %+v", o)
	}
	e := q.EffectiveRateLimits
	if e.MaxDispatchesPerHour == nil || *e.MaxDispatchesPerHour != 250 || e.MaxConcurrentDispatches != 1 {
		t.Errorf("effective_rate_limits = %+v", e)
	}
	if q.CooldownUntil == nil || !q.CooldownUntil.Equal(time.Date(2026, 12, 16, 12, 30, 0, 0, time.UTC)) {
		t.Errorf("cooldown_until = %v", q.CooldownUntil)
	}
	lc := q.LastCooldown
	if lc == nil || lc.Status != 429 || lc.TaskID != "dm-1" ||
		!lc.StartedAt.Equal(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)) ||
		!lc.Until.Equal(time.Date(2026, 12, 16, 12, 30, 0, 0, time.UTC)) {
		t.Errorf("last_cooldown = %+v", lc)
	}
}

func TestQueueWithoutNewFields(t *testing.T) {
	var q Queue
	if err := json.Unmarshal([]byte(`{"name":"q","state":"running","rate_limits":{},"retry":{},
		"rate_limit_override":null,"cooldown_until":null}`), &q); err != nil {
		t.Fatal(err)
	}
	if q.RateLimitOverride != nil || q.CooldownUntil != nil || q.LastCooldown != nil {
		t.Errorf("want nil override/cooldown, got %+v", q)
	}
}

func TestTaskAndStatsReadNewFields(t *testing.T) {
	var task Task
	if err := json.Unmarshal([]byte(`{"id":"t1","queue":"q","state":"expired",
		"expires_at":"2026-12-23T00:00:00Z","retry_after_retries":3}`), &task); err != nil {
		t.Fatal(err)
	}
	if task.State != "expired" || task.RetryAfterRetries != 3 || task.ExpiresAt == nil ||
		!task.ExpiresAt.Equal(time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("task = %+v", task)
	}
	var st QueueStats
	if err := json.Unmarshal([]byte(`{"state":"running","expired":7,"expired_last_1m":1,"expired_last_1h":4}`), &st); err != nil {
		t.Fatal(err)
	}
	if st.Expired != 7 || st.ExpiredLast1m != 1 || st.ExpiredLast1h != 4 {
		t.Errorf("stats = %+v", st)
	}
}

// recorder is a test server that keeps each request's raw JSON body.
func recorder(t *testing.T) (*Client, *[]map[string]json.RawMessage, *[]string) {
	var bodies []map[string]json.RawMessage
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b map[string]json.RawMessage
		json.NewDecoder(r.Body).Decode(&b)
		bodies = append(bodies, b)
		methods = append(methods, r.Method)
		if strings.HasSuffix(r.URL.Path, ":batch") {
			json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
			return
		}
		if strings.Contains(r.URL.Path, "/tasks") {
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(map[string]any{"id": "t1", "queue": "q", "state": "pending"})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"name": "q", "state": "running"})
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "k"), &bodies, &methods
}

func TestPatchRateLimitOverride(t *testing.T) {
	c, bodies, _ := recorder(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)

	// set
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{RateLimitOverride: &RateLimitOverride{
		MaxDispatchesPerHour: Int(250), ExpiresInSeconds: Float64(21600)}}, ""); err != nil {
		t.Fatal(err)
	}
	if got := string((*bodies)[0]["rate_limit_override"]); got != `{"max_dispatches_per_hour":250,"expires_in_seconds":21600}` {
		t.Errorf("set override = %s", got)
	}
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{RateLimitOverride: &RateLimitOverride{
		MaxDispatchesPerSecond: Float64(2), MaxBurstSize: Int(4), ExpiresAt: &at}}, ""); err != nil {
		t.Fatal(err)
	}
	if got := string((*bodies)[1]["rate_limit_override"]); got != `{"max_dispatches_per_second":2,"max_burst_size":4,"expires_at":"2026-12-17T00:00:00Z"}` {
		t.Errorf("set override at = %s", got)
	}

	// clear: explicit JSON null
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{ClearRateLimitOverride: true}, ""); err != nil {
		t.Fatal(err)
	}
	if raw, ok := (*bodies)[2]["rate_limit_override"]; !ok || string(raw) != "null" {
		t.Errorf("clear override: present=%v value=%s", ok, raw)
	}

	// unchanged: key omitted
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{RateLimits: &RateLimits{MaxDispatchesPerHour: Int(500)}}, "running"); err != nil {
		t.Fatal(err)
	}
	if _, ok := (*bodies)[3]["rate_limit_override"]; ok {
		t.Errorf("unset override was sent: %v", (*bodies)[3])
	}
	if string((*bodies)[3]["state"]) != `"running"` {
		t.Errorf("state = %s", (*bodies)[3]["state"])
	}

	// both: rejected before sending
	n := len(*bodies)
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{RateLimitOverride: &RateLimitOverride{}, ClearRateLimitOverride: true}, ""); err == nil {
		t.Error("override + clear accepted")
	}
	if len(*bodies) != n {
		t.Error("override + clear sent a request")
	}
}

func TestOverrideRejectedOutsidePatch(t *testing.T) {
	c, bodies, _ := recorder(t)
	ctx := context.Background()
	for _, cfg := range []QueueConfig{
		{RateLimitOverride: &RateLimitOverride{MaxDispatchesPerHour: Int(1)}},
		{ClearRateLimitOverride: true},
	} {
		if _, err := c.UpsertQueue(ctx, "q", cfg); err == nil {
			t.Error("UpsertQueue accepted an override")
		}
		if _, err := c.CreateQueue(ctx, "q", cfg); err == nil {
			t.Error("CreateQueue accepted an override")
		}
		if _, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p", CreateQueue: &cfg}); err == nil {
			t.Error("CreateTask accepted an override in CreateQueue")
		}
		if _, err := c.CreateTasks(ctx, "q", []TaskCreate{{Path: "/p"}}, WithCreateQueue(cfg)); err == nil {
			t.Error("CreateTasks accepted an override in WithCreateQueue")
		}
	}
	if len(*bodies) != 0 {
		t.Errorf("%d requests sent", len(*bodies))
	}
}

func TestQueueConfigNewFieldsWire(t *testing.T) {
	c, bodies, methods := recorder(t)
	ctx := context.Background()
	cfg := QueueConfig{
		RateLimits: &RateLimits{MaxDispatchesPerHour: Int(500), MinDispatchesPerHour: Int(50), OverrideDurationSeconds: Float64(3600)},
		Retry:      &Retry{MaxCooldownSeconds: Float64(3600), RetryAfterCountsAsAttempt: Bool(false), MaxRetryAfterRetries: Int(20)},
	}
	if _, err := c.UpsertQueue(ctx, "q", cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PatchQueue(ctx, "q", QueueConfig{Retry: &Retry{RetryAfterCountsAsAttempt: Bool(false)}}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpsertQueue(ctx, "q", QueueConfig{RateLimits: &RateLimits{MinDispatchesPerSecond: Float64(0.5)}}); err != nil {
		t.Fatal(err)
	}
	if (*methods)[0] != "PUT" || (*methods)[1] != "PATCH" {
		t.Fatalf("methods = %v", *methods)
	}
	if got := string((*bodies)[0]["rate_limits"]); got != `{"max_dispatches_per_hour":500,"min_dispatches_per_hour":50,"override_duration_seconds":3600}` {
		t.Errorf("rate_limits = %s", got)
	}
	if got := string((*bodies)[0]["retry"]); got != `{"max_cooldown_seconds":3600,"retry_after_counts_as_attempt":false,"max_retry_after_retries":20}` {
		t.Errorf("retry = %s", got)
	}
	if got := string((*bodies)[1]["retry"]); got != `{"retry_after_counts_as_attempt":false}` {
		t.Errorf("patch retry (false must be sent) = %s", got)
	}
	if got := string((*bodies)[2]["rate_limits"]); got != `{"min_dispatches_per_second":0.5}` {
		t.Errorf("min per second = %s", got)
	}
}

func TestTaskExpiryWire(t *testing.T) {
	c, bodies, _ := recorder(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 23, 5, 30, 0, 0, time.FixedZone("IST", 5*3600+1800))

	if _, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p", ExpireAfterSeconds: Float64(7 * 86400)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTask(ctx, "q", TaskCreate{Path: "/p", ExpiresAt: &at}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTasks(ctx, "q", []TaskCreate{
		{Path: "/a", ExpiresAt: &at},
		{Path: "/b", ExpireAfterSeconds: Float64(60)},
		{Path: "/c"},
	}); err != nil {
		t.Fatal(err)
	}
	if got := string((*bodies)[0]["expire_after_seconds"]); got != "604800" {
		t.Errorf("expire_after_seconds = %s", got)
	}
	if _, ok := (*bodies)[0]["expires_at"]; ok {
		t.Error("expires_at sent when unset")
	}
	if got := string((*bodies)[1]["expires_at"]); got != `"2026-12-23T00:00:00Z"` {
		t.Errorf("expires_at = %s", got)
	}
	var items []map[string]json.RawMessage
	if err := json.Unmarshal((*bodies)[2]["tasks"], &items); err != nil {
		t.Fatal(err)
	}
	if string(items[0]["expires_at"]) != `"2026-12-23T00:00:00Z"` || string(items[1]["expire_after_seconds"]) != "60" {
		t.Errorf("batch items = %s", (*bodies)[2]["tasks"])
	}
	if _, ok := items[2]["expires_at"]; ok {
		t.Error("batch item without expiry sent expires_at")
	}
	if _, ok := items[2]["expire_after_seconds"]; ok {
		t.Error("batch item without expiry sent expire_after_seconds")
	}
}
