package storetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/blissfulrays/pushq/internal/store"
)

// runThrottleAndExpiry covers Retry-After cooldowns, rate overrides and task
// expiry.
func runThrottleAndExpiry(t *testing.T, factory Factory) {
	ctx := context.Background()

	t.Run("RetryAfterAndRateFactorConfigRoundTrip", func(t *testing.T) {
		s := factory(t)
		q := mustQueue(t, s, "plain")
		if q.Retry.MaxCooldown != 30*time.Second || q.Retry.RetryAfterUncounted || q.Retry.MaxRetryAfterRetries != 100 {
			t.Fatalf("defaults: %+v", q.Retry)
		}
		if q.RateLimits.MinDispatchesPerHour != 0 || q.RateLimits.MinDispatchesPerSecond != 0 || q.RateLimits.OverrideDuration != 0 {
			t.Fatalf("rate defaults: %+v", q.RateLimits)
		}
		if q.Throttle.CooldownUntil != nil || q.Throttle.RateOverride != nil {
			t.Fatalf("fresh queue has throttle state: %+v", q.Throttle)
		}

		u := upsert("custom")
		u.RateLimits.SetPerHour(500)
		u.RateLimits.MinDispatchesPerHour = 50
		u.RateLimits.OverrideDuration = 2 * time.Hour
		u.Retry.MaxCooldown = time.Hour
		u.Retry.RetryAfterUncounted = true
		u.Retry.MaxRetryAfterRetries = 7
		q, _, err := s.UpsertQueue(ctx, u, t0)
		if err != nil {
			t.Fatal(err)
		}
		if q.RateLimits != u.RateLimits || q.Retry != u.Retry {
			t.Fatalf("round trip:\n got %+v %+v\nwant %+v %+v", q.RateLimits, q.Retry, u.RateLimits, u.Retry)
		}
		if _, outcome, err := s.UpsertQueue(ctx, u, t0.Add(time.Minute)); err != nil || outcome != store.UpsertNoop {
			t.Fatalf("same config: outcome=%v err=%v", outcome, err)
		}

		// Patching the new fields, and a per-second floor once per-second.
		uncounted := false
		retries := 9
		cd := 10 * time.Minute
		rate := 2.0
		floor := 0.5
		q, err = s.PatchQueue(ctx, "custom", store.QueuePatch{
			RetryAfterUncounted: &uncounted, RetryMaxRetryAfterRetries: &retries, RetryMaxCooldown: &cd,
			MaxDispatchesPerSecond: &rate, MinDispatchesPerSecond: &floor,
		}, t0.Add(2*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if q.Retry.RetryAfterUncounted || q.Retry.MaxRetryAfterRetries != 9 || q.Retry.MaxCooldown != cd {
			t.Fatalf("patched retry: %+v", q.Retry)
		}
		if q.RateLimits.MaxDispatchesPerHour != 0 || q.RateLimits.MinDispatchesPerHour != 0 ||
			q.RateLimits.MinDispatchesPerSecond != 0.5 || q.RateLimits.OverrideDuration != 2*time.Hour {
			t.Fatalf("patched rate limits: %+v", q.RateLimits)
		}
	})

	t.Run("ThrottlePersistsExtendsAndSurvivesUpserts", func(t *testing.T) {
		s := factory(t)
		u := upsert("q1")
		u.RateLimits.SetPerHour(500)
		q, _, err := s.UpsertQueue(ctx, u, t0)
		if err != nil {
			t.Fatal(err)
		}
		v0 := q.ConfigVersion

		q, err = s.Throttle(ctx, q.ID, store.ThrottleInput{
			Now: t0, DispatchedAt: t0.Add(-time.Second), CooldownUntil: t0.Add(30 * time.Minute),
			Status: 429, TaskID: "a", Factor: 0.5,
		})
		if err != nil {
			t.Fatal(err)
		}
		if q.ConfigVersion <= v0 || !q.UpdatedAt.Equal(t0) {
			t.Fatalf("version %d→%d, updated_at %v", v0, q.ConfigVersion, q.UpdatedAt)
		}
		got, err := s.GetQueue(ctx, "q1")
		if err != nil {
			t.Fatal(err)
		}
		th := got.Throttle
		if th.CooldownUntil == nil || !th.CooldownUntil.Equal(t0.Add(30*time.Minute)) || th.CooldownStatus != 429 ||
			th.CooldownTaskID != "a" || th.CooldownStartedAt == nil || !th.CooldownStartedAt.Equal(t0) {
			t.Fatalf("cooldown not stored: %+v", th)
		}
		o := th.RateOverride
		if o == nil || o.MaxDispatchesPerHour != 250 || o.Source != store.OverrideSourceResponse ||
			!o.ExpiresAt.Equal(t0.Add(store.DefaultOverrideDuration)) {
			t.Fatalf("override not stored: %+v", o)
		}
		if got.EffectiveRateLimits(t0).MaxDispatchesPerHour != 250 {
			t.Fatalf("effective: %+v", got.EffectiveRateLimits(t0))
		}

		// A shorter cooldown (and a parallel factor) change nothing.
		q2, err := s.Throttle(ctx, q.ID, store.ThrottleInput{
			Now: t0.Add(time.Second), DispatchedAt: t0.Add(-time.Second), CooldownUntil: t0.Add(time.Minute),
			Status: 503, TaskID: "b", Factor: 0.5,
		})
		if err != nil {
			t.Fatal(err)
		}
		if q2.ConfigVersion != q.ConfigVersion || q2.Throttle.CooldownTaskID != "a" ||
			q2.Throttle.RateOverride.MaxDispatchesPerHour != 250 {
			t.Fatalf("no-op throttle changed the queue: %+v", q2.Throttle)
		}

		// A config upsert and a base rate patch keep throttle state.
		u.RateLimits.SetPerHour(600)
		if _, _, err := s.UpsertQueue(ctx, u, t0.Add(2*time.Second)); err != nil {
			t.Fatal(err)
		}
		perHour := 1000
		got, err = s.PatchQueue(ctx, "q1", store.QueuePatch{MaxDispatchesPerHour: &perHour}, t0.Add(3*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if got.RateLimits.MaxDispatchesPerHour != 1000 || got.Throttle.RateOverride == nil ||
			got.Throttle.RateOverride.MaxDispatchesPerHour != 250 || got.Throttle.CooldownUntil == nil {
			t.Fatalf("throttle lost on config change: %+v %+v", got.RateLimits, got.Throttle)
		}
		if _, err := s.Throttle(ctx, 999999, store.ThrottleInput{Now: t0}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("unknown queue: %v", err)
		}
	})

	t.Run("ResumeEndsCooldownAndReleasesHeldTasks", func(t *testing.T) {
		s := factory(t)
		q := mustQueue(t, s, "q1")
		until := t0.Add(30 * time.Minute)

		// "held" got a 429 and was rescheduled to the cooldown end; "later"
		// is simply scheduled inside the window; "after" is past it.
		mustTask(t, s, newTask("q1", "held", t0), t0)
		claimed := claimAll(t, s, q, 1, t0, "tok")
		att := store.Attempt{TaskPK: claimed[0].PK, QueueID: q.ID, Number: 1, DispatchTime: t0, ResponseStatus: 429, ErrorKind: store.ErrKindNon2xx}
		if ok, err := s.FinishAttempt(ctx, t0, claimed[0].PK, "tok", att, store.OutcomeRetry, until); err != nil || !ok {
			t.Fatalf("finish: ok=%v err=%v", ok, err)
		}
		mustTask(t, s, newTask("q1", "later", t0.Add(10*time.Minute)), t0)
		mustTask(t, s, newTask("q1", "after", until.Add(time.Minute)), t0)
		if _, err := s.Throttle(ctx, q.ID, store.ThrottleInput{Now: t0, CooldownUntil: until, Status: 429, TaskID: "held"}); err != nil {
			t.Fatal(err)
		}

		// Pausing keeps the cooldown.
		paused, err := s.SetQueueState(ctx, "q1", store.QueuePaused, t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if !paused.CoolingDown(t0.Add(time.Minute)) {
			t.Fatal("pause ended the cooldown")
		}

		now := t0.Add(2 * time.Minute)
		resumed, err := s.SetQueueState(ctx, "q1", store.QueueRunning, now)
		if err != nil {
			t.Fatal(err)
		}
		if resumed.State != store.QueueRunning || resumed.CoolingDown(now) {
			t.Fatalf("resume: state=%s cooldown=%v", resumed.State, resumed.Throttle.CooldownUntil)
		}
		if resumed.Throttle.CooldownTaskID != "held" || resumed.Throttle.CooldownStartedAt == nil {
			t.Fatalf("last cooldown reason lost: %+v", resumed.Throttle)
		}
		sched := func(id string) time.Time {
			task, err := s.GetTask(ctx, "q1", id, store.ViewBasic)
			if err != nil {
				t.Fatal(err)
			}
			return task.ScheduleTime
		}
		if !sched("held").Equal(now) {
			t.Fatalf("held task not released: %v", sched("held"))
		}
		if !sched("later").Equal(t0.Add(10*time.Minute)) || !sched("after").Equal(until.Add(time.Minute)) {
			t.Fatalf("unrelated tasks moved: later=%v after=%v", sched("later"), sched("after"))
		}

		// Resume on a running queue that is cooling down ends it too, and
		// so does PATCH state=running.
		for _, viaPatch := range []bool{false, true} {
			now = now.Add(time.Minute)
			if _, err := s.Throttle(ctx, q.ID, store.ThrottleInput{Now: now, CooldownUntil: now.Add(time.Hour), Status: 503, TaskID: "x"}); err != nil {
				t.Fatal(err)
			}
			var out store.Queue
			if viaPatch {
				running := store.QueueRunning
				out, err = s.PatchQueue(ctx, "q1", store.QueuePatch{State: &running}, now)
			} else {
				out, err = s.SetQueueState(ctx, "q1", store.QueueRunning, now)
			}
			if err != nil {
				t.Fatal(err)
			}
			if out.CoolingDown(now) {
				t.Fatalf("viaPatch=%v: cooldown not ended", viaPatch)
			}
		}
	})

	t.Run("PatchRateOverrideSetAndClear", func(t *testing.T) {
		s := factory(t)
		mustQueue(t, s, "q1")
		o := store.RateOverride{MaxDispatchesPerSecond: 3, MaxBurstSize: 2, ExpiresAt: t0.Add(time.Hour), Source: store.OverrideSourceAPI}
		called := false
		q, err := s.PatchQueue(ctx, "q1", store.QueuePatch{RateOverride: &o, ValidateOverride: func(u store.QueueUpsert, got store.RateOverride) error {
			called = true
			return nil
		}}, t0)
		if err != nil {
			t.Fatal(err)
		}
		if !called {
			t.Fatal("ValidateOverride not called")
		}
		got := q.Throttle.RateOverride
		if got == nil || got.MaxDispatchesPerSecond != 3 || got.MaxBurstSize != 2 || got.Source != "api" || !got.ExpiresAt.Equal(t0.Add(time.Hour)) {
			t.Fatalf("override: %+v", got)
		}
		eff := q.EffectiveRateLimits(t0)
		if eff.MaxDispatchesPerSecond != 3 || eff.EffectiveBurst() != 2 || eff.MaxConcurrentDispatches != q.RateLimits.MaxConcurrentDispatches {
			t.Fatalf("effective: %+v", eff)
		}

		// A validation error aborts the patch.
		boom := errors.New("boom")
		if _, err := s.PatchQueue(ctx, "q1", store.QueuePatch{RateOverride: &o, ValidateOverride: func(store.QueueUpsert, store.RateOverride) error {
			return boom
		}}, t0); !errors.Is(err, boom) {
			t.Fatalf("validation error = %v", err)
		}

		q, err = s.PatchQueue(ctx, "q1", store.QueuePatch{ClearRateOverride: true}, t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if q.Throttle.RateOverride != nil {
			t.Fatalf("not cleared: %+v", q.Throttle.RateOverride)
		}
		// Clearing again is a no-op.
		q2, err := s.PatchQueue(ctx, "q1", store.QueuePatch{ClearRateOverride: true}, t0.Add(2*time.Minute))
		if err != nil || q2.ConfigVersion != q.ConfigVersion {
			t.Fatalf("second clear: v%d→v%d err=%v", q.ConfigVersion, q2.ConfigVersion, err)
		}
	})

	t.Run("UncountedRetryGivesTheAttemptBack", func(t *testing.T) {
		s := factory(t)
		q := mustQueue(t, s, "q1")
		mustTask(t, s, newTask("q1", "a", t0), t0)
		for i := 1; i <= 2; i++ {
			now := t0.Add(time.Duration(i) * time.Minute)
			c := claimAll(t, s, q, 1, now, "tok")
			if len(c) != 1 || c[0].DispatchCount != 1 {
				t.Fatalf("claim %d: %+v", i, c)
			}
			att := store.Attempt{TaskPK: c[0].PK, QueueID: q.ID, Number: c[0].DispatchCount, DispatchTime: now,
				ResponseStatus: 429, ErrorKind: store.ErrKindNon2xx, Uncounted: true}
			if ok, err := s.FinishAttempt(ctx, now, c[0].PK, "tok", att, store.OutcomeRetry, now); err != nil || !ok {
				t.Fatalf("finish %d: ok=%v err=%v", i, ok, err)
			}
			got, err := s.GetTask(ctx, "q1", "a", store.ViewBasic)
			if err != nil {
				t.Fatal(err)
			}
			if got.DispatchCount != 0 || got.RetryAfterRetries != i || got.ResponseCount != i {
				t.Fatalf("after uncounted retry %d: dispatch=%d retry_after=%d responses=%d",
					i, got.DispatchCount, got.RetryAfterRetries, got.ResponseCount)
			}
		}
		atts, err := s.ListAttempts(ctx, "q1", "a")
		if err != nil || len(atts) != 2 || atts[0].ID < atts[1].ID {
			t.Fatalf("attempts (newest first): %+v err=%v", atts, err)
		}
	})

	t.Run("TaskExpiry", func(t *testing.T) {
		s := factory(t)
		q := mustQueue(t, s, "q1")
		exp := t0.Add(time.Minute)
		nt := newTask("q1", "exp", t0)
		nt.ExpiresAt = &exp
		created := mustTask(t, s, nt, t0)
		if created.ExpiresAt == nil || !created.ExpiresAt.Equal(exp) {
			t.Fatalf("created expires_at = %v", created.ExpiresAt)
		}
		mustTask(t, s, newTask("q1", "plain", t0.Add(2*time.Minute)), t0)
		got, err := s.GetTask(ctx, "q1", "exp", store.ViewBasic)
		if err != nil || got.ExpiresAt == nil || !got.ExpiresAt.Equal(exp) {
			t.Fatalf("get expires_at = %v err=%v", got.ExpiresAt, err)
		}

		// From expires_at on it is never claimed, nor reported as next.
		at := exp
		if c := claimAll(t, s, q, 10, at, "tok"); len(c) != 0 {
			t.Fatalf("claimed an expired task: %+v", c)
		}
		next, err := s.NextPending(ctx, q.ID, at)
		if err != nil || next == nil || !next.Equal(t0.Add(2*time.Minute)) {
			t.Fatalf("next pending = %v err=%v", next, err)
		}
		if _, err := s.ForceRun(ctx, "q1", "exp", at); !errors.Is(err, store.ErrFailedPrecondition) {
			t.Fatalf("force-run expired: %v", err)
		}
		if _, ok, err := s.ClaimTaskForRun(ctx, at, "tok", time.Minute, created.PK); err != nil || ok {
			t.Fatalf("claim-for-run expired: ok=%v err=%v", ok, err)
		}

		if l, err := s.ListExpiredPending(ctx, exp.Add(-time.Millisecond), 10); err != nil || len(l) != 0 {
			t.Fatalf("listed before expiry: %d err=%v", len(l), err)
		}
		l, err := s.ListExpiredPending(ctx, at, 10)
		if err != nil || len(l) != 1 || l[0].ID != "exp" {
			t.Fatalf("expired pending: %+v err=%v", l, err)
		}
		if ok, err := s.ExpireTask(ctx, at, l[0].PK); err != nil || !ok {
			t.Fatalf("expire: ok=%v err=%v", ok, err)
		}
		if ok, _ := s.ExpireTask(ctx, at, l[0].PK); ok {
			t.Fatal("expired twice")
		}
		got, _ = s.GetTask(ctx, "q1", "exp", store.ViewBasic)
		if got.State != store.TaskExpired || got.FinishedAt == nil {
			t.Fatalf("state = %s finished=%v", got.State, got.FinishedAt)
		}

		// Through FinishAttempt (a retry that would run past expires_at).
		exp2 := t0.Add(time.Hour)
		nt = newTask("q1", "retry-expires", t0)
		nt.ExpiresAt = &exp2
		mustTask(t, s, nt, t0)
		c := claimAll(t, s, q, 1, t0.Add(time.Minute), "tok2")
		if len(c) != 1 || c[0].ID != "retry-expires" {
			t.Fatalf("claim: %+v", c)
		}
		att := store.Attempt{TaskPK: c[0].PK, QueueID: q.ID, Number: 1, DispatchTime: t0.Add(time.Minute), ResponseStatus: 500, ErrorKind: store.ErrKindNon2xx}
		if ok, err := s.FinishAttempt(ctx, t0.Add(time.Minute), c[0].PK, "tok2", att, store.OutcomeExpired, time.Time{}); err != nil || !ok {
			t.Fatalf("finish expired: ok=%v err=%v", ok, err)
		}

		// A failed task, to tell the filters apart.
		mustTask(t, s, newTask("q1", "fails", t0), t0)
		c = claimAll(t, s, q, 1, t0.Add(2*time.Minute), "tok3")
		att = store.Attempt{TaskPK: c[0].PK, QueueID: q.ID, Number: 1, DispatchTime: t0.Add(2 * time.Minute), ResponseStatus: 500, ErrorKind: store.ErrKindNon2xx}
		if ok, err := s.FinishAttempt(ctx, t0.Add(2*time.Minute), c[0].PK, "tok3", att, store.OutcomeFailed, time.Time{}); err != nil || !ok {
			t.Fatalf("finish failed: ok=%v err=%v", ok, err)
		}

		ids := func(state store.TaskState) []string {
			tasks, _, err := s.ListTasks(ctx, store.ListTasksOpts{Queue: "q1", State: state})
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for _, task := range tasks {
				out = append(out, task.ID)
			}
			return out
		}
		if got := ids(store.TaskExpired); len(got) != 2 {
			t.Fatalf("expired filter: %v", got)
		}
		if got := ids(store.TaskFailed); len(got) != 1 || got[0] != "fails" {
			t.Fatalf("failed filter: %v", got)
		}

		// Both expired at t0+1m.
		st, err := s.QueueStats(ctx, "q1", "", t0.Add(90*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if st.Failed != 1 || st.Expired != 2 || st.Expired1m != 2 || st.Expired1h != 2 {
			t.Fatalf("stats: failed=%d expired=%d 1m=%d 1h=%d", st.Failed, st.Expired, st.Expired1m, st.Expired1h)
		}
		st, err = s.QueueStats(ctx, "q1", "", t0.Add(3*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if st.Expired != 2 || st.Expired1m != 0 || st.Expired1h != 2 {
			t.Fatalf("stats: failed=%d expired=%d 1m=%d 1h=%d", st.Failed, st.Expired, st.Expired1m, st.Expired1h)
		}

		// Batch create keeps per-task expiry.
		e1, e2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
		b1, b2 := newTask("q1", "b1", t0), newTask("q1", "b2", t0)
		b1.ExpiresAt, b2.ExpiresAt = &e1, &e2
		res, err := s.CreateTasks(ctx, []store.NewTask{b1, b2, newTask("q1", "b3", t0)}, t0)
		if err != nil {
			t.Fatal(err)
		}
		for i, want := range []*time.Time{&e1, &e2, nil} {
			got, err := s.GetTask(ctx, "q1", res[i].Task.ID, store.ViewBasic)
			if err != nil {
				t.Fatal(err)
			}
			if (want == nil) != (got.ExpiresAt == nil) || (want != nil && !got.ExpiresAt.Equal(*want)) {
				t.Fatalf("batch item %d expires_at = %v, want %v", i, got.ExpiresAt, want)
			}
		}
	})
}
