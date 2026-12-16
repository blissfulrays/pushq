package store

import (
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func hourly(n int) RateLimits {
	r := RateLimits{MaxConcurrentDispatches: 10}
	r.SetPerHour(n)
	return r
}

func TestScaleRateHourlyCompoundsToFloor(t *testing.T) {
	base := hourly(500)
	eff := base
	var got []int
	for i := 0; i < 12; i++ {
		o := ScaleRate(eff, base, 0.5)
		got = append(got, o.MaxDispatchesPerHour)
		if o.MaxBurstSize != 0 || o.MaxDispatchesPerSecond != float64(o.MaxDispatchesPerHour)/3600 {
			t.Fatalf("hourly override must keep burst auto and derive the rate: %+v", o)
		}
		eff = o.apply(base)
	}
	want := []int{250, 125, 62, 31, 15, 7, 3, 1, 1, 1, 1, 1}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("compounding = %v, want %v", got, want)
		}
	}

	// A custom floor stops it earlier.
	base.MinDispatchesPerHour = 100
	o := ScaleRate(hourly(150), base, 0.5)
	if o.MaxDispatchesPerHour != 100 {
		t.Fatalf("floor 100: got %d", o.MaxDispatchesPerHour)
	}
	// A floor above the rate in force never raises it.
	o = ScaleRate(hourly(50), base, 0.5)
	if o.MaxDispatchesPerHour != 50 {
		t.Fatalf("factor raised the rate to %d", o.MaxDispatchesPerHour)
	}
}

func TestScaleRatePerSecond(t *testing.T) {
	base := RateLimits{MaxDispatchesPerSecond: 10, MaxBurstSize: 20, MaxConcurrentDispatches: 5}
	o := ScaleRate(base, base, 0.5)
	if o.MaxDispatchesPerSecond != 5 || o.MaxBurstSize != 10 || o.MaxDispatchesPerHour != 0 {
		t.Fatalf("scaled = %+v", o)
	}
	// Auto burst stays auto.
	auto := RateLimits{MaxDispatchesPerSecond: 10}
	if o := ScaleRate(auto, auto, 0.5); o.MaxBurstSize != 0 {
		t.Fatalf("auto burst became %d", o.MaxBurstSize)
	}
	// Burst never drops below 1; rate stops at the default floor (1/hour).
	tiny := RateLimits{MaxDispatchesPerSecond: 0.0004, MaxBurstSize: 1}
	o = ScaleRate(tiny, tiny, 0.1)
	if o.MaxBurstSize != 1 || math.Abs(o.MaxDispatchesPerSecond-DefaultFloorPerSecond) > 1e-12 {
		t.Fatalf("floor: %+v", o)
	}
	// A custom per-second floor.
	base.MinDispatchesPerSecond = 4
	if o := ScaleRate(base, base, 0.1); o.MaxDispatchesPerSecond != 4 {
		t.Fatalf("custom floor: %+v", o)
	}
}

func TestEffectiveRateLimitsAndExpiry(t *testing.T) {
	q := Queue{RateLimits: hourly(500)}
	q.Throttle.RateOverride = &RateOverride{MaxDispatchesPerHour: 250, MaxDispatchesPerSecond: 250.0 / 3600,
		ExpiresAt: t0.Add(time.Hour), Source: OverrideSourceAPI}
	if eff := q.EffectiveRateLimits(t0); eff.MaxDispatchesPerHour != 250 || eff.MaxConcurrentDispatches != 10 {
		t.Fatalf("active override: %+v", eff)
	}
	if eff := q.EffectiveRateLimits(t0.Add(time.Hour)); eff.MaxDispatchesPerHour != 500 {
		t.Fatalf("expired override still applied: %+v", eff)
	}
	if q.ActiveOverride(t0.Add(time.Hour)) != nil {
		t.Fatal("ActiveOverride after expiry")
	}

	// A per-second override on an hourly base is self-contained.
	q.Throttle.RateOverride = &RateOverride{MaxDispatchesPerSecond: 2, MaxBurstSize: 3, ExpiresAt: t0.Add(time.Hour)}
	if eff := q.EffectiveRateLimits(t0); eff.MaxDispatchesPerHour != 0 || eff.MaxDispatchesPerSecond != 2 || eff.MaxBurstSize != 3 {
		t.Fatalf("per-second override: %+v", eff)
	}
}

func TestApplyThrottleCooldownOnlyExtends(t *testing.T) {
	q := Queue{RateLimits: DefaultRateLimits()}
	th, changed := ApplyThrottle(q, ThrottleInput{Now: t0, CooldownUntil: t0.Add(300 * time.Second), Status: 429, TaskID: "b"})
	if !changed || !th.CooldownUntil.Equal(t0.Add(300*time.Second)) || th.CooldownTaskID != "b" {
		t.Fatalf("first cooldown: %+v changed=%v", th, changed)
	}
	q.Throttle = th
	// A shorter one (arriving later) never shortens it.
	th, changed = ApplyThrottle(q, ThrottleInput{Now: t0.Add(time.Second), CooldownUntil: t0.Add(100 * time.Second), Status: 503, TaskID: "a"})
	if changed || !th.CooldownUntil.Equal(t0.Add(300*time.Second)) || th.CooldownTaskID != "b" {
		t.Fatalf("shorter cooldown changed state: %+v", th)
	}
	// A longer one extends it and becomes the reason.
	th, changed = ApplyThrottle(q, ThrottleInput{Now: t0.Add(2 * time.Second), CooldownUntil: t0.Add(400 * time.Second), Status: 503, TaskID: "c"})
	if !changed || !th.CooldownUntil.Equal(t0.Add(400*time.Second)) || th.CooldownStatus != 503 || th.CooldownTaskID != "c" {
		t.Fatalf("longer cooldown: %+v", th)
	}
}

func TestApplyThrottleOneFactorPerCooldown(t *testing.T) {
	q := Queue{RateLimits: hourly(500)}
	dispatched := t0.Add(-time.Second)
	hit := func(now time.Time, dispatchedAt time.Time, cooldown time.Duration) bool {
		in := ThrottleInput{Now: now, DispatchedAt: dispatchedAt, Status: 429, TaskID: "x", Factor: 0.5}
		if cooldown > 0 {
			in.CooldownUntil = now.Add(cooldown)
		}
		th, changed := ApplyThrottle(q, in)
		q.Throttle = th
		return changed
	}
	rate := func(now time.Time) int { return q.EffectiveRateLimits(now).MaxDispatchesPerHour }

	hit(t0, dispatched, 60*time.Second)
	if rate(t0) != 250 {
		t.Fatalf("first factor: %d", rate(t0))
	}
	if o := q.Throttle.RateOverride; o.Source != OverrideSourceResponse || !o.ExpiresAt.Equal(t0.Add(DefaultOverrideDuration)) {
		t.Fatalf("override: %+v", o)
	}
	// Parallel responses to deliveries that started before the factor was
	// applied, even arriving a moment later: no further halving.
	for i := 1; i <= 3; i++ {
		hit(t0.Add(time.Duration(i)*time.Second), dispatched, 60*time.Second)
	}
	if rate(t0.Add(5*time.Second)) != 250 {
		t.Fatalf("parallel 429s halved again: %d", rate(t0.Add(5*time.Second)))
	}
	// A delivery started after the factor (a forced run) but still inside
	// the cooldown window: ignored too.
	hit(t0.Add(10*time.Second), t0.Add(9*time.Second), 60*time.Second)
	if rate(t0.Add(10*time.Second)) != 250 {
		t.Fatalf("factor inside the cooldown window applied: %d", rate(t0.Add(10*time.Second)))
	}
	// After the cooldown, a new delivery's factor compounds and extends the
	// override's expiry.
	later := t0.Add(2 * time.Minute)
	hit(later, later.Add(-time.Second), 60*time.Second)
	if rate(later) != 125 || !q.Throttle.RateOverride.ExpiresAt.Equal(later.Add(DefaultOverrideDuration)) {
		t.Fatalf("second factor: rate %d, override %+v", rate(later), q.Throttle.RateOverride)
	}

	// Without Retry-After there is no window: the started-before rule alone
	// keeps in-flight responses from compounding.
	q = Queue{RateLimits: hourly(500)}
	hit(t0, dispatched, 0)
	hit(t0.Add(time.Second), dispatched, 0)
	if rate(t0.Add(time.Second)) != 250 {
		t.Fatalf("no-Retry-After parallel factors: %d", rate(t0.Add(time.Second)))
	}
	hit(t0.Add(2*time.Second), t0.Add(1500*time.Millisecond), 0)
	if rate(t0.Add(2*time.Second)) != 125 {
		t.Fatalf("later delivery's factor: %d", rate(t0.Add(2*time.Second)))
	}
}

func TestApplyThrottleFactorKeepsLongerAPIOverride(t *testing.T) {
	base := hourly(500)
	q := Queue{RateLimits: base}
	q.Throttle.RateOverride = &RateOverride{MaxDispatchesPerHour: 400, MaxDispatchesPerSecond: 400.0 / 3600,
		ExpiresAt: t0.Add(48 * time.Hour), Source: OverrideSourceAPI}
	th, _ := ApplyThrottle(q, ThrottleInput{Now: t0, DispatchedAt: t0, Status: 429, Factor: 0.5})
	o := th.RateOverride
	if o.MaxDispatchesPerHour != 200 || !o.ExpiresAt.Equal(t0.Add(48*time.Hour)) || o.Source != OverrideSourceResponse {
		t.Fatalf("factor over an API override: %+v", o)
	}
}

func TestApplyThrottleIgnoresBadFactor(t *testing.T) {
	q := Queue{RateLimits: hourly(500)}
	for _, f := range []float64{0, 1, 1.5, -0.5} {
		if _, changed := ApplyThrottle(q, ThrottleInput{Now: t0, DispatchedAt: t0, Factor: f}); changed {
			t.Fatalf("factor %v applied", f)
		}
	}
}
