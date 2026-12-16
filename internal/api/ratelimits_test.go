package api

import (
	"strings"
	"testing"
	"time"

	"github.com/blissfulrays/pushq/internal/api/types"
	"github.com/blissfulrays/pushq/internal/store"
)

func ptr[T any](v T) *T { return &v }

func TestQueuePutHourlyRateLimit(t *testing.T) {
	u, err := queuePutToUpsert("q", types.QueuePut{RateLimits: &types.RateLimits{
		MaxDispatchesPerHour:    ptr(1800),
		MaxConcurrentDispatches: ptr(4),
	}})
	if err != nil {
		t.Fatal(err)
	}
	rl := u.RateLimits
	if rl.MaxDispatchesPerHour != 1800 || rl.MaxDispatchesPerSecond != 0.5 ||
		rl.MaxBurstSize != 0 || rl.MaxConcurrentDispatches != 4 {
		t.Fatalf("rate limits = %+v", rl)
	}
	if b := rl.EffectiveBurst(); b != 1 {
		t.Fatalf("effective burst = %d, want 1", b)
	}

	resp := queueToResponse(store.Queue{RateLimits: rl}, time.Now())
	if resp.RateLimits.MaxDispatchesPerHour == nil || *resp.RateLimits.MaxDispatchesPerHour != 1800 {
		t.Fatalf("response per_hour = %v", resp.RateLimits.MaxDispatchesPerHour)
	}
	if resp := queueToResponse(store.Queue{RateLimits: store.DefaultRateLimits()}, time.Now()); resp.RateLimits.MaxDispatchesPerHour != nil {
		t.Fatalf("per-second queue reports per_hour %d", *resp.RateLimits.MaxDispatchesPerHour)
	}
}

func TestRateLimitsRequestConflicts(t *testing.T) {
	cases := []struct {
		name string
		rl   types.RateLimits
		want string // substring of the error; "" = ok
	}{
		{"hourly only", types.RateLimits{MaxDispatchesPerHour: ptr(100)}, ""},
		{"hourly + concurrency", types.RateLimits{MaxDispatchesPerHour: ptr(100), MaxConcurrentDispatches: ptr(2)}, ""},
		{"hourly + per second", types.RateLimits{MaxDispatchesPerHour: ptr(100), MaxDispatchesPerSecond: ptr(1.0)}, "cannot be combined with max_dispatches_per_second"},
		{"hourly + burst", types.RateLimits{MaxDispatchesPerHour: ptr(100), MaxBurstSize: ptr(5)}, "cannot be combined with max_burst_size"},
		{"hourly zero", types.RateLimits{MaxDispatchesPerHour: ptr(0)}, "must be in [1, 36000000]"},
		{"hourly negative", types.RateLimits{MaxDispatchesPerHour: ptr(-1)}, "must be in [1, 36000000]"},
		{"hourly too high", types.RateLimits{MaxDispatchesPerHour: ptr(36_000_001)}, "must be in [1, 36000000]"},
		{"hourly max", types.RateLimits{MaxDispatchesPerHour: ptr(36_000_000)}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rl := tc.rl
			_, putErr := queuePutToUpsert("q", types.QueuePut{RateLimits: &rl})
			_, patchErr := queuePatchToStore(types.QueuePatch{RateLimits: &rl}, time.Now())
			for kind, err := range map[string]error{"PUT": putErr, "PATCH": patchErr} {
				switch {
				case tc.want == "" && err != nil:
					t.Errorf("%s: unexpected error %v", kind, err)
				case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
					t.Errorf("%s: error = %v, want %q", kind, err, tc.want)
				}
			}
		})
	}
}

func TestPatchRateLimitModes(t *testing.T) {
	apply := func(start store.RateLimits, rl types.RateLimits) (store.RateLimits, error) {
		p, err := queuePatchToStore(types.QueuePatch{RateLimits: &rl}, time.Now())
		if err != nil {
			return start, err
		}
		p.ApplyRateLimits(&start)
		return start, validateUpsert(store.QueueUpsert{
			Name: "q", RateLimits: start, Retry: store.DefaultRetryConfig(),
		})
	}
	perSecond := store.RateLimits{MaxDispatchesPerSecond: 5, MaxBurstSize: 20, MaxConcurrentDispatches: 3}
	hourly := store.RateLimits{MaxConcurrentDispatches: 3}
	hourly.SetPerHour(360)

	// per-second → hourly: custom burst goes back to auto, concurrency kept.
	got, err := apply(perSecond, types.RateLimits{MaxDispatchesPerHour: ptr(720)})
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxDispatchesPerHour != 720 || got.MaxDispatchesPerSecond != 0.2 ||
		got.MaxBurstSize != 0 || got.MaxConcurrentDispatches != 3 {
		t.Fatalf("switch to hourly = %+v", got)
	}

	// hourly → per-second.
	got, err = apply(hourly, types.RateLimits{MaxDispatchesPerSecond: ptr(2.0)})
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxDispatchesPerHour != 0 || got.MaxDispatchesPerSecond != 2 {
		t.Fatalf("switch to per-second = %+v", got)
	}

	// Concurrency alone leaves hourly mode in place.
	got, err = apply(hourly, types.RateLimits{MaxConcurrentDispatches: ptr(9)})
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxDispatchesPerHour != 360 || got.MaxConcurrentDispatches != 9 {
		t.Fatalf("concurrency patch = %+v", got)
	}

	// A custom burst on an hourly queue is rejected; burst 0 (auto) is fine.
	if _, err := apply(hourly, types.RateLimits{MaxBurstSize: ptr(5)}); err == nil ||
		!strings.Contains(err.Error(), "max_burst_size cannot be set on a queue that uses max_dispatches_per_hour") {
		t.Fatalf("burst on hourly queue: err = %v", err)
	}
	if _, err := apply(hourly, types.RateLimits{MaxBurstSize: ptr(0)}); err != nil {
		t.Fatalf("auto burst on hourly queue: %v", err)
	}

	// Switching to per-second and setting a burst in one patch is allowed.
	got, err = apply(hourly, types.RateLimits{MaxDispatchesPerSecond: ptr(4.0), MaxBurstSize: ptr(8)})
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxDispatchesPerHour != 0 || got.MaxBurstSize != 8 {
		t.Fatalf("switch with burst = %+v", got)
	}
}
