package api

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/blissfulrays/pushq/internal/api/types"
	"github.com/blissfulrays/pushq/internal/config"
	"github.com/blissfulrays/pushq/internal/httpheader"
	"github.com/blissfulrays/pushq/internal/store"
)

var (
	// A queue name is one or more '/'-separated segments; every segment but
	// the last is a folder ("user/instagram" is queue "instagram" in folder
	// "user"). Folders are purely a naming convention — they have no config
	// of their own and exist as long as some queue name uses them.
	queueNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*(/[a-z0-9][a-z0-9-]*)*$`)
	taskIDRe    = regexp.MustCompile(`^[A-Za-z0-9_-]{1,500}$`)
)

var allowedMethods = map[string]bool{
	"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true, "HEAD": true, "OPTIONS": true,
}

var bodyMethods = map[string]bool{"POST": true, "PUT": true, "PATCH": true}

// reservedHeaders cannot be set on tasks or queue overrides; the transport or
// the dispatcher owns them.
var reservedHeaders = map[string]bool{
	"host": true, "content-length": true, "transfer-encoding": true, "connection": true,
	"keep-alive": true, "upgrade": true, "te": true, "trailer": true,
}

type badRequest struct{ msg string }

func (e badRequest) Error() string { return e.msg }

func errf(format string, args ...any) error { return badRequest{fmt.Sprintf(format, args...)} }

const maxQueueNameLen = 200

func validQueueName(name string) error {
	if len(name) > maxQueueNameLen || !queueNameRe.MatchString(name) {
		return errf("queue name must be 1-%d chars of '/'-separated segments, each matching [a-z0-9][a-z0-9-]* (e.g. \"user/instagram\"), got %q",
			maxQueueNameLen, name)
	}
	return nil
}

func validTaskID(id string) error {
	if !taskIDRe.MatchString(id) {
		return errf("task_id must match [A-Za-z0-9_-]{1,500}")
	}
	return nil
}

// maxSeconds is the largest number of seconds a time.Duration can hold.
const maxSeconds = float64(math.MaxInt64) / float64(time.Second)

// maxDelaySeconds caps delay_seconds at 100 years.
const maxDelaySeconds = 100 * 365 * 24 * 3600

// secondsToDuration converts API seconds to a Duration, saturating instead of
// overflowing (an out-of-range float-to-int conversion would wrap to a
// negative value and slip past "too far ahead" checks).
func secondsToDuration(s float64) time.Duration {
	switch {
	case s >= maxSeconds:
		return time.Duration(math.MaxInt64)
	case s <= -maxSeconds:
		return time.Duration(math.MinInt64)
	}
	return time.Duration(s * float64(time.Second))
}

func durationToSeconds(d time.Duration) float64 {
	return d.Seconds()
}

func validateHeaders(h map[string]string, maxBytes int64) error {
	var size int64
	for k, v := range h {
		if k == "" {
			return errf("empty header name")
		}
		if !httpheader.ValidName(k) {
			return errf("invalid header name %q", k)
		}
		if !httpheader.ValidValue(v) {
			return errf("header %q has an invalid value (control characters such as CR, LF or NUL are not allowed)", k)
		}
		if reservedHeaders[strings.ToLower(k)] {
			return errf("header %q is reserved", k)
		}
		size += int64(len(k) + len(v))
	}
	if size > maxBytes {
		return errf("headers exceed %d bytes", maxBytes)
	}
	return nil
}

func validateRetryConfig(rc store.RetryConfig) error {
	if rc.MaxAttempts < -1 || rc.MaxAttempts == 0 {
		return errf("retry.max_attempts must be -1 (unlimited) or >= 1")
	}
	if rc.MaxRetryDuration < 0 {
		return errf("retry.max_retry_duration_seconds must be >= 0")
	}
	if rc.MinBackoff < 0 {
		return errf("retry.min_backoff_seconds must be >= 0")
	}
	if rc.MaxBackoff < rc.MinBackoff {
		return errf("retry.max_backoff_seconds must be >= min_backoff_seconds")
	}
	if rc.MaxDoublings < 0 || rc.MaxDoublings > 31 {
		return errf("retry.max_doublings must be in [0, 31]")
	}
	return nil
}

// queuePutToUpsert applies PUT semantics: full desired config, defaults for
// omitted fields, signing_secret omitted = keep.
func queuePutToUpsert(name string, p types.QueuePut) (store.QueueUpsert, error) {
	u := store.QueueUpsert{
		Name:       name,
		RateLimits: store.DefaultRateLimits(),
		Retry:      store.DefaultRetryConfig(),
		KeepSecret: true,
	}
	if p.RateLimits != nil {
		if err := checkRateLimitsRequest(p.RateLimits); err != nil {
			return u, err
		}
		if p.RateLimits.MaxDispatchesPerSecond != nil {
			u.RateLimits.MaxDispatchesPerSecond = *p.RateLimits.MaxDispatchesPerSecond
		}
		if p.RateLimits.MaxDispatchesPerHour != nil {
			u.RateLimits.SetPerHour(*p.RateLimits.MaxDispatchesPerHour)
		}
		if p.RateLimits.MaxBurstSize != nil {
			u.RateLimits.MaxBurstSize = *p.RateLimits.MaxBurstSize
		}
		if p.RateLimits.MaxConcurrentDispatches != nil {
			u.RateLimits.MaxConcurrentDispatches = *p.RateLimits.MaxConcurrentDispatches
		}
		if p.RateLimits.MinDispatchesPerSecond != nil {
			u.RateLimits.MinDispatchesPerSecond = *p.RateLimits.MinDispatchesPerSecond
		}
		if p.RateLimits.MinDispatchesPerHour != nil {
			u.RateLimits.MinDispatchesPerHour = *p.RateLimits.MinDispatchesPerHour
		}
		if p.RateLimits.OverrideDurationSeconds != nil {
			u.RateLimits.OverrideDuration = secondsToDuration(*p.RateLimits.OverrideDurationSeconds)
		}
	}
	if p.Retry != nil {
		if err := checkQueueRetryRequest(p.Retry); err != nil {
			return u, err
		}
		if p.Retry.MaxCooldownSeconds != nil {
			u.Retry.MaxCooldown = secondsToDuration(*p.Retry.MaxCooldownSeconds)
		}
		if p.Retry.RetryAfterCountsAsAttempt != nil {
			u.Retry.RetryAfterUncounted = !*p.Retry.RetryAfterCountsAsAttempt
		}
		if p.Retry.MaxRetryAfterRetries != nil {
			u.Retry.MaxRetryAfterRetries = *p.Retry.MaxRetryAfterRetries
		}
		if p.Retry.MaxAttempts != nil {
			u.Retry.MaxAttempts = *p.Retry.MaxAttempts
		}
		if p.Retry.MaxRetryDurationSeconds != nil {
			u.Retry.MaxRetryDuration = secondsToDuration(*p.Retry.MaxRetryDurationSeconds)
		}
		if p.Retry.MinBackoffSeconds != nil {
			u.Retry.MinBackoff = secondsToDuration(*p.Retry.MinBackoffSeconds)
		}
		if p.Retry.MaxBackoffSeconds != nil {
			u.Retry.MaxBackoff = secondsToDuration(*p.Retry.MaxBackoffSeconds)
		}
		if p.Retry.MaxDoublings != nil {
			u.Retry.MaxDoublings = *p.Retry.MaxDoublings
		}
	}
	if p.Target != nil {
		if p.Target.BaseURL != nil {
			u.Target.BaseURL = *p.Target.BaseURL
		}
		if p.Target.Method != nil {
			u.Target.Method = strings.ToUpper(*p.Target.Method)
		}
		u.Target.HeaderOverrides = p.Target.Headers
		if p.Target.SigningSecret != nil {
			u.Target.SigningSecret = *p.Target.SigningSecret
			u.KeepSecret = false
		}
	}
	if p.DeadLetterQueue != nil {
		u.DeadLetterQueue = *p.DeadLetterQueue
	}
	if err := validateUpsert(u); err != nil {
		return u, err
	}
	return u, nil
}

// maxDispatchesPerHour matches the 10000/s cap on max_dispatches_per_second.
const maxDispatchesPerHour = 10000 * 3600

// checkRateLimitsRequest rejects rate-limit fields that cannot be combined in
// one request. max_dispatches_per_hour replaces both the per-second rate and
// the burst: a custom burst would let a queue exceed the hourly limit.
func checkRateLimitsRequest(rl *types.RateLimits) error {
	if rl.MinDispatchesPerHour != nil && rl.MaxDispatchesPerSecond != nil {
		return errf("rate_limits.min_dispatches_per_hour cannot be combined with max_dispatches_per_second; use min_dispatches_per_second")
	}
	if rl.MinDispatchesPerHour != nil && rl.MinDispatchesPerSecond != nil {
		return errf("rate_limits.min_dispatches_per_hour cannot be combined with min_dispatches_per_second")
	}
	if rl.OverrideDurationSeconds != nil && (*rl.OverrideDurationSeconds < 1 || *rl.OverrideDurationSeconds > maxOverrideSeconds) {
		return errf("rate_limits.override_duration_seconds must be in [1, %d]", maxOverrideSeconds)
	}
	if rl.MaxDispatchesPerHour == nil {
		return nil
	}
	if rl.MinDispatchesPerSecond != nil {
		return errf("rate_limits.max_dispatches_per_hour cannot be combined with min_dispatches_per_second; use min_dispatches_per_hour")
	}
	if rl.MaxDispatchesPerSecond != nil {
		return errf("rate_limits.max_dispatches_per_hour cannot be combined with max_dispatches_per_second")
	}
	if rl.MaxBurstSize != nil {
		return errf("rate_limits.max_dispatches_per_hour cannot be combined with max_burst_size")
	}
	if n := *rl.MaxDispatchesPerHour; n < 1 || n > maxDispatchesPerHour {
		return errf("rate_limits.max_dispatches_per_hour must be in [1, %d]", maxDispatchesPerHour)
	}
	return nil
}

// maxOverrideSeconds caps how long a rate override lasts: 30 days.
const maxOverrideSeconds = 30 * 24 * 3600

// maxCooldownSeconds caps retry.max_cooldown_seconds: 24 hours, as long as
// a Retry-After header is honored.
const maxCooldownSeconds = 86400

// maxRetryAfterRetries caps retry.max_retry_after_retries.
const maxRetryAfterRetries = 10000

// checkQueueRetryRequest range-checks the queue-only retry fields as sent
// (so a negative or fractional value is not silently rounded).
func checkQueueRetryRequest(r *types.QueueRetry) error {
	if v := r.MaxCooldownSeconds; v != nil && (*v < 0 || *v > maxCooldownSeconds) {
		return errf("retry.max_cooldown_seconds must be in [0, %d]", maxCooldownSeconds)
	}
	if v := r.MaxRetryAfterRetries; v != nil && (*v < 1 || *v > maxRetryAfterRetries) {
		return errf("retry.max_retry_after_retries must be in [1, %d]", maxRetryAfterRetries)
	}
	return nil
}

func validateUpsert(u store.QueueUpsert) error {
	if err := validQueueName(u.Name); err != nil {
		return err
	}
	rl := u.RateLimits
	if rl.MaxDispatchesPerHour != 0 && rl.MinDispatchesPerSecond != 0 {
		return errf("rate_limits.min_dispatches_per_second cannot be set on a queue that uses max_dispatches_per_hour; use min_dispatches_per_hour")
	}
	if rl.MaxDispatchesPerHour == 0 && rl.MinDispatchesPerHour != 0 {
		return errf("rate_limits.min_dispatches_per_hour can only be set on a queue that uses max_dispatches_per_hour; use min_dispatches_per_second")
	}
	if rl.MinDispatchesPerHour < 0 || rl.MinDispatchesPerHour > maxDispatchesPerHour {
		return errf("rate_limits.min_dispatches_per_hour must be in [1, %d]", maxDispatchesPerHour)
	}
	if rl.MinDispatchesPerSecond < 0 || rl.MinDispatchesPerSecond > 10000 {
		return errf("rate_limits.min_dispatches_per_second must be in (0, 10000]")
	}
	if rl.OverrideDuration < 0 || rl.OverrideDuration > maxOverrideSeconds*time.Second {
		return errf("rate_limits.override_duration_seconds must be in [1, %d]", maxOverrideSeconds)
	}
	if u.Retry.MaxCooldown < 0 || u.Retry.MaxCooldown > maxCooldownSeconds*time.Second {
		return errf("retry.max_cooldown_seconds must be in [0, %d]", maxCooldownSeconds)
	}
	if u.Retry.MaxRetryAfterRetries < 1 || u.Retry.MaxRetryAfterRetries > maxRetryAfterRetries {
		return errf("retry.max_retry_after_retries must be in [1, %d]", maxRetryAfterRetries)
	}
	if rl.MaxDispatchesPerHour != 0 {
		if rl.MaxDispatchesPerHour < 1 || rl.MaxDispatchesPerHour > maxDispatchesPerHour {
			return errf("rate_limits.max_dispatches_per_hour must be in [1, %d]", maxDispatchesPerHour)
		}
		if rl.MaxBurstSize != 0 {
			return errf("rate_limits.max_burst_size cannot be set on a queue that uses max_dispatches_per_hour")
		}
	}
	if rl.MaxDispatchesPerSecond <= 0 || rl.MaxDispatchesPerSecond > 10000 {
		return errf("rate_limits.max_dispatches_per_second must be in (0, 10000]")
	}
	if rl.MaxBurstSize < 0 || rl.MaxBurstSize > 10000 {
		return errf("rate_limits.max_burst_size must be in [0, 10000] (0 = auto)")
	}
	if rl.MaxConcurrentDispatches < 1 || rl.MaxConcurrentDispatches > 10000 {
		return errf("rate_limits.max_concurrent_dispatches must be in [1, 10000]")
	}
	if err := validateRetryConfig(u.Retry); err != nil {
		return err
	}
	if u.Target.BaseURL != "" {
		bu, err := url.Parse(u.Target.BaseURL)
		if err != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
			return errf("target.base_url must be an absolute http(s) URL")
		}
	}
	if u.Target.Method != "" && !allowedMethods[u.Target.Method] {
		return errf("target.method %q not allowed", u.Target.Method)
	}
	if err := validateHeaders(u.Target.HeaderOverrides, 16<<10); err != nil {
		return err
	}
	if u.DeadLetterQueue != "" {
		if err := validQueueName(u.DeadLetterQueue); err != nil {
			return errf("dead_letter_queue: %v", err)
		}
		if u.DeadLetterQueue == u.Name {
			return errf("dead_letter_queue cannot be the queue itself")
		}
	}
	return nil
}

func queuePatchToStore(p types.QueuePatch, now time.Time) (store.QueuePatch, error) {
	var sp store.QueuePatch
	if p.State != nil {
		st := store.QueueState(*p.State)
		if st != store.QueueRunning && st != store.QueuePaused && st != store.QueueDisabled {
			return sp, errf("state must be running, paused, or disabled")
		}
		sp.State = &st
	}
	if p.RateLimits != nil {
		if err := checkRateLimitsRequest(p.RateLimits); err != nil {
			return sp, err
		}
		sp.MaxDispatchesPerSecond = p.RateLimits.MaxDispatchesPerSecond
		sp.MaxDispatchesPerHour = p.RateLimits.MaxDispatchesPerHour
		sp.MaxBurstSize = p.RateLimits.MaxBurstSize
		sp.MaxConcurrentDispatches = p.RateLimits.MaxConcurrentDispatches
		sp.MinDispatchesPerHour = p.RateLimits.MinDispatchesPerHour
		sp.MinDispatchesPerSecond = p.RateLimits.MinDispatchesPerSecond
		if p.RateLimits.OverrideDurationSeconds != nil {
			d := secondsToDuration(*p.RateLimits.OverrideDurationSeconds)
			sp.OverrideDuration = &d
		}
	}
	if p.Retry != nil {
		if err := checkQueueRetryRequest(p.Retry); err != nil {
			return sp, err
		}
		if p.Retry.MaxCooldownSeconds != nil {
			d := secondsToDuration(*p.Retry.MaxCooldownSeconds)
			sp.RetryMaxCooldown = &d
		}
		if p.Retry.RetryAfterCountsAsAttempt != nil {
			uncounted := !*p.Retry.RetryAfterCountsAsAttempt
			sp.RetryAfterUncounted = &uncounted
		}
		sp.RetryMaxRetryAfterRetries = p.Retry.MaxRetryAfterRetries
		sp.RetryMaxAttempts = p.Retry.MaxAttempts
		if p.Retry.MaxRetryDurationSeconds != nil {
			d := secondsToDuration(*p.Retry.MaxRetryDurationSeconds)
			sp.RetryMaxRetryDuration = &d
		}
		if p.Retry.MinBackoffSeconds != nil {
			d := secondsToDuration(*p.Retry.MinBackoffSeconds)
			sp.RetryMinBackoff = &d
		}
		if p.Retry.MaxBackoffSeconds != nil {
			d := secondsToDuration(*p.Retry.MaxBackoffSeconds)
			sp.RetryMaxBackoff = &d
		}
		sp.RetryMaxDoublings = p.Retry.MaxDoublings
	}
	if p.Target != nil {
		sp.TargetBaseURL = p.Target.BaseURL
		if p.Target.Method != nil {
			m := strings.ToUpper(*p.Target.Method)
			sp.TargetMethod = &m
		}
		sp.TargetHeaderOverrides = p.Target.Headers
		sp.SigningSecret = p.Target.SigningSecret
	}
	sp.DeadLetterQueue = p.DeadLetterQueue
	if p.RateLimitOverride.Present {
		if p.RateLimitOverride.Value == nil {
			sp.ClearRateOverride = true
		} else {
			o, err := rateOverrideFromDTO(*p.RateLimitOverride.Value, now)
			if err != nil {
				return sp, err
			}
			sp.RateOverride = &o
			sp.ValidateOverride = validateOverrideMode
		}
	}
	return sp, nil
}

// rateOverrideFromDTO checks a rate_limit_override on its own; whether its
// unit matches the queue is checked against the merged config
// (validateOverrideMode).
func rateOverrideFromDTO(d types.RateLimitOverride, now time.Time) (store.RateOverride, error) {
	o := store.RateOverride{Source: store.OverrideSourceAPI}
	switch {
	case d.MaxDispatchesPerHour != nil && d.MaxDispatchesPerSecond != nil:
		return o, errf("rate_limit_override: give max_dispatches_per_hour or max_dispatches_per_second, not both")
	case d.MaxDispatchesPerHour != nil:
		if d.MaxBurstSize != nil {
			return o, errf("rate_limit_override.max_burst_size cannot be combined with max_dispatches_per_hour")
		}
		n := *d.MaxDispatchesPerHour
		if n < 1 || n > maxDispatchesPerHour {
			return o, errf("rate_limit_override.max_dispatches_per_hour must be in [1, %d]", maxDispatchesPerHour)
		}
		o.MaxDispatchesPerHour = n
		o.MaxDispatchesPerSecond = float64(n) / 3600
	case d.MaxDispatchesPerSecond != nil:
		r := *d.MaxDispatchesPerSecond
		if !(r > 0 && r <= 10000) {
			return o, errf("rate_limit_override.max_dispatches_per_second must be in (0, 10000]")
		}
		o.MaxDispatchesPerSecond = r
		if d.MaxBurstSize != nil {
			if *d.MaxBurstSize < 0 || *d.MaxBurstSize > 10000 {
				return o, errf("rate_limit_override.max_burst_size must be in [0, 10000] (0 = auto)")
			}
			o.MaxBurstSize = *d.MaxBurstSize
		}
	default:
		return o, errf("rate_limit_override needs max_dispatches_per_hour or max_dispatches_per_second (or null to clear it)")
	}
	switch {
	case d.ExpiresInSeconds != nil && d.ExpiresAt != nil:
		return o, errf("rate_limit_override: give expires_in_seconds or expires_at, not both")
	case d.ExpiresInSeconds != nil:
		if s := *d.ExpiresInSeconds; s < 1 || s > maxOverrideSeconds {
			return o, errf("rate_limit_override.expires_in_seconds must be in [1, %d]", maxOverrideSeconds)
		}
		o.ExpiresAt = now.Add(secondsToDuration(*d.ExpiresInSeconds)).UTC()
	case d.ExpiresAt != nil:
		if !d.ExpiresAt.After(now) {
			return o, errf("rate_limit_override.expires_at must be in the future")
		}
		if d.ExpiresAt.After(now.Add(maxOverrideSeconds * time.Second)) {
			return o, errf("rate_limit_override.expires_at must be at most %d seconds ahead", maxOverrideSeconds)
		}
		o.ExpiresAt = d.ExpiresAt.UTC()
	default:
		return o, errf("rate_limit_override needs expires_in_seconds or expires_at")
	}
	return o, nil
}

// validateOverrideMode requires the override in the queue's unit (after the
// same PATCH's rate_limits changes).
func validateOverrideMode(u store.QueueUpsert, o store.RateOverride) error {
	hourlyQueue := u.RateLimits.MaxDispatchesPerHour > 0
	switch {
	case hourlyQueue && o.MaxDispatchesPerHour == 0:
		return errf("this queue uses max_dispatches_per_hour; give rate_limit_override.max_dispatches_per_hour")
	case !hourlyQueue && o.MaxDispatchesPerHour > 0:
		return errf("this queue uses max_dispatches_per_second; give rate_limit_override.max_dispatches_per_second")
	}
	return nil
}

func queueToResponse(q store.Queue, now time.Time) types.QueueResponse {
	var minPerHour *int
	if q.RateLimits.MaxDispatchesPerHour > 0 {
		n := q.RateLimits.MinDispatchesPerHour
		if n == 0 {
			n = 1
		}
		minPerHour = &n
	}
	eff := q.EffectiveRateLimits(now)
	resp := types.QueueResponse{
		Name:  q.Name,
		State: string(q.State),
		RateLimits: types.RateLimitsResponse{
			MaxDispatchesPerSecond:  q.RateLimits.MaxDispatchesPerSecond,
			MaxDispatchesPerHour:    perHourOrNil(q.RateLimits.MaxDispatchesPerHour),
			MaxBurstSize:            q.RateLimits.EffectiveBurst(),
			MaxConcurrentDispatches: q.RateLimits.MaxConcurrentDispatches,
			MinDispatchesPerSecond:  q.RateLimits.FloorPerSecond(),
			MinDispatchesPerHour:    minPerHour,
			OverrideDurationSeconds: durationToSeconds(q.RateLimits.ResolvedOverrideDuration()),
		},
		EffectiveRateLimits: types.EffectiveRateLimits{
			MaxDispatchesPerSecond:  eff.MaxDispatchesPerSecond,
			MaxDispatchesPerHour:    perHourOrNil(eff.MaxDispatchesPerHour),
			MaxBurstSize:            eff.EffectiveBurst(),
			MaxConcurrentDispatches: eff.MaxConcurrentDispatches,
		},
		Retry: types.RetryResponse{
			MaxAttempts:               q.Retry.MaxAttempts,
			MaxRetryDurationSeconds:   durationToSeconds(q.Retry.MaxRetryDuration),
			MinBackoffSeconds:         durationToSeconds(q.Retry.MinBackoff),
			MaxBackoffSeconds:         durationToSeconds(q.Retry.MaxBackoff),
			MaxDoublings:              q.Retry.MaxDoublings,
			MaxCooldownSeconds:        durationToSeconds(q.Retry.MaxCooldown),
			RetryAfterCountsAsAttempt: !q.Retry.RetryAfterUncounted,
			MaxRetryAfterRetries:      q.Retry.ResolvedMaxRetryAfterRetries(),
		},
		Target: types.TargetResponse{
			BaseURL:          q.Target.BaseURL,
			Method:           q.Target.Method,
			Headers:          q.Target.HeaderOverrides,
			HasSigningSecret: q.Target.SigningSecret != "",
		},
		DeadLetterQueue: q.DeadLetterQueue,
		PurgedAt:        q.PurgedAt,
		CreatedAt:       q.CreatedAt,
		UpdatedAt:       q.UpdatedAt,
		TaskCount:       q.TaskCount,
	}
	if o := q.ActiveOverride(now); o != nil {
		ov := types.RateLimitOverrideResponse{
			MaxDispatchesPerSecond: o.MaxDispatchesPerSecond,
			MaxDispatchesPerHour:   perHourOrNil(o.MaxDispatchesPerHour),
			MaxBurstSize:           eff.EffectiveBurst(),
			ExpiresAt:              o.ExpiresAt,
			Source:                 o.Source,
		}
		resp.RateLimitOverride = &ov
	}
	th := q.Throttle
	if q.CoolingDown(now) {
		until := *th.CooldownUntil
		resp.CooldownUntil = &until
	}
	if th.CooldownUntil != nil && th.CooldownStartedAt != nil {
		resp.LastCooldown = &types.Cooldown{
			Status: th.CooldownStatus, TaskID: th.CooldownTaskID,
			StartedAt: *th.CooldownStartedAt, Until: *th.CooldownUntil,
		}
	}
	return resp
}

func retryOverrideFromDTO(r *types.Retry) (*store.RetryOverride, error) {
	if r == nil {
		return nil, nil
	}
	ro := &store.RetryOverride{MaxAttempts: r.MaxAttempts, MaxDoublings: r.MaxDoublings}
	if r.MaxRetryDurationSeconds != nil {
		d := secondsToDuration(*r.MaxRetryDurationSeconds)
		ro.MaxRetryDuration = &d
	}
	if r.MinBackoffSeconds != nil {
		d := secondsToDuration(*r.MinBackoffSeconds)
		ro.MinBackoff = &d
	}
	if r.MaxBackoffSeconds != nil {
		d := secondsToDuration(*r.MaxBackoffSeconds)
		ro.MaxBackoff = &d
	}
	// Validate the override against defaults merged, so obviously bad
	// values are rejected at create time.
	merged := ro.Merge(store.DefaultRetryConfig())
	if err := validateRetryConfig(merged); err != nil {
		return nil, err
	}
	return ro, nil
}

func retryOverrideToDTO(ro *store.RetryOverride) *types.Retry {
	if ro == nil {
		return nil
	}
	out := &types.Retry{MaxAttempts: ro.MaxAttempts, MaxDoublings: ro.MaxDoublings}
	if ro.MaxRetryDuration != nil {
		s := durationToSeconds(*ro.MaxRetryDuration)
		out.MaxRetryDurationSeconds = &s
	}
	if ro.MinBackoff != nil {
		s := durationToSeconds(*ro.MinBackoff)
		out.MinBackoffSeconds = &s
	}
	if ro.MaxBackoff != nil {
		s := durationToSeconds(*ro.MaxBackoff)
		out.MaxBackoffSeconds = &s
	}
	return out
}

// taskCreateToNewTask validates and converts a create request. hasBaseURL
// reports whether the queue currently has a target base_url for relative paths.
func taskCreateToNewTask(queue string, dto types.TaskCreate, limits config.Limits, hasBaseURL bool, now time.Time) (store.NewTask, error) {
	t := store.NewTask{Queue: queue}

	if dto.TaskID != "" {
		if err := validTaskID(dto.TaskID); err != nil {
			return t, err
		}
		t.ID = dto.TaskID
	}

	switch {
	case dto.URL != "" && dto.Path != "":
		return t, errf("provide url or path, not both")
	case dto.URL != "":
		u, err := url.Parse(dto.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return t, errf("url must be an absolute http(s) URL")
		}
		if len(dto.URL) > 2083 {
			return t, errf("url exceeds 2083 characters")
		}
		t.URL = dto.URL
	case dto.Path != "":
		if !strings.HasPrefix(dto.Path, "/") {
			return t, errf("path must start with /")
		}
		if !hasBaseURL {
			return t, fmt.Errorf("task uses a relative path but queue %q has no target.base_url: %w", queue, store.ErrFailedPrecondition)
		}
		t.URL = dto.Path
	default:
		return t, errf("url or path is required")
	}

	t.Method = strings.ToUpper(dto.Method)
	if t.Method == "" {
		t.Method = "POST"
	}
	if !allowedMethods[t.Method] {
		return t, errf("method %q not allowed", dto.Method)
	}

	if err := validateHeaders(dto.Headers, limits.MaxHeadersBytes); err != nil {
		return t, err
	}
	t.Headers = dto.Headers

	if dto.BodyBase64 != "" && dto.JSONBody != nil {
		return t, errf("provide body_base64 or json_body, not both")
	}
	if dto.BodyBase64 != "" {
		b, err := base64.StdEncoding.DecodeString(dto.BodyBase64)
		if err != nil {
			return t, errf("body_base64 is not valid base64")
		}
		t.Body = b
	} else if dto.JSONBody != nil {
		b, err := json.Marshal(dto.JSONBody)
		if err != nil {
			return t, errf("json_body is not serializable")
		}
		t.Body = b
		if t.Headers == nil {
			t.Headers = map[string]string{}
		}
		if _, ok := headerGet(t.Headers, "Content-Type"); !ok {
			t.Headers["Content-Type"] = "application/json"
		}
	}
	if len(t.Body) > 0 && !bodyMethods[t.Method] {
		return t, errf("method %s does not allow a request body", t.Method)
	}
	if int64(len(t.Body)) > limits.MaxBodyBytes {
		return t, errf("body exceeds %d bytes", limits.MaxBodyBytes)
	}

	if dto.ScheduleTime != nil && dto.DelaySeconds != nil {
		return t, errf("provide schedule_time or delay_seconds, not both")
	}
	switch {
	case dto.ScheduleTime != nil:
		t.ScheduleTime = dto.ScheduleTime.UTC()
	case dto.DelaySeconds != nil:
		if *dto.DelaySeconds < 0 {
			return t, errf("delay_seconds must be >= 0")
		}
		// Hard ceiling even when max_schedule_ahead is unlimited: far-future
		// times overflow the stores' millisecond/microsecond timestamps.
		if *dto.DelaySeconds > maxDelaySeconds {
			return t, errf("delay_seconds must be <= %.0f", float64(maxDelaySeconds))
		}
		t.ScheduleTime = now.Add(secondsToDuration(*dto.DelaySeconds))
	default:
		t.ScheduleTime = now
	}
	if limits.MaxScheduleAhead > 0 && t.ScheduleTime.After(now.Add(limits.MaxScheduleAhead)) {
		return t, errf("schedule_time is more than %s ahead", limits.MaxScheduleAhead)
	}

	if dto.ExpiresAt != nil && dto.ExpireAfterSeconds != nil {
		return t, errf("provide expires_at or expire_after_seconds, not both")
	}
	var expiresAt time.Time
	switch {
	case dto.ExpiresAt != nil:
		expiresAt = dto.ExpiresAt.UTC()
		if !expiresAt.After(now) {
			return t, errf("expires_at must be in the future")
		}
	case dto.ExpireAfterSeconds != nil:
		if s := *dto.ExpireAfterSeconds; !(s > 0) || s > maxDelaySeconds {
			return t, errf("expire_after_seconds must be in (0, %.0f]", float64(maxDelaySeconds))
		}
		expiresAt = now.Add(secondsToDuration(*dto.ExpireAfterSeconds))
	}
	if !expiresAt.IsZero() {
		if !expiresAt.After(t.ScheduleTime) {
			return t, errf("expires_at must be after the task's scheduled time (%s)", t.ScheduleTime.Format(time.RFC3339Nano))
		}
		if expiresAt.After(now.Add(maxDelaySeconds * time.Second)) {
			return t, errf("expires_at must be at most %.0f seconds ahead", float64(maxDelaySeconds))
		}
		t.ExpiresAt = &expiresAt
	}

	if dto.DispatchDeadlineSecond != nil {
		d := secondsToDuration(*dto.DispatchDeadlineSecond)
		if d < 15*time.Second || d > 30*time.Minute {
			return t, errf("dispatch_deadline_seconds must be in [15, 1800]")
		}
		t.DispatchDeadline = d
	}

	ro, err := retryOverrideFromDTO(dto.Retry)
	if err != nil {
		return t, err
	}
	t.RetryOverride = ro
	return t, nil
}

func headerGet(h map[string]string, name string) (string, bool) {
	for k, v := range h {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return "", false
}

func taskToResponse(t store.Task) types.TaskResponse {
	state := string(t.State)
	if t.State == store.TaskLeased {
		state = "running"
	}
	resp := types.TaskResponse{
		ID: t.ID, Queue: t.Queue, State: state,
		URL: t.URL, Method: t.Method, Headers: t.Headers,
		ScheduleTime: t.ScheduleTime, CreatedAt: t.CreatedAt,
		DispatchDeadlineSeconds: durationToSeconds(t.DispatchDeadline),
		Retry:                   retryOverrideToDTO(t.RetryOverride),
		DispatchCount:           t.DispatchCount, ResponseCount: t.ResponseCount,
		FirstAttemptAt: t.FirstAttemptAt, FinishedAt: t.FinishedAt,
		ExpiresAt: t.ExpiresAt, RetryAfterRetries: t.RetryAfterRetries,
	}
	if len(t.Body) > 0 {
		resp.BodyBase64 = base64.StdEncoding.EncodeToString(t.Body)
	}
	if t.LastAttemptAt != nil {
		resp.LastAttempt = &types.LastAttempt{At: *t.LastAttemptAt, Status: t.LastStatus, Error: t.LastError}
	}
	return resp
}

func perHourOrNil(n int) *int {
	if n == 0 {
		return nil
	}
	return &n
}
