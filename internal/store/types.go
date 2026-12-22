package store

import (
	"math"
	"time"
)

type QueueState string

const (
	QueueRunning  QueueState = "running"
	QueuePaused   QueueState = "paused"
	QueueDisabled QueueState = "disabled"
)

type TaskState string

const (
	TaskPending   TaskState = "pending"
	TaskLeased    TaskState = "leased"
	TaskSucceeded TaskState = "succeeded"
	TaskFailed    TaskState = "failed"
	// TaskDeleted rows are invisible through the API; they persist only as
	// dedup tombstones until retention cleanup removes them.
	TaskDeleted TaskState = "deleted"
	// TaskExpired is a task that was never delivered (or never redelivered)
	// before its expires_at. The stores keep it as a failed row with
	// end_reason 'expired' (so retention and the state CHECK constraint need
	// no change) and report it with this state.
	TaskExpired TaskState = "expired"
)

// EndReasonExpired is the tasks.end_reason of an expired task.
const EndReasonExpired = "expired"

// RateLimits mirrors GCP Cloud Tasks queue rate limits, plus an hourly mode.
type RateLimits struct {
	// MaxDispatchesPerSecond is the token-bucket rate the scheduler uses. In
	// hourly mode it is derived: MaxDispatchesPerHour / 3600.
	MaxDispatchesPerSecond float64
	// MaxDispatchesPerHour > 0 puts the queue in hourly mode; 0 = per-second
	// mode. Hourly mode keeps MaxBurstSize at 0 (auto): up to 3600/hour that
	// is a burst of 1, so the queue never exceeds this many in any rolling
	// hour; above it, ceil(rate) dispatches can start together after idling.
	MaxDispatchesPerHour    int
	MaxBurstSize            int // 0 = auto: clamp(ceil(rate), 1, 500)
	MaxConcurrentDispatches int

	// MinDispatchesPerHour / MinDispatchesPerSecond are the floor a
	// Pushq-Rate-Factor response header can push the rate down to. Only the
	// one matching the queue's mode is used; 0 = default (1 per hour).
	MinDispatchesPerHour   int
	MinDispatchesPerSecond float64
	// OverrideDuration is how long a header-triggered rate override lasts;
	// 0 = default (DefaultOverrideDuration).
	OverrideDuration time.Duration
}

// DefaultOverrideDuration is how long a Pushq-Rate-Factor override lasts when
// rate_limits.override_duration_seconds is not set.
const DefaultOverrideDuration = 6 * time.Hour

// DefaultFloorPerSecond is the rate floor when none is set: one per hour.
const DefaultFloorPerSecond = 1.0 / 3600

// SetPerHour switches r to hourly mode: the per-second rate is derived and
// burst goes back to auto. A per-second floor no longer applies and is dropped.
func (r *RateLimits) SetPerHour(n int) {
	r.MaxDispatchesPerHour = n
	r.MaxDispatchesPerSecond = float64(n) / 3600
	r.MaxBurstSize = 0
	r.MinDispatchesPerSecond = 0
}

// SetPerSecond switches r to per-second mode, dropping an hourly floor.
func (r *RateLimits) SetPerSecond(rate float64) {
	r.MaxDispatchesPerSecond = rate
	r.MaxDispatchesPerHour = 0
	r.MinDispatchesPerHour = 0
}

// FloorPerSecond is the lowest rate a rate factor may set, per second.
func (r RateLimits) FloorPerSecond() float64 {
	if r.MaxDispatchesPerHour > 0 {
		if r.MinDispatchesPerHour > 0 {
			return float64(r.MinDispatchesPerHour) / 3600
		}
		return DefaultFloorPerSecond
	}
	if r.MinDispatchesPerSecond > 0 {
		return r.MinDispatchesPerSecond
	}
	return DefaultFloorPerSecond
}

// ResolvedOverrideDuration resolves OverrideDuration=0 to the default.
func (r RateLimits) ResolvedOverrideDuration() time.Duration {
	if r.OverrideDuration > 0 {
		return r.OverrideDuration
	}
	return DefaultOverrideDuration
}

// RetryConfig mirrors GCP Cloud Tasks retry semantics.
type RetryConfig struct {
	MaxAttempts      int           // includes the first attempt; -1 = unlimited
	MaxRetryDuration time.Duration // measured from the first attempt; 0 = unlimited
	MinBackoff       time.Duration
	MaxBackoff       time.Duration
	MaxDoublings     int

	// Retry-After handling (429/503 responses carrying a Retry-After header).
	// MaxCooldown caps how long such a response stops the queue.
	MaxCooldown time.Duration
	// RetryAfterUncounted: such a response does not count as an attempt
	// (false = it counts, the default).
	RetryAfterUncounted bool
	// MaxRetryAfterRetries caps uncounted Retry-After retries per task;
	// past it the task fails. <= 0 = DefaultMaxRetryAfterRetries.
	MaxRetryAfterRetries int
}

// DefaultMaxCooldown is the Retry-After cooldown cap when none is set.
const DefaultMaxCooldown = 30 * time.Second

// DefaultMaxRetryAfterRetries caps uncounted Retry-After retries per task.
const DefaultMaxRetryAfterRetries = 100

// ResolvedMaxRetryAfterRetries resolves MaxRetryAfterRetries <= 0 to the default.
func (rc RetryConfig) ResolvedMaxRetryAfterRetries() int {
	if rc.MaxRetryAfterRetries > 0 {
		return rc.MaxRetryAfterRetries
	}
	return DefaultMaxRetryAfterRetries
}

// RetryOverride is a per-task partial override of the queue RetryConfig.
type RetryOverride struct {
	MaxAttempts      *int           `json:"max_attempts,omitempty"`
	MaxRetryDuration *time.Duration `json:"max_retry_duration_ms,omitempty"`
	MinBackoff       *time.Duration `json:"min_backoff_ms,omitempty"`
	MaxBackoff       *time.Duration `json:"max_backoff_ms,omitempty"`
	MaxDoublings     *int           `json:"max_doublings,omitempty"`
}

// Merge applies the override on top of a queue RetryConfig.
func (o *RetryOverride) Merge(base RetryConfig) RetryConfig {
	if o == nil {
		return base
	}
	out := base
	if o.MaxAttempts != nil {
		out.MaxAttempts = *o.MaxAttempts
	}
	if o.MaxRetryDuration != nil {
		out.MaxRetryDuration = *o.MaxRetryDuration
	}
	if o.MinBackoff != nil {
		out.MinBackoff = *o.MinBackoff
	}
	if o.MaxBackoff != nil {
		out.MaxBackoff = *o.MaxBackoff
	}
	if o.MaxDoublings != nil {
		out.MaxDoublings = *o.MaxDoublings
	}
	return out
}

// HTTPTarget is queue-level routing/override config applied at dispatch time.
type HTTPTarget struct {
	BaseURL         string            // resolves relative task paths; "" = tasks must use absolute URLs
	Method          string            // "" = no override
	HeaderOverrides map[string]string // merged over task headers; queue wins
	SigningSecret   string            // Standard Webhooks secret ("whsec_..."); "" = unsigned
}

// DefaultRateLimits / DefaultRetryConfig mirror GCP Cloud Tasks queue defaults.
func DefaultRateLimits() RateLimits {
	return RateLimits{MaxDispatchesPerSecond: 500, MaxBurstSize: 0, MaxConcurrentDispatches: 1000}
}

func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxAttempts:          100,
		MaxRetryDuration:     0,
		MinBackoff:           100 * time.Millisecond,
		MaxBackoff:           time.Hour,
		MaxDoublings:         16,
		MaxCooldown:          DefaultMaxCooldown,
		MaxRetryAfterRetries: DefaultMaxRetryAfterRetries,
	}
}

// EffectiveBurst resolves MaxBurstSize=0 (auto) the way GCP derives it.
func (r RateLimits) EffectiveBurst() int {
	if r.MaxBurstSize > 0 {
		return r.MaxBurstSize
	}
	b := int(r.MaxDispatchesPerSecond)
	if float64(b) < r.MaxDispatchesPerSecond {
		b++
	}
	if b < 1 {
		b = 1
	}
	if b > 500 {
		b = 500
	}
	return b
}

type Queue struct {
	ID              int64
	Name            string
	State           QueueState
	RateLimits      RateLimits
	Retry           RetryConfig
	Target          HTTPTarget
	DeadLetterQueue string
	PurgedAt        *time.Time
	ConfigVersion   int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
	// TaskCount is the number of unfinished tasks (pending, scheduled or
	// running), set only by ListQueues with TaskCounts.
	TaskCount *int64
	// Throttle is runtime state set by the target's responses (and the rate
	// override API), not configuration: upserts never change it.
	Throttle QueueThrottle
}

// Rate override sources.
const (
	OverrideSourceAPI      = "api"
	OverrideSourceResponse = "response"
)

// RateOverride temporarily replaces a queue's rate (and burst) until
// ExpiresAt. Concurrency always comes from the base rate limits.
type RateOverride struct {
	// MaxDispatchesPerHour > 0 = hourly mode (per-second rate derived,
	// burst auto); otherwise MaxDispatchesPerSecond and MaxBurstSize apply.
	MaxDispatchesPerSecond float64
	MaxDispatchesPerHour   int
	MaxBurstSize           int // 0 = auto
	ExpiresAt              time.Time
	Source                 string // OverrideSourceAPI | OverrideSourceResponse
}

// QueueThrottle is a queue's Retry-After cooldown and rate override state.
type QueueThrottle struct {
	// CooldownUntil: no new deliveries start before it (nil = never set).
	// It may lie in the past: a cooldown that ran out, or one :resume ended
	// (resume sets it to the resume time).
	CooldownUntil *time.Time
	// The response that set the current/last cooldown end.
	CooldownStartedAt *time.Time
	CooldownStatus    int
	CooldownTaskID    string

	RateOverride *RateOverride // may have expired; see ActiveOverride

	// FactorAppliedAt / FactorWindowUntil implement "one rate factor per
	// cooldown": see ApplyThrottle.
	FactorAppliedAt   *time.Time
	FactorWindowUntil *time.Time
}

// CoolingDown reports whether the queue is in a Retry-After cooldown at now.
func (q Queue) CoolingDown(now time.Time) bool {
	return q.Throttle.CooldownUntil != nil && q.Throttle.CooldownUntil.After(now)
}

// ActiveOverride returns the rate override in force at now, or nil.
func (q Queue) ActiveOverride(now time.Time) *RateOverride {
	o := q.Throttle.RateOverride
	if o == nil || !o.ExpiresAt.After(now) {
		return nil
	}
	return o
}

// EffectiveRateLimits is the rate limits in force at now: the active
// override's rate and burst over the base config.
func (q Queue) EffectiveRateLimits(now time.Time) RateLimits {
	r := q.RateLimits
	if o := q.ActiveOverride(now); o != nil {
		r = o.apply(r)
	}
	return r
}

func (o RateOverride) apply(r RateLimits) RateLimits {
	if o.MaxDispatchesPerHour > 0 {
		r.MaxDispatchesPerHour = o.MaxDispatchesPerHour
		r.MaxDispatchesPerSecond = float64(o.MaxDispatchesPerHour) / 3600
		r.MaxBurstSize = 0
	} else {
		r.MaxDispatchesPerHour = 0
		r.MaxDispatchesPerSecond = o.MaxDispatchesPerSecond
		r.MaxBurstSize = o.MaxBurstSize
	}
	return r
}

// ScaleRate multiplies the rate in force (eff) by factor (0 < factor < 1),
// never below base's floor and never above eff itself. A custom burst is
// scaled too (to at least 1); an auto burst stays auto.
func ScaleRate(eff, base RateLimits, factor float64) RateOverride {
	floor := base.FloorPerSecond()
	if eff.MaxDispatchesPerHour > 0 {
		floorH := int(math.Ceil(floor*3600 - 1e-9))
		if floorH < 1 {
			floorH = 1
		}
		n := int(math.Floor(float64(eff.MaxDispatchesPerHour) * factor))
		if n < floorH {
			n = floorH
		}
		if n > eff.MaxDispatchesPerHour {
			n = eff.MaxDispatchesPerHour
		}
		return RateOverride{MaxDispatchesPerHour: n, MaxDispatchesPerSecond: float64(n) / 3600}
	}
	rate := eff.MaxDispatchesPerSecond * factor
	if rate < floor {
		rate = floor
	}
	if rate > eff.MaxDispatchesPerSecond {
		rate = eff.MaxDispatchesPerSecond
	}
	burst := 0
	if eff.MaxBurstSize > 0 {
		burst = int(math.Floor(float64(eff.MaxBurstSize) * factor))
		if burst < 1 {
			burst = 1
		}
	}
	return RateOverride{MaxDispatchesPerSecond: rate, MaxBurstSize: burst}
}

// ThrottleInput is one 429/503 response's effect on its queue.
type ThrottleInput struct {
	Now          time.Time
	DispatchedAt time.Time // when the delivery that got the response started
	// CooldownUntil is now + min(Retry-After, max_cooldown); zero = no
	// cooldown (no Retry-After, or a zero cap).
	CooldownUntil time.Time
	Status        int
	TaskID        string
	Factor        float64 // Pushq-Rate-Factor; 0 = none
}

// ApplyThrottle merges one response into a queue's throttle state and
// reports whether anything changed. Both stores run it inside a transaction
// that holds the queue row.
//
//   - A cooldown only ever extends: the later of the current and new end.
//   - A rate factor multiplies the rate in force (ScaleRate) and sets the
//     override to expire override_duration from now (never earlier than an
//     override already running). At most one factor applies per cooldown:
//     a factor is ignored while the cooldown started by the last applied
//     factor is still running, and when the delivery that carried it had
//     already started before the last factor was applied (requests that
//     were in flight together count once).
func ApplyThrottle(q Queue, in ThrottleInput) (QueueThrottle, bool) {
	th := q.Throttle
	changed := false
	if !in.CooldownUntil.IsZero() && in.CooldownUntil.After(in.Now) &&
		(th.CooldownUntil == nil || in.CooldownUntil.After(*th.CooldownUntil)) {
		until, started := in.CooldownUntil, in.Now
		th.CooldownUntil, th.CooldownStartedAt = &until, &started
		th.CooldownStatus, th.CooldownTaskID = in.Status, in.TaskID
		changed = true
	}
	if in.Factor > 0 && in.Factor < 1 {
		inWindow := th.FactorWindowUntil != nil && th.FactorWindowUntil.After(in.Now)
		startedBefore := th.FactorAppliedAt != nil && in.DispatchedAt.Before(*th.FactorAppliedAt)
		if !inWindow && !startedBefore {
			o := ScaleRate(q.EffectiveRateLimits(in.Now), q.RateLimits, in.Factor)
			o.Source = OverrideSourceResponse
			o.ExpiresAt = in.Now.Add(q.RateLimits.ResolvedOverrideDuration())
			if cur := q.ActiveOverride(in.Now); cur != nil && cur.ExpiresAt.After(o.ExpiresAt) {
				o.ExpiresAt = cur.ExpiresAt
			}
			th.RateOverride = &o
			applied := in.Now
			th.FactorAppliedAt = &applied
			th.FactorWindowUntil = nil
			if !in.CooldownUntil.IsZero() {
				w := in.CooldownUntil
				th.FactorWindowUntil = &w
			}
			changed = true
		}
	}
	return th, changed
}

// QueueUpsert is the full desired configuration for PUT semantics. State is
// intentionally absent: upserts never flip running/paused/disabled, so a
// config upsert on every enqueue cannot accidentally resume a paused queue.
type QueueUpsert struct {
	Name            string
	RateLimits      RateLimits
	Retry           RetryConfig
	Target          HTTPTarget
	KeepSecret      bool // true = leave stored signing secret untouched (secret omitted from request)
	DeadLetterQueue string
}

// QueuePatch applies only non-nil fields.
type QueuePatch struct {
	State                     *QueueState
	MaxDispatchesPerSecond    *float64
	MaxDispatchesPerHour      *int
	MaxBurstSize              *int
	MaxConcurrentDispatches   *int
	RetryMaxAttempts          *int
	RetryMaxRetryDuration     *time.Duration
	RetryMinBackoff           *time.Duration
	RetryMaxBackoff           *time.Duration
	RetryMaxDoublings         *int
	TargetBaseURL             *string
	TargetMethod              *string
	TargetHeaderOverrides     *map[string]string
	SigningSecret             *string
	DeadLetterQueue           *string
	MinDispatchesPerHour      *int
	MinDispatchesPerSecond    *float64
	OverrideDuration          *time.Duration
	RetryMaxCooldown          *time.Duration
	RetryAfterUncounted       *bool
	RetryMaxRetryAfterRetries *int

	// RateOverride sets the rate override; ClearRateOverride removes it.
	RateOverride      *RateOverride
	ClearRateOverride bool
	// ValidateOverride, when set, checks RateOverride against the merged
	// config (inside the transaction, like Validate).
	ValidateOverride func(QueueUpsert, RateOverride) error

	// Validate, when set, is called with the merged config inside the
	// transaction before anything is written; a non-nil error aborts the
	// patch and is returned as-is.
	Validate func(QueueUpsert) error
}

// ApplyRateLimits merges the patch's rate-limit fields into r. Setting
// MaxDispatchesPerHour switches the queue to hourly mode (burst back to
// auto); setting MaxDispatchesPerSecond switches it back to per-second mode.
// Callers reject a patch that sets both.
func (p QueuePatch) ApplyRateLimits(r *RateLimits) {
	if p.MaxDispatchesPerHour != nil {
		r.SetPerHour(*p.MaxDispatchesPerHour)
	}
	if p.MaxDispatchesPerSecond != nil {
		r.SetPerSecond(*p.MaxDispatchesPerSecond)
	}
	if p.MaxBurstSize != nil {
		r.MaxBurstSize = *p.MaxBurstSize
	}
	if p.MaxConcurrentDispatches != nil {
		r.MaxConcurrentDispatches = *p.MaxConcurrentDispatches
	}
	if p.MinDispatchesPerHour != nil {
		r.MinDispatchesPerHour = *p.MinDispatchesPerHour
	}
	if p.MinDispatchesPerSecond != nil {
		r.MinDispatchesPerSecond = *p.MinDispatchesPerSecond
	}
	if p.OverrideDuration != nil {
		r.OverrideDuration = *p.OverrideDuration
	}
}

// ApplyRetry merges the patch's retry fields into rc.
func (p QueuePatch) ApplyRetry(rc *RetryConfig) {
	if p.RetryMaxAttempts != nil {
		rc.MaxAttempts = *p.RetryMaxAttempts
	}
	if p.RetryMaxRetryDuration != nil {
		rc.MaxRetryDuration = *p.RetryMaxRetryDuration
	}
	if p.RetryMinBackoff != nil {
		rc.MinBackoff = *p.RetryMinBackoff
	}
	if p.RetryMaxBackoff != nil {
		rc.MaxBackoff = *p.RetryMaxBackoff
	}
	if p.RetryMaxDoublings != nil {
		rc.MaxDoublings = *p.RetryMaxDoublings
	}
	if p.RetryMaxCooldown != nil {
		rc.MaxCooldown = *p.RetryMaxCooldown
	}
	if p.RetryAfterUncounted != nil {
		rc.RetryAfterUncounted = *p.RetryAfterUncounted
	}
	if p.RetryMaxRetryAfterRetries != nil {
		rc.MaxRetryAfterRetries = *p.RetryMaxRetryAfterRetries
	}
}

type UpsertOutcome int

const (
	UpsertCreated UpsertOutcome = iota
	UpsertUpdated
	UpsertNoop
)

type Task struct {
	PK               int64
	QueueID          int64
	Queue            string // queue name (joined for convenience)
	ID               string
	State            TaskState
	URL              string // absolute URL or path starting with "/" (resolved at dispatch)
	Method           string
	Headers          map[string]string
	Body             []byte
	DispatchDeadline time.Duration
	RetryOverride    *RetryOverride
	ScheduleTime     time.Time
	CreatedAt        time.Time
	FirstAttemptAt   *time.Time
	FinishedAt       *time.Time
	DispatchCount    int
	ResponseCount    int
	LeaseToken       string
	LeaseExpiresAt   *time.Time
	LastAttemptAt    *time.Time
	LastStatus       int // 0 = none
	LastError        string
	ExpiresAt        *time.Time // nil = never expires
	// RetryAfterRetries counts Retry-After responses that did not count as
	// attempts (retry.retry_after_counts_as_attempt=false).
	RetryAfterRetries int
}

// Expired reports whether the task can no longer start a delivery at now.
func (t Task) Expired(now time.Time) bool {
	return t.ExpiresAt != nil && !t.ExpiresAt.After(now)
}

type NewTask struct {
	Queue            string
	ID               string // "" = server-generated
	URL              string
	Method           string
	Headers          map[string]string
	Body             []byte
	DispatchDeadline time.Duration
	RetryOverride    *RetryOverride
	ScheduleTime     time.Time
	ExpiresAt        *time.Time
}

type Attempt struct {
	ID             int64
	TaskPK         int64
	QueueID        int64
	Number         int
	DispatchTime   time.Time
	ResponseTime   *time.Time
	ResponseStatus int // 0 = no response
	ErrorKind      string
	ErrorSnippet   string
	Duration       time.Duration
	// Uncounted (an OutcomeRetry for a Retry-After response that does not
	// count as an attempt): FinishAttempt gives the attempt back
	// (dispatch_count - 1) and bumps retry_after_retries instead.
	Uncounted bool
}

// Attempt error kinds.
const (
	ErrKindTimeout   = "timeout"
	ErrKindConnect   = "connect"
	ErrKindDNS       = "dns"
	ErrKindTLS       = "tls"
	ErrKindNon2xx    = "non_2xx"
	ErrKindLeaseLost = "lease_lost"
	ErrKindConfig    = "config"
)

type View string

const (
	ViewBasic View = "basic" // omits headers and body
	ViewFull  View = "full"
)

type ListQueuesOpts struct {
	NamePrefix string
	// RootOnly skips namespaced names ("<ns>:name").
	RootOnly bool
	// State, when set, lists only queues in that run state.
	State     QueueState
	PageSize  int
	PageToken string
	// TaskCounts fills Queue.TaskCount.
	TaskCounts bool
}

// QueueStateCounts is how many queues are in each run state.
type QueueStateCounts struct {
	Running  int64
	Paused   int64
	Disabled int64
}

type ListTasksOpts struct {
	Queue     string
	State     TaskState // "" = all non-deleted
	IDPrefix  string
	View      View
	PageSize  int
	PageToken string
}

// ListFailedTasksOpts lists tasks that ended without succeeding, across
// queues, newest finish first.
type ListFailedTasksOpts struct {
	// QueuePrefix keeps queues whose stored name starts with it (the caller's
	// namespace plus any folder); "" means every queue.
	QueuePrefix string
	// RootOnly skips namespaced queue names (an app without a namespace).
	RootOnly bool
	// State is TaskFailed (ran out of attempts) or TaskExpired.
	State TaskState
	// Since and Until bound finished_at: Since <= finished_at < Until. Zero
	// means unbounded.
	Since, Until time.Time
	View         View
	PageSize     int // default 100, max 1000
	PageToken    string
}

type QueueStats struct {
	Pending         int64 // due now or overdue
	Running         int64
	Succeeded       int64
	Failed          int64
	ScheduledFuture int64 // pending with schedule_time in the future
	OldestDueAt     *time.Time
	Dispatched1m    int64
	Errors1m        int64
	Dispatched1h    int64
	Errors1h        int64
	Expired         int64 // expired tasks still kept (retention)
	Expired1m       int64
	Expired1h       int64
}

// Dispatcher-facing types.

type QueueSeed struct {
	QueueID      int64
	Pending      int64
	Leased       int64
	NextSchedule *time.Time
}

// ClaimBudget asks ClaimTasks for up to N due tasks from one queue. Stores
// apply the queue's current purge watermark themselves.
type ClaimBudget struct {
	QueueID int64
	N       int
}

type Outcome int

const (
	OutcomeSucceeded Outcome = iota
	OutcomeFailed
	OutcomeRetry
	// OutcomeExpired ends the task as expired: its next attempt would start
	// at or after its expires_at.
	OutcomeExpired
)

// Event kinds emitted by the store for dispatcher wakeup. Events are a latency
// optimization only — the dispatcher's periodic reconcile is the correctness
// backstop.
type EventKind int

const (
	EventTaskReady EventKind = iota
	EventQueueChanged
	EventRunTask
)

type Event struct {
	Kind         EventKind
	QueueID      int64
	Queue        string
	ScheduleTime time.Time // EventTaskReady
	TaskPK       int64     // EventRunTask
}
