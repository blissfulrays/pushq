package pushq

import (
	"encoding/base64"
	"time"
)

// RateLimits mirrors GCP Cloud Tasks queue rate limits. Nil fields = server
// defaults.
type RateLimits struct {
	MaxDispatchesPerSecond *float64 `json:"max_dispatches_per_second,omitempty"`
	// MaxDispatchesPerHour sets the rate per hour instead, spread evenly
	// across the hour. It cannot be combined
	// with MaxDispatchesPerSecond or MaxBurstSize. On PatchQueue, setting it
	// switches the queue to hourly mode; setting MaxDispatchesPerSecond
	// switches it back.
	MaxDispatchesPerHour    *int `json:"max_dispatches_per_hour,omitempty"`
	MaxBurstSize            *int `json:"max_burst_size,omitempty"`
	MaxConcurrentDispatches *int `json:"max_concurrent_dispatches,omitempty"`
	// MinDispatchesPerHour / MinDispatchesPerSecond are the floor a
	// Pushq-Rate-Factor response header can lower the rate to. Use the one
	// matching the queue's mode (MinDispatchesPerHour only on an hourly
	// queue). Default: one per hour.
	MinDispatchesPerHour   *int     `json:"min_dispatches_per_hour,omitempty"`
	MinDispatchesPerSecond *float64 `json:"min_dispatches_per_second,omitempty"`
	// OverrideDurationSeconds is how long a rate override set by a
	// Pushq-Rate-Factor response header lasts; each new factor restarts it.
	// Default 21600 (6 hours), up to 2592000 (30 days).
	OverrideDurationSeconds *float64 `json:"override_duration_seconds,omitempty"`
}

// RateLimitOverride is a temporary rate that replaces the queue's base rate
// until it expires. Set it with QueueConfig.RateLimitOverride on PatchQueue
// (clear it with QueueConfig.ClearRateLimitOverride). Give the rate in the
// queue's own unit (MaxDispatchesPerHour on an hourly queue,
// MaxDispatchesPerSecond and optionally MaxBurstSize otherwise) and either
// ExpiresInSeconds or ExpiresAt (at most 30 days ahead).
type RateLimitOverride struct {
	MaxDispatchesPerHour   *int       `json:"max_dispatches_per_hour,omitempty"`
	MaxDispatchesPerSecond *float64   `json:"max_dispatches_per_second,omitempty"`
	MaxBurstSize           *int       `json:"max_burst_size,omitempty"`
	ExpiresInSeconds       *float64   `json:"expires_in_seconds,omitempty"`
	ExpiresAt              *time.Time `json:"expires_at,omitempty"`
}

// ActiveRateLimitOverride is the temporary rate in force on a returned
// Queue.
type ActiveRateLimitOverride struct {
	MaxDispatchesPerSecond float64 `json:"max_dispatches_per_second"`
	// MaxDispatchesPerHour is set only on an hourly queue.
	MaxDispatchesPerHour *int      `json:"max_dispatches_per_hour"`
	MaxBurstSize         int       `json:"max_burst_size"`
	ExpiresAt            time.Time `json:"expires_at"`
	// Source says who set it: "api" (PatchQueue) or "response" (a
	// Pushq-Rate-Factor response header).
	Source string `json:"source"`
}

// EffectiveRateLimits are the rate limits dispatching uses now: the
// override while one is active, otherwise the queue's rate limits.
type EffectiveRateLimits struct {
	MaxDispatchesPerSecond float64 `json:"max_dispatches_per_second"`
	// MaxDispatchesPerHour is set only when the effective rate is hourly.
	MaxDispatchesPerHour    *int `json:"max_dispatches_per_hour"`
	MaxBurstSize            int  `json:"max_burst_size"`
	MaxConcurrentDispatches int  `json:"max_concurrent_dispatches"`
}

// Cooldown is the 429/503 response with Retry-After that set a queue's
// cooldown.
type Cooldown struct {
	Status    int       `json:"status"`
	TaskID    string    `json:"task_id"`
	StartedAt time.Time `json:"started_at"`
	// Until is when it ends or ended (the time of the ResumeQueue that ended
	// it early).
	Until time.Time `json:"until"`
}

// Retry mirrors GCP Cloud Tasks retry semantics. On a task, any subset
// overrides the queue config.
//
// The Retry-After fields (MaxCooldownSeconds, RetryAfterCountsAsAttempt,
// MaxRetryAfterRetries) apply to queues only; a task's retry override
// ignores them.
type Retry struct {
	MaxAttempts             *int     `json:"max_attempts,omitempty"`
	MaxRetryDurationSeconds *float64 `json:"max_retry_duration_seconds,omitempty"`
	MinBackoffSeconds       *float64 `json:"min_backoff_seconds,omitempty"`
	MaxBackoffSeconds       *float64 `json:"max_backoff_seconds,omitempty"`
	MaxDoublings            *int     `json:"max_doublings,omitempty"`
	// MaxCooldownSeconds caps how long a 429/503 with Retry-After stops the
	// queue, 0 to 86400. Default 30. Queue only.
	MaxCooldownSeconds *float64 `json:"max_cooldown_seconds,omitempty"`
	// RetryAfterCountsAsAttempt set to Bool(false) stops 429/503 Retry-After
	// retries from using up MaxAttempts. Default true. Queue only.
	RetryAfterCountsAsAttempt *bool `json:"retry_after_counts_as_attempt,omitempty"`
	// MaxRetryAfterRetries caps those uncounted retries before the task
	// fails, 1 to 10000. Default 100. Queue only.
	MaxRetryAfterRetries *int `json:"max_retry_after_retries,omitempty"`
}

type Target struct {
	BaseURL string            `json:"base_url,omitempty"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// SigningSecret: on upsert, nil pointer semantics don't apply to strings —
	// leave empty to KEEP the stored secret; set ClearSigningSecret to clear.
	SigningSecret string `json:"-"`
	// ClearSigningSecret sends an explicit empty secret.
	ClearSigningSecret bool `json:"-"`
	// ClearBaseURL sends an explicit empty base_url, removing the queue's
	// base URL on PatchQueue (an empty BaseURL leaves it unchanged).
	ClearBaseURL bool `json:"-"`
	// ClearMethod sends an explicit empty method, so tasks use the default
	// (POST) on PatchQueue.
	ClearMethod bool `json:"-"`
	// ClearHeaders sends an empty headers object, removing all header
	// overrides on PatchQueue (nil/empty Headers leaves them unchanged).
	ClearHeaders bool `json:"-"`
}

type QueueConfig struct {
	RateLimits      *RateLimits `json:"rate_limits,omitempty"`
	Retry           *Retry      `json:"retry,omitempty"`
	Target          *Target     `json:"target,omitempty"`
	DeadLetterQueue string      `json:"dead_letter_queue,omitempty"`
	// ClearDeadLetterQueue sends an explicit empty dead_letter_queue,
	// removing it on PatchQueue (an empty DeadLetterQueue leaves it
	// unchanged).
	ClearDeadLetterQueue bool `json:"-"`
	// RateLimitOverride sets a temporary rate. PatchQueue only: UpsertQueue,
	// CreateQueue and the create-queue options return an error if it (or
	// ClearRateLimitOverride) is set. Nil leaves the current override
	// unchanged. Changing RateLimits during an override changes only the
	// base rate.
	RateLimitOverride *RateLimitOverride `json:"-"`
	// ClearRateLimitOverride makes PatchQueue clear the override (sends
	// "rate_limit_override": null). PatchQueue only; not with
	// RateLimitOverride.
	ClearRateLimitOverride bool `json:"-"`
}

type Queue struct {
	Name          string `json:"name"`
	State         string `json:"state"`
	RateLimitsSet struct {
		MaxDispatchesPerSecond float64 `json:"max_dispatches_per_second"`
		// MaxDispatchesPerHour is set only when the queue uses an hourly
		// rate; MaxDispatchesPerSecond is then derived from it.
		MaxDispatchesPerHour    *int `json:"max_dispatches_per_hour"`
		MaxBurstSize            int  `json:"max_burst_size"`
		MaxConcurrentDispatches int  `json:"max_concurrent_dispatches"`
		// MinDispatchesPerSecond is the rate factor floor (derived from
		// MinDispatchesPerHour in hourly mode).
		MinDispatchesPerSecond float64 `json:"min_dispatches_per_second"`
		// MinDispatchesPerHour is set only in hourly mode.
		MinDispatchesPerHour    *int    `json:"min_dispatches_per_hour"`
		OverrideDurationSeconds float64 `json:"override_duration_seconds"`
	} `json:"rate_limits"`
	RetrySet struct {
		MaxAttempts               int     `json:"max_attempts"`
		MaxRetryDurationSeconds   float64 `json:"max_retry_duration_seconds"`
		MinBackoffSeconds         float64 `json:"min_backoff_seconds"`
		MaxBackoffSeconds         float64 `json:"max_backoff_seconds"`
		MaxDoublings              int     `json:"max_doublings"`
		MaxCooldownSeconds        float64 `json:"max_cooldown_seconds"`
		RetryAfterCountsAsAttempt bool    `json:"retry_after_counts_as_attempt"`
		MaxRetryAfterRetries      int     `json:"max_retry_after_retries"`
	} `json:"retry"`
	TargetSet struct {
		BaseURL          string            `json:"base_url"`
		Method           string            `json:"method"`
		Headers          map[string]string `json:"headers"`
		HasSigningSecret bool              `json:"has_signing_secret"`
	} `json:"target"`
	DeadLetterQueue string     `json:"dead_letter_queue"`
	PurgedAt        *time.Time `json:"purged_at"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
	// RateLimitOverride is the temporary rate in force, or nil.
	RateLimitOverride *ActiveRateLimitOverride `json:"rate_limit_override"`
	// EffectiveRateLimits is what dispatching uses now: the override while
	// active, else the rate limits.
	EffectiveRateLimits EffectiveRateLimits `json:"effective_rate_limits"`
	// CooldownUntil: while a Retry-After cooldown runs, no new deliveries
	// start before this. Nil when there is none. ResumeQueue ends it early.
	CooldownUntil *time.Time `json:"cooldown_until"`
	// LastCooldown is the response that set the current or most recent
	// cooldown; nil if the queue never had one.
	LastCooldown *Cooldown `json:"last_cooldown"`
	// TaskCount is the queue's unfinished (pending, scheduled or running)
	// tasks. Set only by ListQueues with ListQueuesParams.TaskCounts.
	TaskCount *int64 `json:"task_count,omitempty"`
}

// QueueCounts is how many queues are in each run state (CountQueues).
type QueueCounts struct {
	Total    int64 `json:"total"`
	Running  int64 `json:"running"`
	Paused   int64 `json:"paused"`
	Disabled int64 `json:"disabled"`
}

type QueueStats struct {
	State               string     `json:"state"`
	Pending             int64      `json:"pending"`
	Running             int64      `json:"running"`
	Succeeded           int64      `json:"succeeded"`
	Failed              int64      `json:"failed"`
	ScheduledFuture     int64      `json:"scheduled_future"`
	OldestDueAt         *time.Time `json:"oldest_due_at"`
	OldestDueAgeSeconds *float64   `json:"oldest_due_age_seconds"`
	DispatchedLast1m    int64      `json:"dispatched_last_1m"`
	ErrorsLast1m        int64      `json:"errors_last_1m"`
	DispatchedLast1h    int64      `json:"dispatched_last_1h"`
	ErrorsLast1h        int64      `json:"errors_last_1h"`
	LastPurge           *time.Time `json:"last_purge"`
	// Expired counts expired tasks still kept (removed with failed tasks,
	// per retention).
	Expired       int64 `json:"expired"`
	ExpiredLast1m int64 `json:"expired_last_1m"`
	ExpiredLast1h int64 `json:"expired_last_1h"`
}

// TaskCreate is a task creation request. Exactly one of URL or Path; at most
// one of Body or JSONBody; at most one of ScheduleTime or DelaySeconds; at
// most one of ExpiresAt or ExpireAfterSeconds.
//
// JSONBody is sent as JSON (Content-Type: application/json) and takes any
// value encoding/json can marshal: your own structs (json tags honoured),
// maps, slices, or a json.RawMessage of pre-encoded JSON.
//
// CreateQueue creates the queue from that config if it doesn't exist yet. An
// existing queue is used unchanged: the config is never applied to it. A zero
// QueueConfig creates the queue with server defaults. For CreateTasks use
// WithCreateQueue instead.
//
// ExpiresAt (or ExpireAfterSeconds from now): a task that hasn't started a
// delivery by then is never delivered; it goes to the dead-letter queue
// (reason "expired") or ends in state "expired". It must be after the
// scheduled time.
type TaskCreate struct {
	TaskID                  string            `json:"task_id,omitempty"`
	URL                     string            `json:"url,omitempty"`
	Path                    string            `json:"path,omitempty"`
	Method                  string            `json:"method,omitempty"`
	Headers                 map[string]string `json:"headers,omitempty"`
	Body                    []byte            `json:"-"`
	JSONBody                any               `json:"json_body,omitempty"`
	ScheduleTime            *time.Time        `json:"schedule_time,omitempty"`
	DelaySeconds            *float64          `json:"delay_seconds,omitempty"`
	DispatchDeadlineSeconds *float64          `json:"dispatch_deadline_seconds,omitempty"`
	Retry                   *Retry            `json:"retry,omitempty"`
	CreateQueue             *QueueConfig      `json:"-"`
	ExpiresAt               *time.Time        `json:"expires_at,omitempty"`
	ExpireAfterSeconds      *float64          `json:"expire_after_seconds,omitempty"`
}

type Task struct {
	ID    string `json:"id"`
	Queue string `json:"queue"`
	// State is pending, running, succeeded, failed or expired.
	State                   string            `json:"state"`
	URL                     string            `json:"url"`
	Method                  string            `json:"method"`
	Headers                 map[string]string `json:"headers"`
	BodyBase64              string            `json:"body_base64"`
	ScheduleTime            time.Time         `json:"schedule_time"`
	CreatedAt               time.Time         `json:"created_at"`
	DispatchDeadlineSeconds float64           `json:"dispatch_deadline_seconds"`
	Retry                   *Retry            `json:"retry"`
	DispatchCount           int               `json:"dispatch_count"`
	ResponseCount           int               `json:"response_count"`
	FirstAttemptAt          *time.Time        `json:"first_attempt_at"`
	FinishedAt              *time.Time        `json:"finished_at"`
	LastAttempt             *struct {
		At     time.Time `json:"at"`
		Status int       `json:"status"`
		Error  string    `json:"error"`
	} `json:"last_attempt"`
	// ExpiresAt is set only when the task was created with an expiry.
	ExpiresAt *time.Time `json:"expires_at"`
	// RetryAfterRetries counts 429/503 Retry-After responses that did not
	// count as attempts (queue Retry.RetryAfterCountsAsAttempt false).
	RetryAfterRetries int `json:"retry_after_retries"`
}

// Body decodes BodyBase64 (set by GetTaskFull and the "full" list view). It
// returns nil when the task has no body or the view didn't include it.
func (t *Task) Body() ([]byte, error) {
	if t.BodyBase64 == "" {
		return nil, nil
	}
	return base64.StdEncoding.DecodeString(t.BodyBase64)
}

type Attempt struct {
	Number         int        `json:"number"`
	DispatchTime   time.Time  `json:"dispatch_time"`
	ResponseTime   *time.Time `json:"response_time"`
	ResponseStatus int        `json:"response_status"`
	ErrorKind      string     `json:"error_kind"`
	ErrorSnippet   string     `json:"error_snippet"`
	DurationMS     int64      `json:"duration_ms"`
}

type BatchResult struct {
	Index int   `json:"index"`
	Task  *Task `json:"task"`
	Error *struct {
		Code   string `json:"code"`
		Detail string `json:"detail"`
	} `json:"error"`
}

type ListTasksParams struct {
	// State filters by task state, e.g. "pending" or "expired".
	State     string
	IDPrefix  string
	View      string
	PageSize  int
	PageToken string
}

type ListQueuesParams struct {
	NamePrefix string
	// State filters by run state: "running", "paused" or "disabled".
	State string
	// TaskCounts fills each Queue's TaskCount.
	TaskCounts bool
	PageSize   int
	PageToken  string
}

// Helpers for optional scalars.
func Float64(v float64) *float64 { return &v }
func Int(v int) *int             { return &v }
func Bool(v bool) *bool          { return &v }
