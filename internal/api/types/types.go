// Package types holds the API's JSON DTOs; the OpenAPI spec is generated from them.
package types

import (
	"bytes"
	"encoding/json"
	"time"
)

// --- queues ---

type RateLimits struct {
	MaxDispatchesPerSecond  *float64 `json:"max_dispatches_per_second,omitempty"`
	MaxDispatchesPerHour    *int     `json:"max_dispatches_per_hour,omitempty" doc:"Rate as dispatches per hour, spread evenly across the hour (burst is always auto). Cannot be combined with max_dispatches_per_second or max_burst_size. On PATCH, setting it switches the queue to hourly mode; setting max_dispatches_per_second switches it back."`
	MaxBurstSize            *int     `json:"max_burst_size,omitempty"`
	MaxConcurrentDispatches *int     `json:"max_concurrent_dispatches,omitempty"`
	MinDispatchesPerSecond  *float64 `json:"min_dispatches_per_second,omitempty" doc:"Lowest rate a Pushq-Rate-Factor response header can push a per-second queue down to. Default: one per hour (1/3600). Not allowed with max_dispatches_per_hour; use min_dispatches_per_hour."`
	MinDispatchesPerHour    *int     `json:"min_dispatches_per_hour,omitempty" doc:"Lowest rate a Pushq-Rate-Factor response header can push an hourly queue down to. Default 1. Only on a queue that uses max_dispatches_per_hour."`
	OverrideDurationSeconds *float64 `json:"override_duration_seconds,omitempty" doc:"How long a rate override set by a Pushq-Rate-Factor response header lasts; each new factor restarts it. Default 21600 (6 hours), up to 2592000 (30 days)."`
}

type Retry struct {
	MaxAttempts             *int     `json:"max_attempts,omitempty"`
	MaxRetryDurationSeconds *float64 `json:"max_retry_duration_seconds,omitempty"`
	MinBackoffSeconds       *float64 `json:"min_backoff_seconds,omitempty"`
	MaxBackoffSeconds       *float64 `json:"max_backoff_seconds,omitempty"`
	MaxDoublings            *int     `json:"max_doublings,omitempty"`
}

type Target struct {
	BaseURL *string           `json:"base_url,omitempty"`
	Method  *string           `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// SigningSecret: on PUT, absent = keep existing, "" = clear.
	// Never returned in responses; see HasSigningSecret.
	SigningSecret *string `json:"signing_secret,omitempty"`
}

// QueueRetry is a queue's retry config: the retry settings a task can also
// override, plus the queue-only Retry-After settings.
type QueueRetry struct {
	Retry
	MaxCooldownSeconds        *float64 `json:"max_cooldown_seconds,omitempty" doc:"Longest a 429 or 503 response with a Retry-After header stops the queue, 0 to 86400. Default 30."`
	RetryAfterCountsAsAttempt *bool    `json:"retry_after_counts_as_attempt,omitempty" doc:"Whether a 429 or 503 response with a Retry-After header counts as an attempt toward max_attempts. Default true."`
	MaxRetryAfterRetries      *int     `json:"max_retry_after_retries,omitempty" doc:"When retry_after_counts_as_attempt is false: how many uncounted Retry-After retries a task may have before it fails (and is dead-lettered), 1 to 10000. Default 100."`
}

// QueuePut is the PUT /v1/queues/{queue} body: full desired config; omitted
// fields take server defaults (except signing_secret, which is kept).
type QueuePut struct {
	RateLimits      *RateLimits `json:"rate_limits,omitempty"`
	Retry           *QueueRetry `json:"retry,omitempty"`
	Target          *Target     `json:"target,omitempty"`
	DeadLetterQueue *string     `json:"dead_letter_queue,omitempty"`
}

// QueueCreate is POST /v1/queues.
type QueueCreate struct {
	Name string `json:"name"`
	QueuePut
}

// QueuePatch updates only the provided fields.
type QueuePatch struct {
	State           *string          `json:"state,omitempty"`
	RateLimits      *RateLimitsPatch `json:"rate_limits,omitempty"`
	Retry           *QueueRetry      `json:"retry,omitempty"`
	Target          *TargetPatch     `json:"target,omitempty"`
	DeadLetterQueue *string          `json:"dead_letter_queue,omitempty"`
	// RateLimitOverride: an object sets a temporary rate, null clears it.
	RateLimitOverride RateLimitOverridePatch `json:"rate_limit_override,omitempty" doc:"Temporarily replace the queue's rate until it expires; null clears it. Give the rate in the queue's unit: max_dispatches_per_hour on an hourly queue, otherwise max_dispatches_per_second (and optionally max_burst_size). Give expires_in_seconds or expires_at (at most 30 days ahead). Changing rate_limits does not touch an active override."`
}

// RateLimitOverride is a temporary rate, set with PATCH.
type RateLimitOverride struct {
	MaxDispatchesPerSecond *float64   `json:"max_dispatches_per_second,omitempty"`
	MaxDispatchesPerHour   *int       `json:"max_dispatches_per_hour,omitempty"`
	MaxBurstSize           *int       `json:"max_burst_size,omitempty" doc:"Per-second queues only; omitted = auto."`
	ExpiresInSeconds       *float64   `json:"expires_in_seconds,omitempty"`
	ExpiresAt              *time.Time `json:"expires_at,omitempty"`
}

// RateLimitOverridePatch tells an absent rate_limit_override (leave it) from
// null (clear it) and an object (set it).
type RateLimitOverridePatch struct {
	Present bool
	Value   *RateLimitOverride // nil with Present = clear
}

func (p *RateLimitOverridePatch) UnmarshalJSON(b []byte) error {
	p.Present = true
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		p.Value = nil
		return nil
	}
	var v RateLimitOverride
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	p.Value = &v
	return nil
}

func (p RateLimitOverridePatch) MarshalJSON() ([]byte, error) {
	return json.Marshal(p.Value)
}

// OpenAPINullable describes the field as a nullable RateLimitOverride.
func (RateLimitOverridePatch) OpenAPINullable() any { return RateLimitOverride{} }

type RateLimitsPatch = RateLimits

type TargetPatch struct {
	BaseURL       *string            `json:"base_url,omitempty"`
	Method        *string            `json:"method,omitempty"`
	Headers       *map[string]string `json:"headers,omitempty"`
	SigningSecret *string            `json:"signing_secret,omitempty"`
}

type QueueResponse struct {
	Name            string             `json:"name"`
	State           string             `json:"state"`
	RateLimits      RateLimitsResponse `json:"rate_limits"`
	Retry           RetryResponse      `json:"retry"`
	Target          TargetResponse     `json:"target"`
	DeadLetterQueue string             `json:"dead_letter_queue,omitempty"`
	PurgedAt        *time.Time         `json:"purged_at,omitempty"`
	CreatedAt       time.Time          `json:"created_at"`
	UpdatedAt       time.Time          `json:"updated_at"`
	// TaskCount is the queue's unfinished tasks (pending, scheduled or
	// running); listings include it only with task_counts=true.
	TaskCount *int64 `json:"task_count,omitempty"`

	RateLimitOverride   *RateLimitOverrideResponse `json:"rate_limit_override" doc:"The temporary rate in force, or null."`
	EffectiveRateLimits EffectiveRateLimits        `json:"effective_rate_limits" doc:"The rate limits dispatching uses now: rate_limit_override while it is active, otherwise rate_limits."`
	CooldownUntil       *time.Time                 `json:"cooldown_until" doc:"While a 429/503 Retry-After cooldown runs, no new deliveries start before this time; null when there is none. :resume ends it early."`
	LastCooldown        *Cooldown                  `json:"last_cooldown,omitempty" doc:"The response that set the current or most recent cooldown."`
}

type RateLimitOverrideResponse struct {
	MaxDispatchesPerSecond float64   `json:"max_dispatches_per_second"`
	MaxDispatchesPerHour   *int      `json:"max_dispatches_per_hour"`
	MaxBurstSize           int       `json:"max_burst_size"`
	ExpiresAt              time.Time `json:"expires_at"`
	Source                 string    `json:"source" enum:"api,response" doc:"api: set with PATCH. response: set by a Pushq-Rate-Factor response header."`
}

type EffectiveRateLimits struct {
	MaxDispatchesPerSecond  float64 `json:"max_dispatches_per_second"`
	MaxDispatchesPerHour    *int    `json:"max_dispatches_per_hour"`
	MaxBurstSize            int     `json:"max_burst_size"`
	MaxConcurrentDispatches int     `json:"max_concurrent_dispatches"`
}

type Cooldown struct {
	Status    int       `json:"status" doc:"The response status (429 or 503)."`
	TaskID    string    `json:"task_id" doc:"The task whose response set it."`
	StartedAt time.Time `json:"started_at"`
	Until     time.Time `json:"until" doc:"When it ends or ended (the time of the :resume that ended it early)."`
}

type RateLimitsResponse struct {
	MaxDispatchesPerSecond  float64 `json:"max_dispatches_per_second"` // derived (per_hour / 3600) in hourly mode
	MaxDispatchesPerHour    *int    `json:"max_dispatches_per_hour" doc:"Set only when the queue uses an hourly rate limit; max_dispatches_per_second is then derived from it (per hour / 3600)."`
	MaxBurstSize            int     `json:"max_burst_size"` // resolved effective burst
	MaxConcurrentDispatches int     `json:"max_concurrent_dispatches"`
	MinDispatchesPerSecond  float64 `json:"min_dispatches_per_second" doc:"Rate factor floor per second (derived from min_dispatches_per_hour in hourly mode)."`
	MinDispatchesPerHour    *int    `json:"min_dispatches_per_hour" doc:"Rate factor floor; set only in hourly mode."`
	OverrideDurationSeconds float64 `json:"override_duration_seconds"`
}

type RetryResponse struct {
	MaxAttempts               int     `json:"max_attempts"`
	MaxRetryDurationSeconds   float64 `json:"max_retry_duration_seconds"`
	MinBackoffSeconds         float64 `json:"min_backoff_seconds"`
	MaxBackoffSeconds         float64 `json:"max_backoff_seconds"`
	MaxDoublings              int     `json:"max_doublings"`
	MaxCooldownSeconds        float64 `json:"max_cooldown_seconds"`
	RetryAfterCountsAsAttempt bool    `json:"retry_after_counts_as_attempt"`
	MaxRetryAfterRetries      int     `json:"max_retry_after_retries"`
}

type TargetResponse struct {
	BaseURL          string            `json:"base_url,omitempty"`
	Method           string            `json:"method,omitempty"`
	Headers          map[string]string `json:"headers,omitempty"`
	HasSigningSecret bool              `json:"has_signing_secret"`
}

type QueueList struct {
	Queues        []QueueResponse `json:"queues"`
	NextPageToken string          `json:"next_page_token,omitempty"`
}

// QueueCounts is how many queues are in each run state.
type QueueCounts struct {
	Total    int64 `json:"total"`
	Running  int64 `json:"running"`
	Paused   int64 `json:"paused"`
	Disabled int64 `json:"disabled"`
}

type QueueStatsResponse struct {
	State           string     `json:"state"`
	Pending         int64      `json:"pending"`
	Running         int64      `json:"running"`
	Succeeded       int64      `json:"succeeded"`
	Failed          int64      `json:"failed"`
	ScheduledFuture int64      `json:"scheduled_future"`
	OldestDueAt     *time.Time `json:"oldest_due_at,omitempty"`
	OldestDueAge    *float64   `json:"oldest_due_age_seconds,omitempty"`
	Dispatched1m    int64      `json:"dispatched_last_1m"`
	Errors1m        int64      `json:"errors_last_1m"`
	Dispatched1h    int64      `json:"dispatched_last_1h"`
	Errors1h        int64      `json:"errors_last_1h"`
	LastPurge       *time.Time `json:"last_purge,omitempty"`
	Expired         int64      `json:"expired" doc:"Expired tasks still kept (they are removed with failed tasks, per retention)."`
	Expired1m       int64      `json:"expired_last_1m"`
	Expired1h       int64      `json:"expired_last_1h"`
}

// --- tasks ---

type TaskCreate struct {
	TaskID                 string            `json:"task_id,omitempty"`
	URL                    string            `json:"url,omitempty"`
	Path                   string            `json:"path,omitempty"`
	Method                 string            `json:"method,omitempty"`
	Headers                map[string]string `json:"headers,omitempty"`
	BodyBase64             string            `json:"body_base64,omitempty"`
	JSONBody               any               `json:"json_body,omitempty"`
	ScheduleTime           *time.Time        `json:"schedule_time,omitempty"`
	DelaySeconds           *float64          `json:"delay_seconds,omitempty"`
	DispatchDeadlineSecond *float64          `json:"dispatch_deadline_seconds,omitempty"`
	Retry                  *Retry            `json:"retry,omitempty"`
	ExpiresAt              *time.Time        `json:"expires_at,omitempty" doc:"If the task has not started a delivery by this time it is never delivered: it ends as expired (and goes to the dead-letter queue, if the queue has one). Must be in the future and after the scheduled time. Not with expire_after_seconds."`
	ExpireAfterSeconds     *float64          `json:"expire_after_seconds,omitempty" doc:"expires_at as seconds from now (task creation)."`
	// CreateQueue creates the queue from this config when it doesn't exist.
	// An existing queue is used as is: the config is never applied to it.
	CreateQueue *QueuePut `json:"create_queue,omitempty" doc:"Create the queue from this config if it doesn't exist. An existing queue is used as is; this config is never applied to it."`
}

type TaskBatchCreate struct {
	Tasks []TaskCreate `json:"tasks"`
	// CreateQueue creates the queue from this config when it doesn't exist,
	// as for a single task. Set it on the batch, not on items.
	CreateQueue *QueuePut `json:"create_queue,omitempty" doc:"Create the queue from this config if it doesn't exist (only when at least one task is valid). An existing queue is used as is. Set it here, not on individual tasks."`
}

type TaskResponse struct {
	ID                      string            `json:"id"`
	Queue                   string            `json:"queue"`
	State                   string            `json:"state"`
	URL                     string            `json:"url"`
	Method                  string            `json:"method"`
	Headers                 map[string]string `json:"headers,omitempty"`
	BodyBase64              string            `json:"body_base64,omitempty"`
	ScheduleTime            time.Time         `json:"schedule_time"`
	CreatedAt               time.Time         `json:"created_at"`
	DispatchDeadlineSeconds float64           `json:"dispatch_deadline_seconds"`
	Retry                   *Retry            `json:"retry,omitempty"`
	DispatchCount           int               `json:"dispatch_count"`
	ResponseCount           int               `json:"response_count"`
	FirstAttemptAt          *time.Time        `json:"first_attempt_at,omitempty"`
	FinishedAt              *time.Time        `json:"finished_at,omitempty"`
	LastAttempt             *LastAttempt      `json:"last_attempt,omitempty"`
	ExpiresAt               *time.Time        `json:"expires_at,omitempty"`
	RetryAfterRetries       int               `json:"retry_after_retries" doc:"Retry-After responses that did not count as attempts (retry.retry_after_counts_as_attempt=false)."`
}

type LastAttempt struct {
	At     time.Time `json:"at"`
	Status int       `json:"status,omitempty"`
	Error  string    `json:"error,omitempty"`
}

type TaskList struct {
	Tasks         []TaskResponse `json:"tasks"`
	NextPageToken string         `json:"next_page_token,omitempty"`
}

// FailureSummary groups failed (or expired) tasks by their last response.
type FailureSummary struct {
	State string    `json:"state" doc:"failed or expired."`
	Since time.Time `json:"since"`
	Until time.Time `json:"until"`
	// Scanned counts the tasks read. When Complete is false the scan
	// stopped at max_tasks, and the groups cover OldestScannedAt..Until.
	Scanned         int            `json:"scanned" doc:"Tasks read to build the groups."`
	Complete        bool           `json:"complete" doc:"False when the scan stopped at max_tasks before reaching since; the groups then cover oldest_scanned_at to until."`
	OldestScannedAt *time.Time     `json:"oldest_scanned_at,omitempty"`
	Groups          []FailureGroup `json:"groups"`
	OtherGroups     int            `json:"other_groups" doc:"Groups left out by limit."`
}

type FailureGroup struct {
	Status          int              `json:"status,omitempty" doc:"Last response's HTTP status; absent when there was none (timeout, connection error)."`
	Error           string           `json:"error" doc:"Last error with IDs, numbers and timestamps replaced by placeholders (unless normalize=false)."`
	Count           int              `json:"count"`
	Queues          int              `json:"queues" doc:"Distinct queues with this failure."`
	FirstFinishedAt time.Time        `json:"first_finished_at"`
	LastFinishedAt  time.Time        `json:"last_finished_at"`
	TopQueues       []FailureQueue   `json:"top_queues" doc:"Up to 5 queues with the most of this failure."`
	Examples        []FailureExample `json:"examples" doc:"Up to 3 of the most recent tasks, with their error as recorded."`
}

type FailureQueue struct {
	Queue string `json:"queue"`
	Count int    `json:"count"`
}

type FailureExample struct {
	Queue      string    `json:"queue"`
	TaskID     string    `json:"task_id"`
	FinishedAt time.Time `json:"finished_at"`
	Error      string    `json:"error"`
}

type BatchResult struct {
	Index int           `json:"index"`
	Task  *TaskResponse `json:"task,omitempty"`
	Error *BatchError   `json:"error,omitempty"`
}

type BatchError struct {
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

type BatchResponse struct {
	Results []BatchResult `json:"results"`
}

type AttemptResponse struct {
	Number         int        `json:"number"`
	DispatchTime   time.Time  `json:"dispatch_time"`
	ResponseTime   *time.Time `json:"response_time,omitempty"`
	ResponseStatus int        `json:"response_status,omitempty"`
	ErrorKind      string     `json:"error_kind,omitempty"`
	ErrorSnippet   string     `json:"error_snippet,omitempty"`
	DurationMS     int64      `json:"duration_ms"`
}

type AttemptList struct {
	Attempts []AttemptResponse `json:"attempts"`
}

type VersionResponse struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Dialect string `json:"dialect"`
}

type ReadyResponse struct {
	Role    string `json:"role"`
	Dialect string `json:"dialect"`
}
