//! Request and response types. Field names and units match the HTTP API
//! (<https://pushqueue.dev/docs/reference/api/>).
//!
//! Request types derive [`Default`], so set only what you need:
//!
//! ```
//! use pushq::{QueueConfig, RateLimits};
//! let cfg = QueueConfig {
//!     rate_limits: Some(RateLimits { max_dispatches_per_second: Some(10.0), ..Default::default() }),
//!     ..Default::default()
//! };
//! ```
//! `None` always means "not sent": the server default on create, unchanged on
//! patch.

use std::collections::HashMap;

use base64::Engine as _;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

/// Queue rate limits (Cloud Tasks semantics).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RateLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_dispatches_per_second: Option<f64>,
    /// Sets the rate per hour instead, spread evenly across the hour. Not
    /// with `max_dispatches_per_second` or `max_burst_size`. On a patch,
    /// setting it switches the queue to hourly mode; setting
    /// `max_dispatches_per_second` switches it back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_dispatches_per_hour: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_burst_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_dispatches: Option<u32>,
    /// The floor a `Pushq-Rate-Factor` response header can lower an hourly
    /// queue's rate to. Default: one per hour.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_dispatches_per_hour: Option<u32>,
    /// The floor a `Pushq-Rate-Factor` response header can lower a
    /// per-second queue's rate to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_dispatches_per_second: Option<f64>,
    /// How long a rate override set by `Pushq-Rate-Factor` lasts; each new
    /// factor restarts it. Default 21600 (6 hours), up to 2592000 (30 days).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub override_duration_seconds: Option<f64>,
}

/// Retry policy (Cloud Tasks semantics). On a task, any subset overrides the
/// queue's policy.
///
/// The Retry-After fields (`max_cooldown_seconds`,
/// `retry_after_counts_as_attempt`, `max_retry_after_retries`) apply to
/// queues only; a task's retry override ignores them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Retry {
    /// Total delivery attempts, including the first. `-1` means unlimited.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_retry_duration_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_backoff_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_backoff_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_doublings: Option<u32>,
    /// Caps how long a 429/503 with Retry-After stops the queue, 0 to 86400.
    /// Default 30. Queue only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cooldown_seconds: Option<f64>,
    /// `Some(false)` stops 429/503 Retry-After retries from using up
    /// `max_attempts`. Default true. Queue only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_counts_as_attempt: Option<bool>,
    /// Caps those uncounted retries before the task fails, 1 to 10000.
    /// Default 100. Queue only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_retry_after_retries: Option<u32>,
}

/// Where a queue delivers its tasks.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Target {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// Headers sent with every delivery. `None` is not sent (keeps the
    /// stored headers on a patch); `Some(HashMap::new())` clears them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    /// Secret for signed delivery (`whsec_…` or any string). `None` keeps the
    /// stored secret; `Some(String::new())` clears it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signing_secret: Option<String>,
}

/// Queue configuration for [`Client::upsert_queue`](crate::Client::upsert_queue),
/// [`Client::create_queue`](crate::Client::create_queue) and create-on-enqueue.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct QueueConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limits: Option<RateLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<Target>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
}

/// A temporary rate that replaces the queue's base rate until it expires.
///
/// Give the rate in the queue's own unit (`max_dispatches_per_hour` on an
/// hourly queue, `max_dispatches_per_second` and optionally `max_burst_size`
/// otherwise) and either `expires_in_seconds` or `expires_at` (at most 30
/// days ahead).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct RateLimitOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_dispatches_per_hour: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_dispatches_per_second: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_burst_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

/// What a patch does to the queue's rate override.
#[derive(Debug, Clone, PartialEq)]
pub enum OverrideUpdate {
    /// Set (or replace) the temporary rate.
    Set(RateLimitOverride),
    /// End the override now.
    Clear,
}

impl Serialize for OverrideUpdate {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            OverrideUpdate::Set(o) => o.serialize(s),
            OverrideUpdate::Clear => s.serialize_none(),
        }
    }
}

/// A partial queue update for [`Client::patch_queue`](crate::Client::patch_queue):
/// only the fields you set change.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct QueuePatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limits: Option<RateLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<Target>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
    /// `Running` also ends a Retry-After cooldown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<QueueState>,
    /// `None` leaves the current override unchanged. Changing `rate_limits`
    /// during an override changes only the base rate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limit_override: Option<OverrideUpdate>,
}

/// A task to enqueue.
///
/// Exactly one of `url` or `path`; at most one of `body` or `json_body`; at
/// most one of `schedule_time` or `delay_seconds`; at most one of
/// `expires_at` or `expire_after_seconds`.
///
/// ```
/// let task = pushq::TaskCreate {
///     path: Some("/hooks/send-welcome".into()),
///     json_body: Some(serde_json::json!({ "user_id": 42 })),
///     ..Default::default()
/// };
/// ```
/// For your own types, use [`TaskCreate::json`] or `serde_json::to_value`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct TaskCreate {
    /// Client-chosen ID: creating the same ID twice fails with
    /// `already_exists`, which makes enqueueing safe to retry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Absolute URL to deliver to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Path appended to the queue's `target.base_url`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub headers: HashMap<String, String>,
    /// Raw request body (sent base64-encoded on the wire).
    #[serde(
        rename = "body_base64",
        skip_serializing_if = "Option::is_none",
        serialize_with = "ser_base64"
    )]
    pub body: Option<Vec<u8>>,
    /// JSON request body, delivered with `Content-Type: application/json`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json_body: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_time: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch_deadline_seconds: Option<f64>,
    /// Per-task override of the queue's retry policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    /// Create the queue from this config if it doesn't exist yet. An
    /// existing queue is used unchanged. `Some(QueueConfig::default())`
    /// creates it with server defaults. Not allowed in
    /// [`Client::create_tasks`](crate::Client::create_tasks); use
    /// [`Client::create_tasks_with_queue`](crate::Client::create_tasks_with_queue).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub create_queue: Option<QueueConfig>,
    /// A task that hasn't started a delivery by then is never delivered: it
    /// goes to the dead-letter queue (reason `expired`) or ends in state
    /// `expired`. Must be after the scheduled time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// Like `expires_at`, counted from now.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expire_after_seconds: Option<f64>,
}

impl TaskCreate {
    /// A task delivered to `path` (relative to the queue's target).
    pub fn to_path(path: impl Into<String>) -> Self {
        TaskCreate {
            path: Some(path.into()),
            ..Default::default()
        }
    }

    /// A task delivered to an absolute `url`.
    pub fn to_url(url: impl Into<String>) -> Self {
        TaskCreate {
            url: Some(url.into()),
            ..Default::default()
        }
    }

    /// Sets `json_body` from any `Serialize` value (your own structs, maps, …).
    pub fn json<T: Serialize + ?Sized>(mut self, body: &T) -> Result<Self, serde_json::Error> {
        self.json_body = Some(serde_json::to_value(body)?);
        Ok(self)
    }
}

fn ser_base64<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
    match v {
        Some(b) => s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b)),
        None => s.serialize_none(),
    }
}

/// Filters for [`Client::list_tasks`](crate::Client::list_tasks).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ListTasksParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<TaskState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view: Option<TaskView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

/// Filters for [`Client::list_queues`](crate::Client::list_queues).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ListQueuesParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name_prefix: Option<String>,
    /// Only queues in this run state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<QueueState>,
    /// Include each queue's [`task_count`](Queue::task_count).
    #[serde(skip_serializing_if = "is_false")]
    pub task_counts: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

fn is_false(b: &bool) -> bool {
    !*b
}

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

/// A queue's run state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum QueueState {
    #[default]
    Running,
    Paused,
    Disabled,
    /// A state this SDK version doesn't know about.
    #[serde(other)]
    Unknown,
}

/// A task's state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum TaskState {
    #[default]
    Pending,
    Running,
    Succeeded,
    Failed,
    Expired,
    /// A state this SDK version doesn't know about.
    #[serde(other)]
    Unknown,
}

/// How much of a task to return. `Full` includes headers and body.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskView {
    #[default]
    Basic,
    Full,
}

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

/// A queue as the server returns it.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Queue {
    pub name: String,
    pub state: QueueState,
    pub rate_limits: QueueRateLimits,
    pub retry: QueueRetry,
    pub target: QueueTarget,
    #[serde(deserialize_with = "empty_as_none")]
    pub dead_letter_queue: Option<String>,
    pub purged_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// The temporary rate in force, if any.
    pub rate_limit_override: Option<ActiveRateLimitOverride>,
    /// What dispatching uses now: the override while one is active, else the
    /// rate limits.
    pub effective_rate_limits: EffectiveRateLimits,
    /// While a Retry-After cooldown runs, no new deliveries start before
    /// this. [`Client::resume_queue`](crate::Client::resume_queue) ends it
    /// early.
    pub cooldown_until: Option<DateTime<Utc>>,
    /// The response that set the current or most recent cooldown.
    pub last_cooldown: Option<Cooldown>,
    /// Unfinished tasks (pending, scheduled or running). Only set by
    /// [`Client::list_queues`](crate::Client::list_queues) with
    /// [`task_counts`](ListQueuesParams::task_counts).
    pub task_count: Option<i64>,
}

/// A queue's stored rate limits, with server defaults filled in.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueueRateLimits {
    /// Derived from `max_dispatches_per_hour` on an hourly queue.
    pub max_dispatches_per_second: f64,
    /// Set only when the queue uses an hourly rate.
    pub max_dispatches_per_hour: Option<u32>,
    pub max_burst_size: u32,
    pub max_concurrent_dispatches: u32,
    /// The rate factor floor (derived from `min_dispatches_per_hour` in
    /// hourly mode).
    pub min_dispatches_per_second: f64,
    /// Set only in hourly mode.
    pub min_dispatches_per_hour: Option<u32>,
    pub override_duration_seconds: f64,
}

/// A queue's stored retry policy, with server defaults filled in.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueueRetry {
    /// `-1` means unlimited.
    pub max_attempts: i32,
    pub max_retry_duration_seconds: f64,
    pub min_backoff_seconds: f64,
    pub max_backoff_seconds: f64,
    pub max_doublings: u32,
    pub max_cooldown_seconds: f64,
    pub retry_after_counts_as_attempt: bool,
    pub max_retry_after_retries: u32,
}

/// A queue's stored target. The signing secret itself is never returned.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueueTarget {
    pub base_url: String,
    pub method: String,
    #[serde(deserialize_with = "null_as_default")]
    pub headers: HashMap<String, String>,
    pub has_signing_secret: bool,
}

/// The temporary rate in force on a [`Queue`].
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct ActiveRateLimitOverride {
    pub max_dispatches_per_second: f64,
    /// Set only on an hourly queue.
    pub max_dispatches_per_hour: Option<u32>,
    pub max_burst_size: u32,
    pub expires_at: DateTime<Utc>,
    /// Who set it: `"api"` (a patch) or `"response"` (a `Pushq-Rate-Factor`
    /// response header).
    pub source: String,
}

/// The rate limits dispatching uses now.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct EffectiveRateLimits {
    pub max_dispatches_per_second: f64,
    /// Set only when the effective rate is hourly.
    pub max_dispatches_per_hour: Option<u32>,
    pub max_burst_size: u32,
    pub max_concurrent_dispatches: u32,
}

/// The 429/503 response with Retry-After that set a queue's cooldown.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Cooldown {
    pub status: u16,
    pub task_id: String,
    pub started_at: DateTime<Utc>,
    /// When it ends or ended (the time of the resume that ended it early).
    pub until: DateTime<Utc>,
}

/// How many queues are in each run state, from
/// [`Client::count_queues`](crate::Client::count_queues).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueueCounts {
    pub total: i64,
    pub running: i64,
    pub paused: i64,
    pub disabled: i64,
}

/// Live counters for a queue.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueueStats {
    pub state: QueueState,
    pub pending: i64,
    pub running: i64,
    pub succeeded: i64,
    pub failed: i64,
    pub scheduled_future: i64,
    pub oldest_due_at: Option<DateTime<Utc>>,
    pub oldest_due_age_seconds: Option<f64>,
    pub dispatched_last_1m: i64,
    pub errors_last_1m: i64,
    pub dispatched_last_1h: i64,
    pub errors_last_1h: i64,
    pub last_purge: Option<DateTime<Utc>>,
    /// Expired tasks still kept (removed with failed tasks, per retention).
    pub expired: i64,
    pub expired_last_1m: i64,
    pub expired_last_1h: i64,
}

/// A task as the server returns it.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Task {
    pub id: String,
    pub queue: String,
    pub state: TaskState,
    pub url: String,
    pub method: String,
    /// Only with [`TaskView::Full`].
    #[serde(deserialize_with = "null_as_default")]
    pub headers: HashMap<String, String>,
    /// Only with [`TaskView::Full`]. Decode with [`Task::body`].
    pub body_base64: String,
    pub schedule_time: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub dispatch_deadline_seconds: f64,
    /// The task's own retry override, if it has one.
    pub retry: Option<Retry>,
    pub dispatch_count: u32,
    pub response_count: u32,
    pub first_attempt_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub last_attempt: Option<LastAttempt>,
    /// Set only when the task was created with an expiry.
    pub expires_at: Option<DateTime<Utc>>,
    /// 429/503 Retry-After responses that did not count as attempts.
    pub retry_after_retries: u32,
}

impl Task {
    /// The decoded request body (needs [`TaskView::Full`]).
    pub fn body(&self) -> Result<Vec<u8>, base64::DecodeError> {
        base64::engine::general_purpose::STANDARD.decode(&self.body_base64)
    }
}

/// Summary of a task's most recent delivery attempt.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct LastAttempt {
    pub at: DateTime<Utc>,
    pub status: u16,
    pub error: String,
}

/// One delivery attempt.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Attempt {
    pub number: u32,
    pub dispatch_time: DateTime<Utc>,
    pub response_time: Option<DateTime<Utc>>,
    pub response_status: u16,
    pub error_kind: String,
    pub error_snippet: String,
    pub duration_ms: i64,
}

/// One item's result from a batch enqueue, in request order.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct BatchResult {
    pub index: usize,
    pub task: Option<Task>,
    pub error: Option<BatchError>,
}

/// Why one item of a batch was rejected.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct BatchError {
    pub code: String,
    pub detail: String,
}

/// A page of queues.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct QueuePage {
    #[serde(deserialize_with = "null_as_default")]
    pub queues: Vec<Queue>,
    /// Pass as `page_token` for the next page; `None` on the last page.
    #[serde(deserialize_with = "empty_as_none")]
    pub next_page_token: Option<String>,
}

/// A page of tasks.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct TaskPage {
    #[serde(deserialize_with = "null_as_default")]
    pub tasks: Vec<Task>,
    /// Pass as `page_token` for the next page; `None` on the last page.
    #[serde(deserialize_with = "empty_as_none")]
    pub next_page_token: Option<String>,
}

fn empty_as_none<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(d)?.filter(|s| !s.is_empty()))
}

fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}
