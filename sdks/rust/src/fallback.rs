//! The fallback store: tasks that couldn't be created because pushq was
//! unreachable or failing are saved and sent later. See
//! [`Client::enqueue`](crate::Client::enqueue) and [`Fallback`].

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::client::{Client, esc};
use crate::error::{ApiError, Error, Result};
use crate::retry::{Failure, deferrable, random_u64};
use crate::store::Store;
use crate::types::{BatchError, Task};

/// How long a flusher holds a record while sending it.
const LEASE: Duration = Duration::from_secs(60);
/// At most this many records per pass.
const MAX_PER_PASS: usize = 500;
/// The first pass after a deferral starts this much later.
const AFTER_DEFERRAL: Duration = Duration::from_secs(1);
/// The longest wait between passes while pushq is down, without polling.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

type DeferredFn = dyn Fn(&RecordInfo, &Error) + Send + Sync;
type DeliveredFn = dyn Fn(&RecordInfo, Option<&Task>, bool) + Send + Sync;
type DroppedFn = dyn Fn(&RecordInfo, &str, Option<&Error>) + Send + Sync;
type ErrorFn = dyn Fn(&Error) + Send + Sync;

/// Turns on the fallback store for a client: when
/// [`enqueue`](crate::Client::enqueue) can't create a task because pushq is
/// unreachable or failing (after the client's retries), the task is saved in
/// `store` and sent later, instead of failing. Client errors (400, 401,
/// 404, …) are never saved.
///
/// ```no_run
/// use std::time::Duration;
/// use pushq::{Client, DirectoryStore, Fallback};
///
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let pq = Client::builder()
///     .api_key("pq_...")
///     .fallback(
///         Fallback::new(DirectoryStore::new("/var/lib/myapp/pushq")?)
///             .max_age(Duration::from_secs(6 * 3600))
///             .on_dropped(|info, reason, _| eprintln!("dropped {}: {reason}", info.task_id)),
///     )
///     .build()?;
/// # Ok(()) }
/// ```
///
/// Callbacks run on the task that triggered them; a panicking callback is
/// caught and ignored.
#[derive(Clone)]
pub struct Fallback {
    pub(crate) store: Arc<dyn Store>,
    pub(crate) max_age: Duration,
    pub(crate) poll_interval: Duration,
    pub(crate) dedup_check_after: Duration,
    pub(crate) auto_flush: bool,
    on_deferred: Option<Arc<DeferredFn>>,
    on_delivered: Option<Arc<DeliveredFn>>,
    on_dropped: Option<Arc<DroppedFn>>,
    on_error: Option<Arc<ErrorFn>>,
}

impl fmt::Debug for Fallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fallback")
            .field("max_age", &self.max_age)
            .field("poll_interval", &self.poll_interval)
            .field("dedup_check_after", &self.dedup_check_after)
            .field("auto_flush", &self.auto_flush)
            .finish_non_exhaustive()
    }
}

impl Fallback {
    /// A fallback that saves to `store`, with the defaults: records kept up
    /// to 24 hours, background flushing every 60 seconds.
    pub fn new(store: impl Store) -> Self {
        Fallback {
            store: Arc::new(store),
            max_age: Duration::from_secs(24 * 3600),
            poll_interval: Duration::from_secs(60),
            dedup_check_after: Duration::from_secs(50 * 60),
            auto_flush: true,
            on_deferred: None,
            on_delivered: None,
            on_dropped: None,
            on_error: None,
        }
    }

    /// Records older than this are dropped (reason `max_age`). Default 24
    /// hours.
    pub fn max_age(mut self, d: Duration) -> Self {
        self.max_age = d;
        self
    }

    /// How often the background flusher looks for records while idle.
    /// Default 60 seconds. Zero turns polling off: passes then run only at
    /// startup, after a deferral (retrying with backoff up to 60 seconds
    /// while pushq stays down), and when you call
    /// [`flush`](crate::Client::flush).
    pub fn poll_interval(mut self, d: Duration) -> Self {
        self.poll_interval = d;
        self
    }

    /// A record whose request may have reached pushq and that is older than
    /// this is looked up before it's sent again, since pushq forgets task
    /// IDs of finished tasks after a while. Default 50 minutes.
    pub fn dedup_check_after(mut self, d: Duration) -> Self {
        self.dedup_check_after = d;
        self
    }

    /// Whether the client sends saved records in the background (default
    /// `true`). The background flusher runs only if the client is built
    /// inside a Tokio runtime; otherwise call
    /// [`flush`](crate::Client::flush) yourself.
    pub fn auto_flush(mut self, on: bool) -> Self {
        self.auto_flush = on;
        self
    }

    /// Called when a task is saved instead of created, with the error that
    /// caused it.
    pub fn on_deferred(mut self, f: impl Fn(&RecordInfo, &Error) + Send + Sync + 'static) -> Self {
        self.on_deferred = Some(Arc::new(f));
        self
    }

    /// Called when a saved task reached pushq: the task (if it could be
    /// read) and whether it already existed (an earlier attempt had created
    /// it).
    pub fn on_delivered(
        mut self,
        f: impl Fn(&RecordInfo, Option<&Task>, bool) + Send + Sync + 'static,
    ) -> Self {
        self.on_delivered = Some(Arc::new(f));
        self
    }

    /// Called when a saved task is given up: reason `expired` (its
    /// `expires_at` passed), `max_age`, or `rejected: <code>` (pushq
    /// refused it, e.g. `rejected: invalid_argument`, with the error).
    pub fn on_dropped(
        mut self,
        f: impl Fn(&RecordInfo, &str, Option<&Error>) + Send + Sync + 'static,
    ) -> Self {
        self.on_dropped = Some(Arc::new(f));
        self
    }

    /// Called on store errors, unreadable records, and 401/403 while
    /// flushing (records are kept).
    pub fn on_error(mut self, f: impl Fn(&Error) + Send + Sync + 'static) -> Self {
        self.on_error = Some(Arc::new(f));
        self
    }
}

/// What the callbacks get to know about a saved task.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecordInfo {
    pub queue: String,
    pub task_id: String,
    pub saved_at: DateTime<Utc>,
    /// Failed attempts so far: the original call's, plus one per failed
    /// flush.
    pub attempts: u32,
    /// The record's key in the store.
    pub key: String,
}

/// The outcome of a [`flush`](crate::Client::flush) pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlushReport {
    /// Records sent (or found already created) and removed.
    pub delivered: usize,
    /// Records given up and removed (expired, too old, rejected).
    pub dropped: usize,
    /// Records still in the store after the pass.
    pub remaining: usize,
    /// Errors reported to `on_error` during the pass.
    pub errors: usize,
}

/// Whether [`Client::enqueue`](crate::Client::enqueue) created the task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnqueueStatus {
    Created,
    /// Saved to the fallback store; it will be sent later.
    Deferred,
    /// Rejected (only in batch results).
    Failed,
}

/// The result of [`Client::enqueue`](crate::Client::enqueue).
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // Short-lived; boxing would only cost a hop.
pub enum EnqueueResult {
    /// pushq created the task.
    Created(Task),
    /// pushq couldn't be reached or failed; the task was saved to the
    /// fallback store and will be sent later.
    Deferred {
        task_id: String,
        /// The error that caused it.
        error: Error,
    },
}

impl EnqueueResult {
    pub fn status(&self) -> EnqueueStatus {
        match self {
            EnqueueResult::Created(_) => EnqueueStatus::Created,
            EnqueueResult::Deferred { .. } => EnqueueStatus::Deferred,
        }
    }

    pub fn task_id(&self) -> &str {
        match self {
            EnqueueResult::Created(t) => &t.id,
            EnqueueResult::Deferred { task_id, .. } => task_id,
        }
    }

    /// The created task.
    pub fn task(&self) -> Option<&Task> {
        match self {
            EnqueueResult::Created(t) => Some(t),
            EnqueueResult::Deferred { .. } => None,
        }
    }

    /// The error that caused a deferral.
    pub fn error(&self) -> Option<&Error> {
        match self {
            EnqueueResult::Created(_) => None,
            EnqueueResult::Deferred { error, .. } => Some(error),
        }
    }

    pub fn is_created(&self) -> bool {
        matches!(self, EnqueueResult::Created(_))
    }

    pub fn is_deferred(&self) -> bool {
        matches!(self, EnqueueResult::Deferred { .. })
    }
}

/// One item's result from [`Client::enqueue_tasks`](crate::Client::enqueue_tasks).
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // Like BatchResult, which holds a Task inline.
pub enum BatchEnqueueResult {
    /// pushq created the task.
    Created(Task),
    /// Saved to the fallback store; it will be sent later. `error` is why.
    Deferred { task_id: String, error: BatchError },
    /// pushq rejected the item (or it couldn't be saved).
    Failed { task_id: String, error: BatchError },
}

impl BatchEnqueueResult {
    pub fn status(&self) -> EnqueueStatus {
        match self {
            BatchEnqueueResult::Created(_) => EnqueueStatus::Created,
            BatchEnqueueResult::Deferred { .. } => EnqueueStatus::Deferred,
            BatchEnqueueResult::Failed { .. } => EnqueueStatus::Failed,
        }
    }

    pub fn task_id(&self) -> &str {
        match self {
            BatchEnqueueResult::Created(t) => &t.id,
            BatchEnqueueResult::Deferred { task_id, .. }
            | BatchEnqueueResult::Failed { task_id, .. } => task_id,
        }
    }

    pub fn task(&self) -> Option<&Task> {
        match self {
            BatchEnqueueResult::Created(t) => Some(t),
            _ => None,
        }
    }

    pub fn error(&self) -> Option<&BatchError> {
        match self {
            BatchEnqueueResult::Created(_) => None,
            BatchEnqueueResult::Deferred { error, .. }
            | BatchEnqueueResult::Failed { error, .. } => Some(error),
        }
    }
}

/// The key of a record: the first 32 hex digits of
/// SHA-256(`base_url` + "\n" + `queue` + "\n" + `task_id`). The same in
/// every pushq SDK, so they can share a store.
pub fn record_key(base_url: &str, queue: &str, task_id: &str) -> String {
    let digest = Sha256::digest(format!("{base_url}\n{queue}\n{task_id}").as_bytes());
    digest[..16].iter().map(|b| format!("{b:02x}")).collect()
}

/// A saved task (record format v1, shared by every pushq SDK).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Record {
    /// Format version, 1.
    pub v: u32,
    /// The client's base URL; only clients with the same base URL send it.
    pub base_url: String,
    pub queue: String,
    pub task_id: String,
    /// The JSON body to POST to `/v1/queues/{queue}/tasks` (wire format,
    /// with `task_id`, absolute `schedule_time`/`expires_at`, and
    /// `create_queue` if any).
    pub request: serde_json::Value,
    pub saved_at: DateTime<Utc>,
    /// Whether an attempt may have reached pushq (so the task may exist).
    #[serde(default)]
    pub may_have_applied: bool,
    #[serde(default)]
    pub attempts: u32,
    /// A short description of the last failure (never the task body).
    #[serde(default)]
    pub last_error: String,
}

impl Record {
    /// Parses a record, rejecting versions other than 1. Unknown fields are
    /// ignored.
    pub fn from_json(data: &[u8]) -> Result<Record> {
        let value: serde_json::Value = serde_json::from_slice(data).map_err(Error::Decode)?;
        let v = value.get("v").and_then(|v| v.as_u64());
        if v != Some(1) {
            return Err(Error::Decode(
                <serde_json::Error as serde::de::Error>::custom(format!(
                    "unsupported fallback record version {:?}",
                    value.get("v")
                )),
            ));
        }
        serde_json::from_value(value).map_err(Error::Decode)
    }

    /// The record as JSON.
    pub fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("record serializes")
    }

    /// The record's store key; see [`record_key`].
    pub fn key(&self) -> String {
        record_key(&self.base_url, &self.queue, &self.task_id)
    }

    /// What the callbacks get.
    pub fn info(&self) -> RecordInfo {
        RecordInfo {
            queue: self.queue.clone(),
            task_id: self.task_id.clone(),
            saved_at: self.saved_at,
            attempts: self.attempts,
            key: self.key(),
        }
    }

    /// `request.expires_at`, if set and valid.
    fn expires_at(&self) -> Option<DateTime<Utc>> {
        let s = self.request.get("expires_at")?.as_str()?;
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|t| t.with_timezone(&Utc))
    }

    /// A new record for `request` (a task in wire format with its
    /// `task_id`), with relative timing made absolute from `first_attempt`.
    pub(crate) fn new(
        base_url: &str,
        queue: &str,
        task_id: &str,
        mut request: serde_json::Value,
        first_attempt: DateTime<Utc>,
    ) -> Record {
        absolutize(&mut request, first_attempt);
        Record {
            v: 1,
            base_url: base_url.to_owned(),
            queue: queue.to_owned(),
            task_id: task_id.to_owned(),
            request,
            saved_at: millis(Utc::now()),
            may_have_applied: false,
            attempts: 0,
            last_error: String::new(),
        }
    }
}

fn millis(t: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(t.timestamp_millis()).unwrap_or(t)
}

/// `delay_seconds` -> `schedule_time` and `expire_after_seconds` ->
/// `expires_at`, counted from `start`.
fn absolutize(request: &mut serde_json::Value, start: DateTime<Utc>) {
    let Some(obj) = request.as_object_mut() else {
        return;
    };
    for (rel, abs) in [
        ("delay_seconds", "schedule_time"),
        ("expire_after_seconds", "expires_at"),
    ] {
        let Some(secs) = obj.remove(rel) else {
            continue;
        };
        let Some(secs) = secs.as_f64() else {
            continue;
        };
        let at = start + chrono::Duration::milliseconds((secs * 1000.0).round() as i64);
        obj.insert(
            abs.to_owned(),
            at.to_rfc3339_opts(SecondsFormat::Millis, true).into(),
        );
    }
}

/// A short description of an error for `last_error`: never a body.
pub(crate) fn short_error(err: &Error) -> String {
    match err {
        Error::Api(e) => format!("{} {}", e.status, e.code),
        Error::Http(e) if e.is_timeout() => "timeout".into(),
        Error::Http(e) if e.is_connect() => "connection failed".into(),
        Error::Http(_) => "request failed".into(),
        Error::Decode(_) => "unexpected response".into(),
        Error::InvalidArgument(_) => "invalid argument".into(),
        Error::Store(_) => "store error".into(),
    }
}

/// A [`BatchError`] standing for a whole-request error.
pub(crate) fn batch_error(err: &Error) -> BatchError {
    BatchError {
        code: err.api().map_or("unavailable", |e| e.code.as_str()).into(),
        detail: err.to_string(),
    }
}

/// Wakes the background flusher; also tells it to stop.
#[derive(Debug, Default)]
pub(crate) struct Signal {
    notify: Notify,
    stop: AtomicBool,
}

/// A client's fallback state, shared by its clones.
pub(crate) struct Shared {
    pub(crate) cfg: Fallback,
    owner: String,
    pass_lock: tokio::sync::Mutex<()>,
    signal: Arc<Signal>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fallback")
            .field("config", &self.cfg)
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.signal.stop.store(true, Ordering::SeqCst);
        self.signal.notify.notify_one();
    }
}

impl Shared {
    /// Sets up the fallback for `client` (whose `fallback` is `None`) and
    /// starts the background flusher if asked and inside a Tokio runtime.
    pub(crate) fn start(cfg: Fallback, client: &Client) -> Arc<Shared> {
        let auto = cfg.auto_flush;
        let shared = Arc::new(Shared {
            cfg,
            owner: format!("{:016x}", random_u64()),
            pass_lock: tokio::sync::Mutex::new(()),
            signal: Arc::new(Signal::default()),
            task: Mutex::new(None),
        });
        if auto && let Ok(rt) = tokio::runtime::Handle::try_current() {
            let fut = background(
                client.clone(),
                Arc::downgrade(&shared),
                shared.signal.clone(),
            );
            *shared.task.lock().unwrap() = Some(rt.spawn(fut));
        }
        shared
    }

    /// Stops the background flusher, waiting for the record it's sending.
    pub(crate) async fn shutdown(&self) {
        self.signal.stop.store(true, Ordering::SeqCst);
        self.signal.notify.notify_one();
        let handle = self.task.lock().unwrap().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
    }

    /// Saves a record; on failure reports the store error to `on_error`
    /// and returns `false`.
    pub(crate) async fn save(&self, rec: &Record) -> bool {
        match self.cfg.store.put(&rec.key(), &rec.to_json()).await {
            Ok(()) => true,
            Err(e) => {
                self.error(&Error::Store(e));
                false
            }
        }
    }

    /// Tells the background flusher a record was saved.
    pub(crate) fn wake(&self) {
        self.signal.notify.notify_one();
    }

    pub(crate) fn deferred(&self, info: &RecordInfo, err: &Error) {
        if let Some(f) = &self.cfg.on_deferred {
            let _ = catch_unwind(AssertUnwindSafe(|| f(info, err)));
        }
    }

    fn delivered(&self, info: &RecordInfo, task: Option<&Task>, existed: bool) {
        if let Some(f) = &self.cfg.on_delivered {
            let _ = catch_unwind(AssertUnwindSafe(|| f(info, task, existed)));
        }
    }

    fn dropped(&self, info: &RecordInfo, reason: &str, err: Option<&Error>) {
        if let Some(f) = &self.cfg.on_dropped {
            let _ = catch_unwind(AssertUnwindSafe(|| f(info, reason, err)));
        }
    }

    pub(crate) fn error(&self, err: &Error) {
        if let Some(f) = &self.cfg.on_error {
            let _ = catch_unwind(AssertUnwindSafe(|| f(err)));
        }
    }
}

/// The background flusher: a pass at startup, ~1 s after each deferral
/// (then backing off 1 s, 2 s, 4 s… up to the poll interval, or 60 s
/// without polling, while pushq keeps failing), and every poll interval. Holds only a weak reference, so
/// it ends when the last client clone is dropped.
async fn background(client: Client, shared: Weak<Shared>, signal: Arc<Signal>) {
    let poll = match shared.upgrade() {
        Some(s) => s.cfg.poll_interval,
        None => return,
    };
    let mut wait = Some(Duration::ZERO);
    let mut backoff = AFTER_DEFERRAL;
    loop {
        let woke = match wait {
            Some(d) if d.is_zero() => false,
            Some(d) => tokio::time::timeout(d, signal.notify.notified())
                .await
                .is_ok(),
            None => {
                signal.notify.notified().await;
                true
            }
        };
        if signal.stop.load(Ordering::SeqCst) {
            return;
        }
        if woke {
            // A deferral: give pushq a moment.
            let _ = tokio::time::timeout(AFTER_DEFERRAL, signal.notify.notified()).await;
            if signal.stop.load(Ordering::SeqCst) {
                return;
            }
            backoff = AFTER_DEFERRAL;
        }
        let Some(s) = shared.upgrade() else { return };
        let (report, unavailable) = pass(&client, &s, Some(&signal.stop)).await;
        drop(s);
        if unavailable && report.remaining > 0 {
            // pushq is still down: back off, up to the poll interval (or
            // MAX_BACKOFF without polling).
            let cap = if poll.is_zero() { MAX_BACKOFF } else { poll };
            wait = Some(backoff.min(cap));
            backoff = backoff.saturating_mul(2);
        } else {
            backoff = AFTER_DEFERRAL;
            wait = (!poll.is_zero()).then_some(poll);
        }
    }
}

/// What to do with a record after a failed request.
enum Next {
    Continue,
    Stop { unavailable: bool },
}

/// One pass over the store. Also returns whether it stopped because pushq
/// was unreachable or failing.
pub(crate) async fn pass(
    client: &Client,
    shared: &Shared,
    stop: Option<&AtomicBool>,
) -> (FlushReport, bool) {
    let _guard = shared.pass_lock.lock().await;
    let store = &shared.cfg.store;
    let mut report = FlushReport::default();
    let report_error = |report: &mut FlushReport, e: &Error| {
        report.errors += 1;
        shared.error(e);
    };
    let keys = match store.list().await {
        Ok(k) => k,
        Err(e) => {
            report_error(&mut report, &Error::Store(e));
            return (report, false);
        }
    };
    report.remaining = keys.len();
    let mut unavailable = false;
    for key in keys.iter().take(MAX_PER_PASS) {
        if stop.is_some_and(|s| s.load(Ordering::SeqCst)) {
            break;
        }
        match store.try_claim(key, &shared.owner, LEASE).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                report_error(&mut report, &Error::Store(e));
                continue;
            }
        }
        let (outcome, deleted) = flush_one(client, shared, key, &mut report).await;
        if !deleted {
            let _ = store.release(key, &shared.owner).await;
        }
        if let Next::Stop { unavailable: u } = outcome {
            unavailable = u;
            break;
        }
    }
    (report, unavailable)
}

/// Rules 2–7 for one claimed record. Returns what to do next and whether
/// the record was deleted (or vanished).
async fn flush_one(
    client: &Client,
    shared: &Shared,
    key: &str,
    report: &mut FlushReport,
) -> (Next, bool) {
    let store = &shared.cfg.store;
    let data = match store.get(key).await {
        Ok(Some(d)) => d,
        Ok(None) => {
            report.remaining = report.remaining.saturating_sub(1);
            return (Next::Continue, false);
        }
        Err(e) => {
            report.errors += 1;
            shared.error(&Error::Store(e));
            return (Next::Continue, false);
        }
    };
    let mut rec = match Record::from_json(&data) {
        Ok(r) => r,
        Err(e) => {
            report.errors += 1;
            shared.error(&e);
            return (Next::Continue, false);
        }
    };
    if rec.base_url != client.base_url() {
        return (Next::Continue, false);
    }
    let info = rec.info();
    let now = Utc::now();

    // Removes the record and counts it; `on_error` if that fails.
    async fn remove(shared: &Shared, key: &str, report: &mut FlushReport) {
        report.remaining = report.remaining.saturating_sub(1);
        if let Err(e) = shared.cfg.store.delete(key).await {
            report.errors += 1;
            shared.error(&Error::Store(e));
        }
    }

    if rec.expires_at().is_some_and(|t| t <= now) {
        remove(shared, key, report).await;
        report.dropped += 1;
        shared.dropped(&info, "expired", None);
        return (Next::Continue, true);
    }
    let age = (now - rec.saved_at).to_std().unwrap_or_default();
    if age > shared.cfg.max_age {
        remove(shared, key, report).await;
        report.dropped += 1;
        shared.dropped(&info, "max_age", None);
        return (Next::Continue, true);
    }

    let task_path = format!(
        "{}/v1/queues/{}/tasks/{}?view=basic",
        client.base_url(),
        esc(&rec.queue),
        esc(&rec.task_id)
    );
    let failure = 'send: {
        if rec.may_have_applied && age > shared.cfg.dedup_check_after {
            match client.attempt(Method::GET, &task_path, None).await {
                Ok(bytes) => {
                    let task = serde_json::from_slice::<Task>(&bytes).ok();
                    remove(shared, key, report).await;
                    report.delivered += 1;
                    shared.delivered(&info, task.as_ref(), true);
                    return (Next::Continue, true);
                }
                Err(f) if f.err.status() == Some(404) => {}
                Err(f) => break 'send f,
            }
        }
        let url = format!("{}/v1/queues/{}/tasks", client.base_url(), esc(&rec.queue));
        let body = bytes::Bytes::from(serde_json::to_vec(&rec.request).unwrap_or_default());
        match client.attempt(Method::POST, &url, Some(body)).await {
            Ok(bytes) => {
                let task = serde_json::from_slice::<Task>(&bytes).ok();
                remove(shared, key, report).await;
                report.delivered += 1;
                shared.delivered(&info, task.as_ref(), false);
                return (Next::Continue, true);
            }
            Err(f) if f.err.status() == Some(409) && f.err.is_code("already_exists") => {
                let task = match client.attempt(Method::GET, &task_path, None).await {
                    Ok(b) => serde_json::from_slice::<Task>(&b).ok(),
                    Err(_) => None,
                };
                remove(shared, key, report).await;
                report.delivered += 1;
                shared.delivered(&info, task.as_ref(), true);
                return (Next::Continue, true);
            }
            Err(f) => f,
        }
    };

    let Failure { err, .. } = &failure;
    if deferrable(err) {
        rec.attempts += 1;
        rec.last_error = short_error(err);
        rec.may_have_applied |= failure.may_have_reached_server();
        if let Err(e) = store.put(key, &rec.to_json()).await {
            report.errors += 1;
            shared.error(&Error::Store(e));
        }
        return (Next::Stop { unavailable: true }, false);
    }
    match err.status() {
        Some(401 | 403) => {
            report.errors += 1;
            shared.error(err);
            (Next::Stop { unavailable: false }, false)
        }
        Some(s @ 400..=499) => {
            let code = err.api().map_or("", |e| e.code.as_str());
            let reason = if code.is_empty() {
                format!("rejected: {s}")
            } else {
                format!("rejected: {code}")
            };
            remove(shared, key, report).await;
            report.dropped += 1;
            shared.dropped(&info, &reason, Some(err));
            (Next::Continue, true)
        }
        _ => {
            // Not a pushq outage and not a rejection (a 501, a broken
            // response…): keep the record for a later pass.
            rec.attempts += 1;
            rec.last_error = short_error(err);
            let _ = store.put(key, &rec.to_json()).await;
            report.errors += 1;
            shared.error(err);
            (Next::Stop { unavailable: false }, false)
        }
    }
}

/// An `Error` for a batch item that failed with `internal`.
pub(crate) fn item_error(e: &BatchError) -> Error {
    Error::Api(ApiError {
        status: 500,
        code: e.code.clone(),
        detail: e.detail.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn absolute_timing() {
        let start = DateTime::parse_from_rfc3339("2026-12-18T14:00:00.123Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut req = json!({"task_id": "a", "delay_seconds": 90.5, "expire_after_seconds": 3600});
        absolutize(&mut req, start);
        assert_eq!(
            req,
            json!({
                "task_id": "a",
                "schedule_time": "2026-12-18T14:01:30.623Z",
                "expires_at": "2026-12-18T15:00:00.123Z",
            })
        );
    }

    #[test]
    fn short_errors_have_no_body() {
        let e = Error::Api(ApiError {
            status: 502,
            code: "internal".into(),
            detail: "secret body".into(),
        });
        assert_eq!(short_error(&e), "502 internal");
    }
}
