use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Method;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{ApiError, Error, Result};
use crate::fallback::{
    self, BatchEnqueueResult, EnqueueResult, Fallback, FlushReport, Record, batch_error,
    item_error, short_error,
};
use crate::retry::{Class, Failure, RetryConfig, deferrable, parse_retry_after, uuid_v7};
use crate::types::*;

/// The hosted pushq API, used unless you set a base URL.
pub const DEFAULT_BASE_URL: &str = "https://api.pushqueue.dev";

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// A pushq API client. Cheap to clone; clones share one connection pool.
///
/// Calls that fail because of pushq or the network are retried
/// automatically for up to 30 seconds; see [`RetryConfig`].
///
/// ```no_run
/// # async fn run() -> pushq::Result<()> {
/// // The hosted API:
/// let pq = pushq::Client::new("pq_...");
///
/// // A self-hosted server (or `pushq dev`):
/// let local = pushq::Client::builder()
///     .base_url("http://localhost:8080")
///     .api_key("pq_...")
///     .build()?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct Client {
    base_url: String,
    api_key: Option<String>,
    http: reqwest::Client,
    retry: RetryConfig,
    fallback: Option<Arc<fallback::Shared>>,
}

/// Configures a [`Client`]. Start with [`Client::builder`].
#[derive(Debug, Default)]
pub struct ClientBuilder {
    base_url: Option<String>,
    api_key: Option<String>,
    timeout: Option<Duration>,
    http: Option<reqwest::Client>,
    retry: Option<RetryConfig>,
    fallback: Option<Fallback>,
}

impl ClientBuilder {
    /// The server to talk to, e.g. `http://localhost:8080`. Empty means the
    /// hosted API ([`DEFAULT_BASE_URL`]).
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// The API key sent as `Authorization: Bearer …`. Leave unset for a
    /// server without auth (`pushq dev`).
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.api_key = (!key.is_empty()).then_some(key);
        self
    }

    /// Per-request timeout. Default 30 seconds. Ignored with
    /// [`http_client`](Self::http_client), which brings its own.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Use your own `reqwest::Client` (proxies, TLS settings, middleware…).
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http = Some(client);
        self
    }

    /// How failed calls are retried. Default: [`RetryConfig::default`]
    /// (up to 30 seconds per call).
    pub fn retry(mut self, retry: RetryConfig) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Turns automatic retries off: every call makes one attempt.
    pub fn no_retry(self) -> Self {
        self.retry(RetryConfig::DISABLED)
    }

    /// Saves tasks that [`Client::enqueue`] can't create because pushq is
    /// unreachable or failing, and sends them later. Off by default. See
    /// [`Fallback`].
    ///
    /// The background flusher starts here if the builder runs inside a
    /// Tokio runtime (and [`Fallback::auto_flush`] is on); otherwise call
    /// [`Client::flush`] yourself.
    pub fn fallback(mut self, fallback: Fallback) -> Self {
        self.fallback = Some(fallback);
        self
    }

    /// Builds the client. Fails only if the HTTP client can't be created
    /// (for example, the TLS backend fails to initialize).
    pub fn build(self) -> Result<Client> {
        let base = self
            .base_url
            .map(|u| u.trim().trim_end_matches('/').to_owned())
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| DEFAULT_BASE_URL.to_owned());
        let http = match self.http {
            Some(h) => h,
            None => reqwest::Client::builder()
                .timeout(self.timeout.unwrap_or(DEFAULT_TIMEOUT))
                .user_agent(concat!("pushq-rust/", env!("CARGO_PKG_VERSION")))
                .build()?,
        };
        let client = Client {
            base_url: base,
            api_key: self.api_key,
            http,
            retry: self.retry.unwrap_or_default(),
            fallback: None,
        };
        Ok(match self.fallback {
            Some(cfg) => Client {
                fallback: Some(fallback::Shared::start(cfg, &client)),
                ..client
            },
            None => client,
        })
    }
}

impl Client {
    /// A client for the hosted API.
    ///
    /// # Panics
    ///
    /// If the TLS backend can't be initialized, like `reqwest::Client::new`.
    /// Use [`Client::builder`] to handle that as an error.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self::builder()
            .api_key(api_key)
            .build()
            .expect("pushq: failed to build HTTP client")
    }

    /// Starts configuring a client: base URL, API key, timeout, retries,
    /// HTTP client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// The base URL this client sends requests to.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    // --- queues ---

    /// Creates the queue or replaces its config. Idempotent; never changes
    /// the run state; keeps a stored signing secret unless the target sets a
    /// new one (or `Some("")` to clear it).
    pub async fn upsert_queue(&self, name: &str, config: &QueueConfig) -> Result<Queue> {
        self.send(
            Class::Safe,
            Method::PUT,
            &format!("/v1/queues/{}", esc(name)),
            Some(config),
        )
        .await
    }

    /// Creates a queue; fails with `already_exists` if it exists. If a retry
    /// gets `already_exists` (an earlier attempt created it but its response
    /// was lost), returns the queue instead.
    pub async fn create_queue(&self, name: &str, config: &QueueConfig) -> Result<Queue> {
        #[derive(Serialize)]
        struct Body<'a> {
            name: &'a str,
            #[serde(flatten)]
            config: &'a QueueConfig,
        }
        let (res, maybe_done) = self
            .call(
                Class::Safe,
                Method::POST,
                "/v1/queues",
                Some(&Body { name, config }),
            )
            .await;
        match res {
            Err(e) if maybe_done && e.is_code("already_exists") => {
                self.get_queue(name).await.map_err(|_| e)
            }
            res => decode(res?),
        }
    }

    pub async fn get_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Class::Safe,
            Method::GET,
            &format!("/v1/queues/{}", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Updates only the fields set in `patch`: config, run state, or the
    /// temporary rate override.
    pub async fn patch_queue(&self, name: &str, patch: &QueuePatch) -> Result<Queue> {
        self.send(
            Class::Safe,
            Method::PATCH,
            &format!("/v1/queues/{}", esc(name)),
            Some(patch),
        )
        .await
    }

    /// Lists queues, one page at a time, optionally filtered by run state
    /// and with each queue's unfinished task count. Requires an admin-role
    /// key.
    pub async fn list_queues(&self, params: &ListQueuesParams) -> Result<QueuePage> {
        self.send(
            Class::Safe,
            Method::GET,
            &with_query("/v1/queues", params)?,
            None::<&()>,
        )
        .await
    }

    /// How many queues there are in each run state, optionally only those
    /// whose names start with `name_prefix`.
    pub async fn count_queues(&self, name_prefix: Option<&str>) -> Result<QueueCounts> {
        #[derive(Serialize)]
        struct Q<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            name_prefix: Option<&'a str>,
        }
        let path = with_query("/v1/queues:count", &Q { name_prefix })?;
        self.send(Class::Safe, Method::GET, &path, None::<&()>)
            .await
    }

    /// Deletes a queue. If a retry finds it already gone (an earlier attempt
    /// deleted it), that counts as success.
    pub async fn delete_queue(&self, name: &str) -> Result<()> {
        self.delete(&format!("/v1/queues/{}", esc(name))).await
    }

    pub async fn pause_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Class::Safe,
            Method::POST,
            &format!("/v1/queues/{}:pause", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Resumes a paused queue; also ends a Retry-After cooldown early.
    pub async fn resume_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Class::Safe,
            Method::POST,
            &format!("/v1/queues/{}:resume", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Deletes every task created up to now. Retried only when the request
    /// can't have reached the server (connection refused, DNS failure) or
    /// got 429.
    pub async fn purge_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Class::NotSent,
            Method::POST,
            &format!("/v1/queues/{}:purge", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Live counters for a queue, optionally only for task IDs starting with
    /// `id_prefix`.
    pub async fn queue_stats(&self, name: &str, id_prefix: Option<&str>) -> Result<QueueStats> {
        #[derive(Serialize)]
        struct Q<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            id_prefix: Option<&'a str>,
        }
        let path = with_query(&format!("/v1/queues/{}/stats", esc(name)), &Q { id_prefix })?;
        self.send(Class::Safe, Method::GET, &path, None::<&()>)
            .await
    }

    // --- tasks ---

    /// Enqueues a task.
    ///
    /// Without a `task_id`, the client generates a UUIDv7 one before the
    /// first attempt (unless retries are off), so a retry can never create a
    /// second task. If a retry gets `already_exists` after an earlier
    /// attempt may have reached the server (its response was lost), returns
    /// that task. Otherwise `already_exists` is returned as an error.
    pub async fn create_task(&self, queue: &str, task: &TaskCreate) -> Result<Task> {
        check_task(task).map_err(Error::InvalidArgument)?;
        let task = self.with_id(task);
        self.create_one(queue, &task).await.0
    }

    /// `create_task` after the checks: also says how the call went.
    async fn create_one(&self, queue: &str, task: &TaskCreate) -> (Result<Task>, Call) {
        let call = self
            .call_full(
                Class::Safe,
                Method::POST,
                &format!("/v1/queues/{}/tasks", esc(queue)),
                Some(task),
            )
            .await;
        let res = match call.res {
            Err(e) if call.maybe_done && e.is_code("already_exists") => {
                let id = task.task_id.as_deref().unwrap_or_default();
                self.get_task(queue, id).await.map_err(|_| e)
            }
            Err(e) => Err(e),
            Ok(b) => decode(b),
        };
        let call = Call {
            res: Ok(bytes::Bytes::new()),
            ..call
        };
        (res, call)
    }

    /// Like [`create_task`](Self::create_task), but with a fallback store
    /// configured ([`ClientBuilder::fallback`]), a task that can't be
    /// created because pushq is unreachable or failing (connection errors,
    /// timeouts, 500, 502, 503, 504, 429, after the client's retries) is
    /// saved and sent later: you get [`EnqueueResult::Deferred`] instead of
    /// the error.
    ///
    /// Always gives the task a UUIDv7 `task_id` if it has none (even with
    /// retries off), so a late send can't create it twice. Other errors
    /// (400, 401, 404, `already_exists`, invalid arguments) are returned as
    /// errors and nothing is saved. If saving fails, you get the original
    /// pushq error and the store error goes to [`Fallback::on_error`].
    /// Without a fallback store it behaves like `create_task`.
    ///
    /// ```no_run
    /// # async fn run(pq: pushq::Client) -> pushq::Result<()> {
    /// let res = pq.enqueue("emails", &pushq::TaskCreate::to_path("/hooks/welcome")).await?;
    /// if res.is_deferred() {
    ///     println!("pushq is down; {} will be sent later", res.task_id());
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn enqueue(&self, queue: &str, task: &TaskCreate) -> Result<EnqueueResult> {
        check_task(task).map_err(Error::InvalidArgument)?;
        let task = ensure_id(task);
        let first_attempt = Utc::now();
        let (res, call) = self.create_one(queue, &task).await;
        let err = match res {
            Ok(t) => return Ok(EnqueueResult::Created(t)),
            Err(e) => e,
        };
        let Some(fb) = &self.fallback else {
            return Err(err);
        };
        if !deferrable(&err) {
            return Err(err);
        }
        let task_id = task.task_id.clone().unwrap_or_default();
        let Ok(request) = serde_json::to_value(&*task) else {
            return Err(err);
        };
        let mut rec = Record::new(&self.base_url, queue, &task_id, request, first_attempt);
        rec.attempts = call.attempts;
        rec.may_have_applied = call.reached;
        rec.last_error = short_error(&err);
        if !fb.save(&rec).await {
            return Err(err);
        }
        fb.deferred(&rec.info(), &err);
        fb.wake();
        Ok(EnqueueResult::Deferred {
            task_id,
            error: err,
        })
    }

    /// [`create_tasks`](Self::create_tasks) with the fallback store: like
    /// [`enqueue`](Self::enqueue) for a batch. If the whole request fails
    /// because pushq is unreachable or failing, every item is saved as its
    /// own record (all or nothing: if one can't be saved, the others are
    /// removed again and you get the original error). Items that fail with
    /// `internal` in an otherwise successful response are saved too (or come
    /// back as `Failed` if saving fails). Other per-item errors come back as
    /// [`BatchEnqueueResult::Failed`]. Every item gets a `task_id`. Results
    /// are in input order.
    pub async fn enqueue_tasks(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
    ) -> Result<Vec<BatchEnqueueResult>> {
        self.enqueue_batch(queue, tasks, None).await
    }

    /// [`enqueue_tasks`](Self::enqueue_tasks), creating the queue from
    /// `config` first if it doesn't exist; saved records carry the config
    /// too.
    pub async fn enqueue_tasks_with_queue(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
        config: &QueueConfig,
    ) -> Result<Vec<BatchEnqueueResult>> {
        self.enqueue_batch(queue, tasks, Some(config)).await
    }

    async fn enqueue_batch(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
        create_queue: Option<&QueueConfig>,
    ) -> Result<Vec<BatchEnqueueResult>> {
        check_batch(tasks)?;
        let tasks: Vec<Cow<'_, TaskCreate>> = tasks.iter().map(ensure_id).collect();
        let first_attempt = Utc::now();
        let (res, call) = self.send_batch(queue, &tasks, create_queue).await;
        let id = |i: usize| tasks[i].task_id.clone().unwrap_or_default();
        let defer = |i: usize, may_have_applied| Deferral {
            queue,
            task: &tasks[i],
            create_queue,
            first_attempt,
            attempts: call.attempts,
            may_have_applied,
        };
        let results = match (res, &self.fallback) {
            (Ok(r), _) => r,
            (Err(e), Some(fb)) if deferrable(&e) => {
                // All or nothing: if one can't be saved, undo the others and
                // return the error, so an error means nothing was deferred.
                let mut saved: Vec<Record> = Vec::with_capacity(tasks.len());
                for i in 0..tasks.len() {
                    let rec = self.batch_record(defer(i, call.reached), &e);
                    if !fb.save(&rec).await {
                        for r in &saved {
                            if let Err(se) = fb.cfg.store.delete(&r.key()).await {
                                fb.error(&Error::Store(se));
                            }
                        }
                        return Err(e);
                    }
                    saved.push(rec);
                }
                for rec in &saved {
                    fb.deferred(&rec.info(), &e);
                }
                fb.wake();
                return Ok(saved
                    .into_iter()
                    .map(|r| BatchEnqueueResult::Deferred {
                        task_id: r.task_id,
                        error: batch_error(&e),
                    })
                    .collect());
            }
            (Err(e), _) => return Err(e),
        };
        let mut out: Vec<Option<BatchEnqueueResult>> = (0..tasks.len()).map(|_| None).collect();
        for r in results {
            if r.index >= out.len() {
                continue;
            }
            let item = match (r.task, r.error, &self.fallback) {
                (Some(t), _, _) => BatchEnqueueResult::Created(t),
                (None, Some(e), Some(fb)) if e.code == "internal" => {
                    let cause = item_error(&e);
                    let rec = self.batch_record(defer(r.index, true), &cause);
                    if fb.save(&rec).await {
                        fb.deferred(&rec.info(), &cause);
                        fb.wake();
                        BatchEnqueueResult::Deferred {
                            task_id: rec.task_id,
                            error: e,
                        }
                    } else {
                        BatchEnqueueResult::Failed {
                            task_id: id(r.index),
                            error: e,
                        }
                    }
                }
                (None, e, _) => BatchEnqueueResult::Failed {
                    task_id: id(r.index),
                    error: e.unwrap_or_else(missing_result),
                },
            };
            out[r.index] = Some(item);
        }
        Ok(out
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                r.unwrap_or_else(|| BatchEnqueueResult::Failed {
                    task_id: id(i),
                    error: missing_result(),
                })
            })
            .collect())
    }

    /// The fallback record for one batch item.
    fn batch_record(&self, d: Deferral<'_>, cause: &Error) -> Record {
        let task_id = d.task.task_id.clone().unwrap_or_default();
        let mut request = serde_json::to_value(d.task).unwrap_or_default();
        if let (serde_json::Value::Object(m), Some(cq)) = (&mut request, d.create_queue)
            && let Ok(v) = serde_json::to_value(cq)
        {
            m.insert("create_queue".into(), v);
        }
        let mut rec = Record::new(&self.base_url, d.queue, &task_id, request, d.first_attempt);
        rec.attempts = d.attempts;
        rec.may_have_applied = d.may_have_applied;
        rec.last_error = short_error(cause);
        rec
    }

    /// Sends the tasks saved in the fallback store, once: one pass over the
    /// store. Records of other base URLs, and records another client is
    /// sending right now, are skipped. The pass stops early if pushq is
    /// still unreachable (those records stay for later). Without a fallback
    /// store, does nothing.
    ///
    /// Short-lived processes (scripts, serverless functions, CLIs) should
    /// call this before exiting, since the background flusher may not get
    /// the chance.
    pub async fn flush(&self) -> FlushReport {
        match &self.fallback {
            Some(fb) => fallback::pass(self, fb, None).await.0,
            None => FlushReport::default(),
        }
    }

    /// The number of records in the fallback store (0 without one).
    pub async fn pending_count(&self) -> Result<usize> {
        match &self.fallback {
            Some(fb) => Ok(fb.cfg.store.list().await?.len()),
            None => Ok(0),
        }
    }

    /// Stops the background flusher, waiting for the record it is sending
    /// (if any) to finish. Affects every clone of this client. `enqueue`
    /// still saves records afterwards, and [`flush`](Self::flush) still
    /// works.
    pub async fn shutdown(&self) {
        if let Some(fb) = &self.fallback {
            fb.shutdown().await;
        }
    }

    /// Enqueues up to 500 tasks in one request. Not atomic: each item
    /// succeeds or fails on its own, and results come back in order.
    ///
    /// Items without a `task_id` get a generated UUIDv7 one (unless retries
    /// are off), so a retried request never creates duplicates. Items a
    /// retry reports as `already_exists`, after an earlier attempt may have
    /// reached the server, were created by that attempt and come back as
    /// tasks (only the first item with a given `task_id`).
    pub async fn create_tasks(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
    ) -> Result<Vec<BatchResult>> {
        self.batch(queue, tasks, None).await
    }

    /// Like [`create_tasks`](Self::create_tasks), creating the queue from
    /// `config` first if it doesn't exist yet. An existing queue is used
    /// unchanged.
    pub async fn create_tasks_with_queue(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
        config: &QueueConfig,
    ) -> Result<Vec<BatchResult>> {
        self.batch(queue, tasks, Some(config)).await
    }

    async fn batch(
        &self,
        queue: &str,
        tasks: &[TaskCreate],
        create_queue: Option<&QueueConfig>,
    ) -> Result<Vec<BatchResult>> {
        check_batch(tasks)?;
        let tasks: Vec<Cow<'_, TaskCreate>> = tasks.iter().map(|t| self.with_id(t)).collect();
        self.send_batch(queue, &tasks, create_queue).await.0
    }

    /// The batch request after the checks, with lost-response recovery.
    async fn send_batch(
        &self,
        queue: &str,
        tasks: &[Cow<'_, TaskCreate>],
        create_queue: Option<&QueueConfig>,
    ) -> (Result<Vec<BatchResult>>, Call) {
        #[derive(Serialize)]
        struct Body<'a> {
            tasks: &'a [Cow<'a, TaskCreate>],
            #[serde(skip_serializing_if = "Option::is_none")]
            create_queue: Option<&'a QueueConfig>,
        }
        #[derive(serde::Deserialize)]
        struct Out {
            #[serde(default)]
            results: Vec<BatchResult>,
        }
        let mut call = self
            .call_full(
                Class::Safe,
                Method::POST,
                &format!("/v1/queues/{}/tasks:batch", esc(queue)),
                Some(&Body {
                    tasks,
                    create_queue,
                }),
            )
            .await;
        let res = std::mem::replace(&mut call.res, Ok(bytes::Bytes::new()));
        let mut out: Out = match res.and_then(decode) {
            Ok(o) => o,
            Err(e) => return (Err(e), call),
        };
        if call.maybe_done {
            // An earlier attempt created these; its response was lost. A
            // task_id repeated within the batch is a real duplicate after
            // its first occurrence.
            let ids: Vec<Option<&str>> = tasks.iter().map(|t| t.task_id.as_deref()).collect();
            for r in &mut out.results {
                let Some(Some(id)) = ids.get(r.index).copied() else {
                    continue;
                };
                if r.error.as_ref().is_some_and(|e| e.code == "already_exists")
                    && ids.iter().position(|i| *i == Some(id)) == Some(r.index)
                    && let Ok(task) = self.get_task(queue, id).await
                {
                    r.task = Some(task);
                    r.error = None;
                }
            }
        }
        (Ok(out.results), call)
    }

    /// A task without its headers and body.
    pub async fn get_task(&self, queue: &str, id: &str) -> Result<Task> {
        self.get_task_view(queue, id, TaskView::Basic).await
    }

    /// A task including its headers and body.
    pub async fn get_task_full(&self, queue: &str, id: &str) -> Result<Task> {
        self.get_task_view(queue, id, TaskView::Full).await
    }

    async fn get_task_view(&self, queue: &str, id: &str, view: TaskView) -> Result<Task> {
        let view = match view {
            TaskView::Basic => "basic",
            TaskView::Full => "full",
        };
        let path = format!("/v1/queues/{}/tasks/{}?view={view}", esc(queue), esc(id));
        self.send(Class::Safe, Method::GET, &path, None::<&()>)
            .await
    }

    /// Lists a queue's tasks, one page at a time.
    pub async fn list_tasks(&self, queue: &str, params: &ListTasksParams) -> Result<TaskPage> {
        let path = with_query(&format!("/v1/queues/{}/tasks", esc(queue)), params)?;
        self.send(Class::Safe, Method::GET, &path, None::<&()>)
            .await
    }

    /// Deletes a task. If a retry finds it already gone (an earlier attempt
    /// deleted it), that counts as success.
    pub async fn delete_task(&self, queue: &str, id: &str) -> Result<()> {
        self.delete(&format!("/v1/queues/{}/tasks/{}", esc(queue), esc(id)))
            .await
    }

    /// Delivers a task now, bypassing rate limits and a paused queue.
    /// Retried only when the request can't have reached the server
    /// (connection refused, DNS failure) or got 429.
    pub async fn run_task(&self, queue: &str, id: &str) -> Result<Task> {
        let path = format!("/v1/queues/{}/tasks/{}:run", esc(queue), esc(id));
        self.send(Class::NotSent, Method::POST, &path, None::<&()>)
            .await
    }

    /// Every delivery attempt for a task, oldest first.
    pub async fn list_attempts(&self, queue: &str, id: &str) -> Result<Vec<Attempt>> {
        #[derive(serde::Deserialize)]
        struct Out {
            #[serde(default)]
            attempts: Vec<Attempt>,
        }
        let path = format!("/v1/queues/{}/tasks/{}/attempts", esc(queue), esc(id));
        let out: Out = self
            .send(Class::Safe, Method::GET, &path, None::<&()>)
            .await?;
        Ok(out.attempts)
    }

    // --- plumbing ---

    async fn send<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        class: Class,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<T> {
        decode(self.call(class, method, path, body).await.0?)
    }

    /// DELETE; `not_found` after an earlier attempt may have reached the
    /// server means that attempt worked.
    async fn delete(&self, path: &str) -> Result<()> {
        match self
            .call(Class::Safe, Method::DELETE, path, None::<&()>)
            .await
        {
            (Err(e), true) if e.is_code("not_found") => Ok(()),
            (res, _) => res.map(drop),
        }
    }

    /// Sends a request, retrying per `class` and the client's
    /// [`RetryConfig`]. Also returns whether an earlier, failed attempt may
    /// have reached the server (so a conflict or not-found now may be that
    /// attempt's doing).
    async fn call<B: Serialize + ?Sized>(
        &self,
        class: Class,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> (Result<bytes::Bytes>, bool) {
        let c = self.call_full(class, method, path, body).await;
        (c.res, c.maybe_done)
    }

    /// [`call`](Self::call), also counting attempts and whether any of them
    /// (the last one included) may have reached the server.
    async fn call_full<B: Serialize + ?Sized>(
        &self,
        class: Class,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Call {
        let mut call = Call {
            res: Ok(bytes::Bytes::new()),
            maybe_done: false,
            attempts: 0,
            reached: false,
        };
        // Serialized once, so every attempt sends the same bytes.
        let body = match body.map(serde_json::to_vec).transpose() {
            Ok(b) => b.map(bytes::Bytes::from),
            Err(e) => {
                call.res = Err(Error::InvalidArgument(e.to_string()));
                return call;
            }
        };
        let url = format!("{}{}", self.base_url, path);
        let start = Instant::now();
        loop {
            call.attempts += 1;
            let failure = match self.attempt(method.clone(), &url, body.clone()).await {
                Ok(bytes) => {
                    call.res = Ok(bytes);
                    return call;
                }
                Err(f) => f,
            };
            let n = call.attempts - 1;
            let Some(wait) = self.retry.delay(class, &failure, n, start.elapsed()) else {
                call.reached = call.maybe_done || failure.may_have_reached_server();
                call.res = Err(failure.err);
                return call;
            };
            call.maybe_done |= failure.may_have_reached_server();
            tokio::time::sleep(wait).await;
        }
    }

    /// The task with a generated UUIDv7 `task_id` if it has none and
    /// retries are on (without retries the server assigns IDs, as before).
    /// Never changes the caller's value.
    fn with_id<'a>(&self, task: &'a TaskCreate) -> Cow<'a, TaskCreate> {
        if !self.retry.enabled() || task.task_id.as_deref().is_some_and(|id| !id.is_empty()) {
            return Cow::Borrowed(task);
        }
        Cow::Owned(TaskCreate {
            task_id: Some(uuid_v7()),
            ..task.clone()
        })
    }

    /// One request, no retries.
    pub(crate) async fn attempt(
        &self,
        method: Method,
        url: &str,
        body: Option<bytes::Bytes>,
    ) -> Result<bytes::Bytes, Failure> {
        let mut req = self.http.request(method, url);
        if let Some(key) = &self.api_key {
            req = req.bearer_auth(key);
        }
        if let Some(b) = body {
            req = req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(b);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after);
        let bytes = resp.bytes().await?;
        if status.is_success() {
            return Ok(bytes);
        }
        Err(Failure {
            err: Error::Api(problem(status.as_u16(), &bytes)),
            retry_after,
        })
    }
}

/// How a [`Client::call_full`] went.
#[derive(Debug)]
struct Call {
    res: Result<bytes::Bytes>,
    /// An earlier, failed attempt may have reached the server.
    maybe_done: bool,
    /// Attempts made.
    attempts: u32,
    /// Some attempt, the last included, may have reached the server.
    reached: bool,
}

/// The task with a generated UUIDv7 `task_id` if it has none, whatever the
/// retry setting.
fn ensure_id(task: &TaskCreate) -> Cow<'_, TaskCreate> {
    if task.task_id.as_deref().is_some_and(|id| !id.is_empty()) {
        return Cow::Borrowed(task);
    }
    Cow::Owned(TaskCreate {
        task_id: Some(uuid_v7()),
        ..task.clone()
    })
}

/// The checks `create_tasks` makes before sending.
fn check_batch(tasks: &[TaskCreate]) -> Result<()> {
    if tasks.iter().any(|t| t.create_queue.is_some()) {
        return Err(Error::InvalidArgument(
            "TaskCreate.create_queue is not allowed in a batch; use create_tasks_with_queue".into(),
        ));
    }
    for (i, t) in tasks.iter().enumerate() {
        check_task(t).map_err(|m| Error::InvalidArgument(format!("tasks[{i}]: {m}")))?;
    }
    Ok(())
}

fn missing_result() -> BatchError {
    BatchError {
        code: "internal".into(),
        detail: "no result for this item".into(),
    }
}

/// A batch item to save to the fallback store.
struct Deferral<'a> {
    queue: &'a str,
    task: &'a TaskCreate,
    create_queue: Option<&'a QueueConfig>,
    first_attempt: chrono::DateTime<Utc>,
    attempts: u32,
    may_have_applied: bool,
}

fn decode<T: DeserializeOwned>(bytes: bytes::Bytes) -> Result<T> {
    let data: &[u8] = if bytes.is_empty() { b"{}" } else { &bytes };
    serde_json::from_slice(data).map_err(Error::Decode)
}

/// Rejects mutually exclusive fields before anything is sent.
fn check_task(t: &TaskCreate) -> std::result::Result<(), String> {
    let pairs = [
        (
            t.body.is_some() && t.json_body.is_some(),
            "body or json_body",
        ),
        (t.url.is_some() && t.path.is_some(), "url or path"),
        (
            t.schedule_time.is_some() && t.delay_seconds.is_some(),
            "schedule_time or delay_seconds",
        ),
        (
            t.expires_at.is_some() && t.expire_after_seconds.is_some(),
            "expires_at or expire_after_seconds",
        ),
    ];
    match pairs.iter().find(|(both, _)| *both) {
        Some((_, which)) => Err(format!("set {which}, not both")),
        None => Ok(()),
    }
}

fn problem(status: u16, body: &[u8]) -> ApiError {
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct Problem {
        code: String,
        detail: String,
        title: String,
    }
    match serde_json::from_slice::<Problem>(body) {
        Ok(p) if !p.code.is_empty() => ApiError {
            status,
            code: p.code,
            detail: if p.detail.is_empty() {
                p.title
            } else {
                p.detail
            },
        },
        _ => ApiError {
            status,
            code: "internal".into(),
            detail: String::from_utf8_lossy(body).trim().to_owned(),
        },
    }
}

/// Characters escaped in a path segment: everything but unreserved and the
/// sub-delims Go's `url.PathEscape` keeps. `/` is escaped, so folder-style
/// queue names (`tenants/acme`) stay one segment.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b',')
    .remove(b';')
    .remove(b'=')
    .remove(b':')
    .remove(b'@');

pub(crate) fn esc(s: &str) -> String {
    utf8_percent_encode(s, SEGMENT).to_string()
}

fn with_query<Q: Serialize>(path: &str, q: &Q) -> Result<String> {
    let qs = serde_urlencoded::to_string(q).map_err(|e| Error::InvalidArgument(e.to_string()))?;
    Ok(if qs.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{qs}")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_like_go_path_escape() {
        assert_eq!(esc("tenants/acme"), "tenants%2Facme");
        assert_eq!(esc("a b?c#d"), "a%20b%3Fc%23d");
        assert_eq!(esc("q:1@x~y"), "q:1@x~y");
    }

    #[test]
    fn base_url_defaults_and_trims() {
        assert_eq!(Client::new("k").base_url(), DEFAULT_BASE_URL);
        let c = Client::builder().base_url("  ").build().unwrap();
        assert_eq!(c.base_url(), DEFAULT_BASE_URL);
        let c = Client::builder()
            .base_url("http://localhost:8080/")
            .build()
            .unwrap();
        assert_eq!(c.base_url(), "http://localhost:8080");
    }

    #[test]
    fn query_strings() {
        let p = ListTasksParams {
            state: Some(TaskState::Expired),
            page_size: Some(10),
            view: Some(TaskView::Full),
            ..Default::default()
        };
        assert_eq!(
            with_query("/t", &p).unwrap(),
            "/t?state=expired&view=full&page_size=10"
        );
        assert_eq!(with_query("/t", &ListTasksParams::default()).unwrap(), "/t");
    }

    #[test]
    fn problem_parsing() {
        let e = problem(
            404,
            br#"{"code":"not_found","detail":"no such task","status":404}"#,
        );
        assert_eq!(
            (e.status, e.code.as_str(), e.detail.as_str()),
            (404, "not_found", "no such task")
        );
        let e = problem(400, br#"{"code":"invalid_argument","title":"Bad Request"}"#);
        assert_eq!(e.detail, "Bad Request");
        let e = problem(502, b"bad gateway\n");
        assert_eq!(
            (e.code.as_str(), e.detail.as_str()),
            ("internal", "bad gateway")
        );
    }
}
