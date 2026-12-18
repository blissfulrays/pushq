use std::time::Duration;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Method;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{ApiError, Error, Result};
use crate::types::*;

/// The hosted pushq API, used unless you set a base URL.
pub const DEFAULT_BASE_URL: &str = "https://api.pushqueue.dev";

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// A pushq API client. Cheap to clone; clones share one connection pool.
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
}

/// Configures a [`Client`]. Start with [`Client::builder`].
#[derive(Debug, Default)]
pub struct ClientBuilder {
    base_url: Option<String>,
    api_key: Option<String>,
    timeout: Option<Duration>,
    http: Option<reqwest::Client>,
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
        Ok(Client {
            base_url: base,
            api_key: self.api_key,
            http,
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

    /// Starts configuring a client: base URL, API key, timeout, HTTP client.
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
            Method::PUT,
            &format!("/v1/queues/{}", esc(name)),
            Some(config),
        )
        .await
    }

    /// Creates a queue; fails with `already_exists` if it exists.
    pub async fn create_queue(&self, name: &str, config: &QueueConfig) -> Result<Queue> {
        #[derive(Serialize)]
        struct Body<'a> {
            name: &'a str,
            #[serde(flatten)]
            config: &'a QueueConfig,
        }
        self.send(Method::POST, "/v1/queues", Some(&Body { name, config }))
            .await
    }

    pub async fn get_queue(&self, name: &str) -> Result<Queue> {
        self.send(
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
            Method::PATCH,
            &format!("/v1/queues/{}", esc(name)),
            Some(patch),
        )
        .await
    }

    /// Lists queues, one page at a time. Requires an admin-role key.
    pub async fn list_queues(&self, params: &ListQueuesParams) -> Result<QueuePage> {
        self.send(Method::GET, &with_query("/v1/queues", params)?, None::<&()>)
            .await
    }

    pub async fn delete_queue(&self, name: &str) -> Result<()> {
        self.send_empty(Method::DELETE, &format!("/v1/queues/{}", esc(name)))
            .await
    }

    pub async fn pause_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Method::POST,
            &format!("/v1/queues/{}:pause", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Resumes a paused queue; also ends a Retry-After cooldown early.
    pub async fn resume_queue(&self, name: &str) -> Result<Queue> {
        self.send(
            Method::POST,
            &format!("/v1/queues/{}:resume", esc(name)),
            None::<&()>,
        )
        .await
    }

    /// Deletes every task created up to now.
    pub async fn purge_queue(&self, name: &str) -> Result<Queue> {
        self.send(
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
        self.send(Method::GET, &path, None::<&()>).await
    }

    // --- tasks ---

    pub async fn create_task(&self, queue: &str, task: &TaskCreate) -> Result<Task> {
        self.send(
            Method::POST,
            &format!("/v1/queues/{}/tasks", esc(queue)),
            Some(task),
        )
        .await
    }

    /// Enqueues up to 500 tasks in one request. Not atomic: each item
    /// succeeds or fails on its own, and results come back in order.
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
        if tasks.iter().any(|t| t.create_queue.is_some()) {
            return Err(Error::InvalidArgument(
                "TaskCreate.create_queue is not allowed in a batch; use create_tasks_with_queue"
                    .into(),
            ));
        }
        #[derive(Serialize)]
        struct Body<'a> {
            tasks: &'a [TaskCreate],
            #[serde(skip_serializing_if = "Option::is_none")]
            create_queue: Option<&'a QueueConfig>,
        }
        #[derive(serde::Deserialize)]
        struct Out {
            #[serde(default)]
            results: Vec<BatchResult>,
        }
        let out: Out = self
            .send(
                Method::POST,
                &format!("/v1/queues/{}/tasks:batch", esc(queue)),
                Some(&Body {
                    tasks,
                    create_queue,
                }),
            )
            .await?;
        Ok(out.results)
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
        self.send(Method::GET, &path, None::<&()>).await
    }

    /// Lists a queue's tasks, one page at a time.
    pub async fn list_tasks(&self, queue: &str, params: &ListTasksParams) -> Result<TaskPage> {
        let path = with_query(&format!("/v1/queues/{}/tasks", esc(queue)), params)?;
        self.send(Method::GET, &path, None::<&()>).await
    }

    pub async fn delete_task(&self, queue: &str, id: &str) -> Result<()> {
        self.send_empty(
            Method::DELETE,
            &format!("/v1/queues/{}/tasks/{}", esc(queue), esc(id)),
        )
        .await
    }

    /// Delivers a task now, bypassing rate limits and a paused queue.
    pub async fn run_task(&self, queue: &str, id: &str) -> Result<Task> {
        let path = format!("/v1/queues/{}/tasks/{}:run", esc(queue), esc(id));
        self.send(Method::POST, &path, None::<&()>).await
    }

    /// Every delivery attempt for a task, oldest first.
    pub async fn list_attempts(&self, queue: &str, id: &str) -> Result<Vec<Attempt>> {
        #[derive(serde::Deserialize)]
        struct Out {
            #[serde(default)]
            attempts: Vec<Attempt>,
        }
        let path = format!("/v1/queues/{}/tasks/{}/attempts", esc(queue), esc(id));
        let out: Out = self.send(Method::GET, &path, None::<&()>).await?;
        Ok(out.attempts)
    }

    // --- plumbing ---

    async fn send<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<T> {
        let bytes = self.raw(method, path, body).await?;
        let data: &[u8] = if bytes.is_empty() { b"{}" } else { &bytes };
        serde_json::from_slice(data).map_err(Error::Decode)
    }

    async fn send_empty(&self, method: Method, path: &str) -> Result<()> {
        self.raw(method, path, None::<&()>).await.map(drop)
    }

    async fn raw<B: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<bytes::Bytes> {
        let mut req = self
            .http
            .request(method, format!("{}{}", self.base_url, path));
        if let Some(key) = &self.api_key {
            req = req.bearer_auth(key);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let bytes = resp.bytes().await?;
        if status.is_success() {
            return Ok(bytes);
        }
        Err(Error::Api(problem(status.as_u16(), &bytes)))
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

fn esc(s: &str) -> String {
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
