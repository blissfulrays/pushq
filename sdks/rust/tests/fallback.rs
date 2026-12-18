//! The fallback store against a mock server and a real DirectoryStore.

mod common;

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::*;
use pushq::fallback::{Record, record_key};
use pushq::*;
use serde_json::{Value, json};
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// A tiny retry budget so deferrals happen fast.
fn fast() -> RetryConfig {
    RetryConfig {
        max_elapsed: Duration::from_millis(200),
        initial_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    }
}

fn problem(status: u16, code: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .insert_header("content-type", "application/problem+json")
        .set_body_json(json!({"code": code, "detail": "nope", "status": status}))
}

fn task_json(id: &str) -> Value {
    json!({"id": id, "queue": "q", "state": "pending"})
}

/// Answers creates with 201 and the task, echoing the task_id.
struct Created;

impl Respond for Created {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
        let id = body["task_id"].as_str().unwrap_or("server-id");
        ResponseTemplate::new(201).set_body_json(task_json(id))
    }
}

/// [`Created`], slowly.
struct SlowCreated;

impl Respond for SlowCreated {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        Created.respond(req).set_delay(Duration::from_millis(30))
    }
}

/// 503 while `down`, else like [`Created`].
struct Switch(Arc<AtomicBool>);

impl Respond for Switch {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        if self.0.load(Ordering::SeqCst) {
            problem(503, "unavailable")
        } else {
            Created.respond(req)
        }
    }
}

async fn mock(srv: &MockServer, verb: &str, resp: impl Respond + 'static) {
    Mock::given(method(verb))
        .and(path_regex(".*"))
        .respond_with(resp)
        .mount(srv)
        .await;
}

async fn posts(srv: &MockServer) -> Vec<Request> {
    srv.received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.method.as_str() == "POST")
        .collect()
}

struct Setup {
    pq: Client,
    store: Arc<DirectoryStore>,
    events: Events,
    _dir: TempDir,
}

fn setup(uri: &str, tune: impl FnOnce(Fallback) -> Fallback) -> Setup {
    setup_with(uri, fast(), tune)
}

fn setup_with(uri: &str, retry: RetryConfig, tune: impl FnOnce(Fallback) -> Fallback) -> Setup {
    let dir = TempDir::new();
    let store = Arc::new(DirectoryStore::new(dir.path()).unwrap());
    let events = Events::default();
    let fb = events.attach(tune(Fallback::new(store.clone()).auto_flush(false)));
    let pq = Client::builder()
        .base_url(uri)
        .api_key("pq_secret_key")
        .retry(retry)
        .fallback(fb)
        .build()
        .unwrap();
    Setup {
        pq,
        store,
        events,
        _dir: dir,
    }
}

async fn records(store: &dyn Store) -> Vec<(Record, Vec<u8>)> {
    let mut out = Vec::new();
    for k in store.list().await.unwrap() {
        let data = store.get(&k).await.unwrap().unwrap();
        out.push((Record::from_json(&data).unwrap(), data));
    }
    out
}

fn closed_port() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    drop(l);
    url
}

fn is_uuid_v7(s: &str) -> bool {
    s.len() == 36 && s.as_bytes()[14] == b'7'
}

// --- record format ---

#[test]
fn fixture_parses_and_keys_match() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../testdata/fallback");
    let data = std::fs::read(format!("{dir}/record-v1.json")).unwrap();
    let key = std::fs::read_to_string(format!("{dir}/record-v1.key")).unwrap();
    let rec = Record::from_json(&data).unwrap();
    assert_eq!(rec.key(), key.trim());
    assert_eq!(
        record_key(
            "https://api.pushqueue.dev",
            "emails/welcome",
            "019b3a1e-6c2f-7d4a-9b1e-2f6a8c0d4e51"
        ),
        key.trim()
    );
    assert_eq!(rec.queue, "emails/welcome");
    assert_eq!(rec.attempts, 4);
    assert!(rec.may_have_applied);
    assert_eq!(
        rec.request["create_queue"]["target"]["base_url"],
        "https://app.example.com"
    );

    // Round trip: an equivalent object.
    let back: Value = serde_json::from_slice(&rec.to_json()).unwrap();
    let orig: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(back, orig);
    assert_eq!(rec.info().key, key.trim());
}

#[test]
fn unknown_fields_ignored_other_versions_rejected() {
    let r = record("http://x", "q", "t1", json!({"future_field": {"a": 1}}));
    assert_eq!(r.task_id, "t1");
    for v in [json!(2), json!(0), json!("1"), Value::Null] {
        let mut j: Value = serde_json::from_slice(&r.to_json()).unwrap();
        j["v"] = v.clone();
        assert!(
            Record::from_json(j.to_string().as_bytes()).is_err(),
            "v={v}"
        );
    }
    assert!(Record::from_json(b"not json").is_err());
}

// --- DirectoryStore ---

#[tokio::test]
async fn directory_store_contract() {
    let dir = TempDir::new();
    let store = DirectoryStore::new(dir.path()).unwrap();
    check_store(&store).await;
}

#[cfg(unix)]
#[tokio::test]
async fn directory_store_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new();
    let path = dir.path().join("nested/store");
    let store = DirectoryStore::new(&path).unwrap();
    store.put("abcd", b"{}").await.unwrap();
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&path), 0o700);
    assert_eq!(mode(&path.join("abcd.json")), 0o600);
    assert!(
        store
            .try_claim("abcd", "o", Duration::from_secs(5))
            .await
            .unwrap()
    );
    assert_eq!(mode(&path.join("abcd.lock")), 0o600);
}

#[tokio::test]
async fn directory_store_writes_atomically_and_ignores_temp_files() {
    let dir = TempDir::new();
    let store = DirectoryStore::new(dir.path()).unwrap();
    std::fs::write(dir.path().join(".abcd.0123456789abcdef.tmp"), b"{partial").unwrap();
    std::fs::write(dir.path().join("abcd.lock"), b"{}").unwrap();
    assert!(store.list().await.unwrap().is_empty());

    store.put("abcd", &vec![b'x'; 100_000]).await.unwrap();
    // Readers only ever see complete contents while it's replaced.
    let writer = {
        let store = store.clone();
        tokio::spawn(async move {
            for i in 0..30u8 {
                store
                    .put("abcd", &vec![b'a' + (i % 26); 100_000])
                    .await
                    .unwrap();
            }
        })
    };
    while !writer.is_finished() {
        let data = store.get("abcd").await.unwrap().unwrap();
        assert_eq!(data.len(), 100_000);
        assert!(data.iter().all(|&c| c == data[0]));
    }
    writer.await.unwrap();
    // No temp files left behind (besides the one we planted).
    let temps = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp")
        })
        .count();
    assert_eq!(temps, 1);
    assert_eq!(store.list().await.unwrap(), ["abcd"]);
}

#[tokio::test]
async fn directory_store_limits() {
    let dir = TempDir::new();
    let store = DirectoryStore::new(dir.path()).unwrap().max_records(2);
    store.put("aaaa", b"1").await.unwrap();
    store.put("bbbb", b"2").await.unwrap();
    let err = store.put("cccc", b"3").await.unwrap_err();
    assert!(err.is_full(), "{err}");
    store.put("aaaa", b"replaced").await.unwrap(); // replacing is fine

    let dir2 = TempDir::new();
    let store = DirectoryStore::new(dir2.path()).unwrap().max_bytes(10);
    store.put("aaaa", b"12345").await.unwrap();
    assert!(store.put("bbbb", b"123456").await.unwrap_err().is_full());
    store.put("bbbb", b"12345").await.unwrap();
    store.put("aaaa", b"1234567890").await.unwrap();
}

#[tokio::test]
async fn directory_store_unreadable_lock_expires_after_a_lease() {
    let dir = TempDir::new();
    let store = DirectoryStore::new(dir.path()).unwrap();
    // A half-written lock is held until it's older than the lease.
    std::fs::write(dir.path().join("abcd.lock"), b"").unwrap();
    assert!(
        !store
            .try_claim("abcd", "o", Duration::from_secs(60))
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        store
            .try_claim("abcd", "o", Duration::from_millis(1))
            .await
            .unwrap()
    );
}

// --- enqueue ---

#[tokio::test]
async fn enqueue_created() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f);
    let res = s.pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert_eq!(res.status(), EnqueueStatus::Created);
    assert!(res.task().is_some() && res.error().is_none());
    assert!(is_uuid_v7(res.task_id()), "{}", res.task_id());
    assert_eq!(s.pq.pending_count().await.unwrap(), 0);
    assert!(s.events.all().is_empty());
}

#[tokio::test]
async fn enqueue_defers_on_503_with_absolute_timing() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let s = setup(&srv.uri(), |f| f);
    let before = chrono::Utc::now();
    let res =
        s.pq.enqueue(
            "tenants/acme",
            &TaskCreate {
                delay_seconds: Some(3600.0),
                expire_after_seconds: Some(7200.0),
                json_body: Some(json!({"secret": "body"})),
                ..TaskCreate::to_path("/x")
            },
        )
        .await
        .unwrap();
    let EnqueueResult::Deferred { task_id, error } = &res else {
        panic!("{res:?}")
    };
    assert_eq!(error.status(), Some(503));
    assert!(is_uuid_v7(task_id));
    assert!(posts(&srv).await.len() > 1, "retried first");

    let recs = records(&*s.store).await;
    assert_eq!(recs.len(), 1);
    let (rec, raw) = &recs[0];
    assert_eq!(rec.task_id, *task_id);
    assert_eq!(rec.queue, "tenants/acme");
    assert_eq!(rec.base_url, srv.uri());
    assert_eq!(rec.request["task_id"], task_id.as_str());
    assert!(rec.may_have_applied);
    assert!(rec.attempts > 1);
    assert_eq!(rec.last_error, "503 unavailable");
    assert!(rec.request.get("delay_seconds").is_none());
    assert!(rec.request.get("expire_after_seconds").is_none());
    let at = |f: &str| {
        chrono::DateTime::parse_from_rfc3339(rec.request[f].as_str().unwrap())
            .unwrap()
            .with_timezone(&chrono::Utc)
    };
    let sched = (at("schedule_time") - before).num_milliseconds();
    assert!((3_599_999..3_605_000).contains(&sched), "{sched}");
    let exp = (at("expires_at") - before).num_milliseconds();
    assert!((7_199_999..7_205_000).contains(&exp), "{exp}");
    assert!(
        rec.request["schedule_time"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );

    let raw = String::from_utf8_lossy(raw);
    assert!(!raw.contains("pq_secret_key"), "API key stored");
    assert!(!rec.last_error.contains("secret"));
    assert_eq!(s.events.count("deferred "), 1);
}

#[tokio::test]
async fn enqueue_defers_on_connection_refused() {
    let s = setup(&closed_port(), |f| f);
    let res = s.pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(res.is_deferred());
    assert!(matches!(res.error(), Some(Error::Http(_))));
    let recs = records(&*s.store).await;
    assert!(!recs[0].0.may_have_applied, "never reached the server");
    assert_eq!(recs[0].0.last_error, "connection failed");
}

#[tokio::test]
async fn enqueue_defers_on_timeout() {
    let srv = MockServer::start().await;
    mock(
        &srv,
        "POST",
        ResponseTemplate::new(201).set_delay(Duration::from_secs(2)),
    )
    .await;
    let dir = TempDir::new();
    let store = DirectoryStore::new(dir.path()).unwrap();
    let pq = Client::builder()
        .base_url(srv.uri())
        .timeout(Duration::from_millis(50))
        .retry(fast())
        .fallback(Fallback::new(store.clone()).auto_flush(false))
        .build()
        .unwrap();
    let res = pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(res.is_deferred());
    let recs = records(&store).await;
    assert!(recs[0].0.may_have_applied);
    assert_eq!(recs[0].0.last_error, "timeout");
}

#[tokio::test]
async fn enqueue_does_not_defer_client_errors() {
    for (status, code) in [
        (400, "invalid_argument"),
        (401, "unauthenticated"),
        (404, "not_found"),
        (409, "already_exists"),
    ] {
        let srv = MockServer::start().await;
        mock(&srv, "POST", problem(status, code)).await;
        let s = setup(&srv.uri(), |f| f);
        let err =
            s.pq.enqueue("q", &TaskCreate::to_path("/x"))
                .await
                .unwrap_err();
        assert_eq!(err.status(), Some(status));
        assert_eq!(posts(&srv).await.len(), 1, "{status}: no retries");
        assert_eq!(s.pq.pending_count().await.unwrap(), 0, "{status}");
        assert!(s.events.all().is_empty());
    }
    // Validation fails before anything is sent.
    let srv = MockServer::start().await;
    let s = setup(&srv.uri(), |f| f);
    let err =
        s.pq.enqueue(
            "q",
            &TaskCreate {
                body: Some(b"x".to_vec()),
                json_body: Some(json!(1)),
                ..TaskCreate::to_path("/x")
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)));
    assert!(posts(&srv).await.is_empty());
}

#[tokio::test]
async fn cancelled_enqueue_saves_nothing() {
    let srv = MockServer::start().await;
    mock(
        &srv,
        "POST",
        problem(503, "unavailable").set_delay(Duration::from_millis(500)),
    )
    .await;
    let s = setup_with(
        &srv.uri(),
        RetryConfig {
            max_elapsed: Duration::from_secs(5),
            ..fast()
        },
        |f| f,
    );
    let res = tokio::time::timeout(
        Duration::from_millis(100),
        s.pq.enqueue("q", &TaskCreate::to_path("/x")),
    )
    .await;
    assert!(res.is_err(), "cancelled");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(s.pq.pending_count().await.unwrap(), 0);
}

/// A store whose writes fail after the first `ok` ones.
struct FlakyStore {
    inner: DirectoryStore,
    ok: usize,
    puts: AtomicUsize,
}

impl Store for FlakyStore {
    fn put<'a>(&'a self, key: &'a str, data: &'a [u8]) -> StoreFuture<'a, ()> {
        if self.puts.fetch_add(1, Ordering::SeqCst) >= self.ok {
            return Box::pin(async { Err(StoreError::Full("test".into())) });
        }
        self.inner.put(key, data)
    }
    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn list(&self) -> StoreFuture<'_, Vec<String>> {
        self.inner.list()
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn try_claim<'a>(
        &'a self,
        key: &'a str,
        owner: &'a str,
        lease: Duration,
    ) -> StoreFuture<'a, bool> {
        self.inner.try_claim(key, owner, lease)
    }
    fn release<'a>(&'a self, key: &'a str, owner: &'a str) -> StoreFuture<'a, ()> {
        self.inner.release(key, owner)
    }
}

fn flaky(dir: &TempDir, ok: usize) -> FlakyStore {
    FlakyStore {
        inner: DirectoryStore::new(dir.path()).unwrap(),
        ok,
        puts: AtomicUsize::new(0),
    }
}

#[tokio::test]
async fn store_failure_returns_the_original_error() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let dir = TempDir::new();
    let events = Events::default();
    let pq = Client::builder()
        .base_url(srv.uri())
        .retry(fast())
        .fallback(events.attach(Fallback::new(flaky(&dir, 0)).auto_flush(false)))
        .build()
        .unwrap();
    let err = pq
        .enqueue("q", &TaskCreate::to_path("/x"))
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(
        events.all(),
        ["error pushq: fallback store: store full: test"]
    );
    assert_eq!(pq.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn enqueue_tasks_rolls_back_when_a_save_fails() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let dir = TempDir::new();
    let events = Events::default();
    let pq = Client::builder()
        .base_url(srv.uri())
        .retry(fast())
        .fallback(events.attach(Fallback::new(flaky(&dir, 2)).auto_flush(false)))
        .build()
        .unwrap();
    let tasks: Vec<_> = (0..4)
        .map(|i| TaskCreate::to_path(format!("/{i}")))
        .collect();
    let err = pq.enqueue_tasks("q", &tasks).await.unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(
        pq.pending_count().await.unwrap(),
        0,
        "saved records removed"
    );
    assert_eq!(events.count("deferred "), 0);
    assert_eq!(events.count("error "), 1);
}

#[tokio::test]
async fn without_a_store_enqueue_is_create_task() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let pq = Client::builder()
        .base_url(srv.uri())
        .retry(fast())
        .build()
        .unwrap();
    let err = pq
        .enqueue("q", &TaskCreate::to_path("/x"))
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(pq.pending_count().await.unwrap(), 0);
    assert_eq!(pq.flush().await, FlushReport::default());
    assert!(
        pq.enqueue_tasks("q", &[TaskCreate::to_path("/x")])
            .await
            .is_err()
    );

    let srv = MockServer::start().await;
    mock(&srv, "POST", Created).await;
    let pq = Client::builder()
        .base_url(srv.uri())
        .no_retry()
        .build()
        .unwrap();
    let res = pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(res.is_created());
    // A task_id even with retries off.
    let body: Value = serde_json::from_slice(&posts(&srv).await[0].body).unwrap();
    assert!(is_uuid_v7(body["task_id"].as_str().unwrap()), "{body}");
}

#[tokio::test]
async fn task_id_generated_with_retries_off() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(502, "internal")).await;
    let s = setup_with(&srv.uri(), RetryConfig::DISABLED, |f| f);
    let res = s.pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(is_uuid_v7(res.task_id()));
    assert_eq!(posts(&srv).await.len(), 1);
    let recs = records(&*s.store).await;
    assert_eq!(recs[0].0.attempts, 1);
    assert_eq!(recs[0].0.task_id, res.task_id());

    // A caller's own ID is kept.
    let res =
        s.pq.enqueue(
            "q",
            &TaskCreate {
                task_id: Some("mine".into()),
                ..TaskCreate::to_path("/x")
            },
        )
        .await
        .unwrap();
    assert_eq!(res.task_id(), "mine");
}

#[tokio::test]
async fn enqueue_tasks_whole_request_failure() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let s = setup(&srv.uri(), |f| f);
    let tasks = vec![
        TaskCreate::to_path("/a"),
        TaskCreate {
            task_id: Some("b".into()),
            delay_seconds: Some(60.0),
            ..TaskCreate::to_path("/b")
        },
    ];
    let res =
        s.pq.enqueue_tasks_with_queue(
            "q",
            &tasks,
            &QueueConfig {
                dead_letter_queue: Some("dlq".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(res.len(), 2);
    assert!(res.iter().all(|r| r.status() == EnqueueStatus::Deferred));
    assert!(is_uuid_v7(res[0].task_id()));
    assert_eq!(res[1].task_id(), "b");
    assert_eq!(res[0].error().unwrap().code, "unavailable");

    let recs = records(&*s.store).await;
    assert_eq!(recs.len(), 2);
    for (rec, _) in &recs {
        assert_eq!(rec.request["create_queue"]["dead_letter_queue"], "dlq");
        assert_eq!(rec.request["task_id"], rec.task_id.as_str());
        assert!(rec.request.get("delay_seconds").is_none());
    }
    assert_eq!(s.events.count("deferred "), 2);

    // A non-deferrable whole-request failure is an error.
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(400, "invalid_argument")).await;
    let s = setup(&srv.uri(), |f| f);
    assert!(s.pq.enqueue_tasks("q", &tasks).await.is_err());
    assert_eq!(s.pq.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn enqueue_tasks_item_internal_errors_are_saved() {
    let srv = MockServer::start().await;
    mock(
        &srv,
        "POST",
        ResponseTemplate::new(200).set_body_json(json!({"results": [
            {"index": 0, "task": task_json("a")},
            {"index": 1, "error": {"code": "internal", "detail": "db hiccup"}},
            {"index": 2, "error": {"code": "invalid_argument", "detail": "bad"}},
        ]})),
    )
    .await;
    let s = setup(&srv.uri(), |f| f);
    let tasks = vec![
        TaskCreate::to_path("/a"),
        TaskCreate::to_path("/b"),
        TaskCreate::to_path("/c"),
    ];
    let res = s.pq.enqueue_tasks("q", &tasks).await.unwrap();
    let statuses: Vec<_> = res.iter().map(|r| r.status()).collect();
    assert_eq!(
        statuses,
        [
            EnqueueStatus::Created,
            EnqueueStatus::Deferred,
            EnqueueStatus::Failed
        ]
    );
    assert_eq!(res[2].error().unwrap().code, "invalid_argument");
    let recs = records(&*s.store).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].0.task_id, res[1].task_id());
    assert!(recs[0].0.may_have_applied);
    assert!(recs[0].0.request.get("create_queue").is_none());
}

// --- flusher ---

#[tokio::test]
async fn flush_delivers_and_removes() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f);
    let rec = record(
        &srv.uri(),
        "tenants/acme",
        "t1",
        json!({"request": {"task_id": "t1", "path": "/x", "schedule_time": "2030-01-01T00:00:00Z"}}),
    );
    put_record(&*s.store, &rec).await;
    let r = s.pq.flush().await;
    assert_eq!(
        (r.delivered, r.dropped, r.remaining, r.errors),
        (1, 0, 0, 0)
    );
    let p = posts(&srv).await;
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].url.path(), "/v1/queues/tenants%2Facme/tasks");
    let body: Value = serde_json::from_slice(&p[0].body).unwrap();
    assert_eq!(body, rec.request);
    assert_eq!(
        p[0].headers.get("authorization").unwrap(),
        "Bearer pq_secret_key"
    );
    assert_eq!(s.pq.pending_count().await.unwrap(), 0);
    assert_eq!(s.events.all(), ["delivered t1 task=true existed=false"]);
}

#[tokio::test]
async fn flush_stops_on_deferrable_failure() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let s = setup(&srv.uri(), |f| f);
    for id in ["t1", "t2", "t3"] {
        put_record(&*s.store, &record(&srv.uri(), "q", id, json!({}))).await;
    }
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.dropped, r.remaining), (0, 0, 3));
    assert_eq!(posts(&srv).await.len(), 1, "one attempt, then stop");
    let recs = records(&*s.store).await;
    let tried: Vec<_> = recs.iter().filter(|(r, _)| r.attempts == 2).collect();
    assert_eq!(tried.len(), 1);
    assert_eq!(tried[0].0.last_error, "503 unavailable");
    assert!(tried[0].0.may_have_applied);
    // Claims were released.
    for (rec, _) in &recs {
        assert!(
            s.store
                .try_claim(&rec.key(), "other", Duration::from_secs(1))
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn flush_keeps_records_on_401() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(401, "unauthenticated")).await;
    let s = setup(&srv.uri(), |f| f);
    for id in ["t1", "t2"] {
        put_record(&*s.store, &record(&srv.uri(), "q", id, json!({}))).await;
    }
    let r = s.pq.flush().await;
    assert_eq!(
        (r.delivered, r.dropped, r.remaining, r.errors),
        (0, 0, 2, 1)
    );
    assert_eq!(posts(&srv).await.len(), 1);
    assert_eq!(s.events.count("error "), 1);
    assert_eq!(s.pq.pending_count().await.unwrap(), 2);
}

#[tokio::test]
async fn flush_keeps_records_on_unknown_failures() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(501, "unimplemented")).await;
    let s = setup(&srv.uri(), |f| f);
    for id in ["t1", "t2"] {
        put_record(&*s.store, &record(&srv.uri(), "q", id, json!({}))).await;
    }
    let r = s.pq.flush().await;
    assert_eq!(
        (r.delivered, r.dropped, r.remaining, r.errors),
        (0, 0, 2, 1)
    );
    assert_eq!(posts(&srv).await.len(), 1, "stopped");
}

#[tokio::test]
async fn flush_drops_rejected_records() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path_regex("/queues/q1/"))
        .respond_with(problem(400, "invalid_argument"))
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .and(path_regex("/queues/q2/"))
        .respond_with(problem(404, "not_found"))
        .mount(&srv)
        .await;
    let s = setup(&srv.uri(), |f| f);
    put_record(&*s.store, &record(&srv.uri(), "q1", "t1", json!({}))).await;
    put_record(&*s.store, &record(&srv.uri(), "q2", "t2", json!({}))).await;
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.dropped, r.remaining), (0, 2, 0));
    let mut ev = s.events.all();
    ev.sort();
    assert_eq!(
        ev,
        [
            "dropped t1 rejected: invalid_argument",
            "dropped t2 rejected: not_found"
        ]
    );
}

#[tokio::test]
async fn flush_drops_expired_and_old_records() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f.max_age(Duration::from_secs(3600)));
    let old = (chrono::Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
    put_record(
        &*s.store,
        &record(
            &srv.uri(),
            "q",
            "expired",
            json!({"request": {"task_id": "expired", "url": "http://x/", "expires_at": "2020-01-01T00:00:00Z"}}),
        ),
    )
    .await;
    put_record(
        &*s.store,
        &record(&srv.uri(), "q", "old", json!({"saved_at": old})),
    )
    .await;
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.dropped, r.remaining), (0, 2, 0));
    assert!(posts(&srv).await.is_empty());
    let mut ev = s.events.all();
    ev.sort();
    assert_eq!(ev, ["dropped expired expired", "dropped old max_age"]);
}

#[tokio::test]
async fn flush_dedup_guard_checks_first() {
    let srv = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/tasks/exists$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(task_json("exists")))
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/tasks/missing$"))
        .respond_with(problem(404, "not_found"))
        .mount(&srv)
        .await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f.dedup_check_after(Duration::from_secs(60)));
    let saved = (chrono::Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
    for id in ["exists", "missing"] {
        put_record(
            &*s.store,
            &record(
                &srv.uri(),
                "q",
                id,
                json!({"saved_at": saved, "may_have_applied": true}),
            ),
        )
        .await;
    }
    // A record that can't have been applied isn't looked up.
    put_record(
        &*s.store,
        &record(&srv.uri(), "q", "fresh", json!({"saved_at": saved})),
    )
    .await;
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.remaining), (3, 0));
    let mut ev = s.events.all();
    ev.sort();
    assert_eq!(
        ev,
        [
            "delivered exists task=true existed=true",
            "delivered fresh task=true existed=false",
            "delivered missing task=true existed=false",
        ]
    );
    let reqs = srv.received_requests().await.unwrap();
    let gets: Vec<_> = reqs.iter().filter(|r| r.method.as_str() == "GET").collect();
    assert_eq!(gets.len(), 2);
    assert_eq!(gets[0].url.query(), Some("view=basic"));
    assert_eq!(posts(&srv).await.len(), 2);
}

#[tokio::test]
async fn flush_dedup_guard_failure_counts_as_send_failure() {
    let srv = MockServer::start().await;
    mock(&srv, "GET", problem(503, "unavailable")).await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f.dedup_check_after(Duration::ZERO));
    put_record(
        &*s.store,
        &record(&srv.uri(), "q", "t1", json!({"may_have_applied": true})),
    )
    .await;
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.remaining), (0, 1));
    assert!(posts(&srv).await.is_empty());
    assert_eq!(records(&*s.store).await[0].0.attempts, 2);
}

#[tokio::test]
async fn flush_treats_already_exists_as_delivered() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(409, "already_exists")).await;
    mock(
        &srv,
        "GET",
        ResponseTemplate::new(200).set_body_json(task_json("t1")),
    )
    .await;
    let s = setup(&srv.uri(), |f| f);
    put_record(&*s.store, &record(&srv.uri(), "q", "t1", json!({}))).await;
    let r = s.pq.flush().await;
    assert_eq!((r.delivered, r.remaining), (1, 0));
    assert_eq!(s.events.all(), ["delivered t1 task=true existed=true"]);
}

#[tokio::test]
async fn flush_skips_other_servers_and_bad_records() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", Created).await;
    let s = setup(&srv.uri(), |f| f);
    put_record(
        &*s.store,
        &record("https://other.example", "q", "t1", json!({})),
    )
    .await;
    s.store.put("badbad", b"{\"v\":2}").await.unwrap();
    s.store.put("garbage", b"not json").await.unwrap();
    let r = s.pq.flush().await;
    assert_eq!(
        (r.delivered, r.dropped, r.remaining, r.errors),
        (0, 0, 3, 2)
    );
    assert!(posts(&srv).await.is_empty());
    assert_eq!(s.pq.pending_count().await.unwrap(), 3);
    assert_eq!(s.events.count("error "), 2);
    // Locks were released.
    assert!(
        s.store
            .try_claim("badbad", "x", Duration::from_secs(1))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn concurrent_flushes_send_each_record_once() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", SlowCreated).await;
    let s = setup(&srv.uri(), |f| f);
    for i in 0..6 {
        put_record(
            &*s.store,
            &record(&srv.uri(), "q", &format!("t{i}"), json!({})),
        )
        .await;
    }
    let other = s.pq.clone();
    let (a, b, c) = tokio::join!(s.pq.flush(), other.flush(), s.pq.flush());
    assert_eq!(a.delivered + b.delivered + c.delivered, 6);
    assert_eq!(posts(&srv).await.len(), 6);
    assert_eq!(s.events.count("delivered "), 6);
}

#[tokio::test]
async fn two_clients_sharing_a_store_send_each_record_once() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", SlowCreated).await;
    let dir = TempDir::new();
    let mk = || {
        Client::builder()
            .base_url(srv.uri())
            .fallback(Fallback::new(DirectoryStore::new(dir.path()).unwrap()).auto_flush(false))
            .build()
            .unwrap()
    };
    let (a, b) = (mk(), mk());
    let store = DirectoryStore::new(dir.path()).unwrap();
    for i in 0..8 {
        put_record(
            &store,
            &record(&srv.uri(), "q", &format!("t{i}"), json!({})),
        )
        .await;
    }
    let (ra, rb) = tokio::join!(a.flush(), b.flush());
    assert_eq!(ra.delivered + rb.delivered, 8);
    assert_eq!(posts(&srv).await.len(), 8);
    assert_eq!(a.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn background_flusher_sends_after_deferral_and_stops_on_shutdown() {
    let srv = MockServer::start().await;
    let down = Arc::new(AtomicBool::new(true));
    mock(&srv, "POST", Switch(down.clone())).await;
    let dir = TempDir::new();
    let events = Events::default();
    let pq = Client::builder()
        .base_url(srv.uri())
        .no_retry()
        .fallback(
            events.attach(
                Fallback::new(DirectoryStore::new(dir.path()).unwrap())
                    .poll_interval(Duration::from_secs(3600)),
            ),
        )
        .build()
        .unwrap();
    let res = pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(res.is_deferred());
    down.store(false, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(10);
    // The record is deleted before on_delivered runs: wait for both.
    while pq.pending_count().await.unwrap() > 0 || events.count("delivered ") == 0 {
        assert!(
            Instant::now() < deadline,
            "background flusher never sent it"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(events.count("delivered "), 1);

    // After shutdown nothing is sent in the background.
    tokio::time::timeout(Duration::from_secs(5), pq.shutdown())
        .await
        .expect("shutdown hangs");
    down.store(true, Ordering::SeqCst);
    assert!(
        pq.enqueue("q", &TaskCreate::to_path("/y"))
            .await
            .unwrap()
            .is_deferred()
    );
    down.store(false, Ordering::SeqCst);
    let before = posts(&srv).await.len();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(posts(&srv).await.len(), before);
    assert_eq!(pq.pending_count().await.unwrap(), 1);
    // An explicit flush still works.
    assert_eq!(pq.flush().await.delivered, 1);
}

#[tokio::test]
async fn background_flusher_backs_off_while_down() {
    let srv = MockServer::start().await;
    let down = Arc::new(AtomicBool::new(true));
    mock(&srv, "POST", Switch(down.clone())).await;
    let dir = TempDir::new();
    let pq = Client::builder()
        .base_url(srv.uri())
        .no_retry()
        .fallback(
            Fallback::new(DirectoryStore::new(dir.path()).unwrap()).poll_interval(Duration::ZERO),
        )
        .build()
        .unwrap();
    assert!(
        pq.enqueue("q", &TaskCreate::to_path("/x"))
            .await
            .unwrap()
            .is_deferred()
    );
    // Passes ~1 s after the deferral, then 1 s and 2 s later: by 3.5 s the
    // original attempt plus two or three flush attempts.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let n = posts(&srv).await.len();
    assert!((3..=4).contains(&n), "{n} requests");
    down.store(false, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(10);
    while pq.pending_count().await.unwrap() > 0 {
        assert!(Instant::now() < deadline, "never sent after recovery");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    pq.shutdown().await;
}

#[test]
fn no_runtime_means_no_background_flusher() {
    let dir = TempDir::new();
    let pq = Client::builder()
        .base_url(closed_port())
        .fallback(Fallback::new(DirectoryStore::new(dir.path()).unwrap()))
        .build()
        .unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        assert_eq!(pq.flush().await, FlushReport::default());
        pq.shutdown().await;
    });
}

#[tokio::test]
async fn callback_panics_are_ignored() {
    let srv = MockServer::start().await;
    mock(&srv, "POST", problem(503, "unavailable")).await;
    let dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let pq = Client::builder()
        .base_url(srv.uri())
        .retry(fast())
        .fallback(
            Fallback::new(DirectoryStore::new(dir.path()).unwrap())
                .auto_flush(false)
                .on_deferred(move |_, _| {
                    c.fetch_add(1, Ordering::SeqCst);
                    panic!("callback bug");
                }),
        )
        .build()
        .unwrap();
    let res = pq.enqueue("q", &TaskCreate::to_path("/x")).await.unwrap();
    assert!(res.is_deferred());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
