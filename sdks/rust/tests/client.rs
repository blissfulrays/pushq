//! Wire format, paths and errors against a mock server.

use chrono::{FixedOffset, TimeZone, Utc};
use pushq::*;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// A mock server answering like pushq: tasks -> 201 task, batch -> results,
/// everything else -> a queue.
async fn recorder() -> (MockServer, Client) {
    let srv = MockServer::start().await;
    Mock::given(path_regex(r":batch$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results": []})))
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(path_regex(r"/tasks"))
        .respond_with(
            ResponseTemplate::new(201)
                .set_body_json(json!({"id": "t1", "queue": "q", "state": "pending"})),
        )
        .with_priority(2)
        .mount(&srv)
        .await;
    Mock::given(path_regex(".*"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name": "q", "state": "running"})),
        )
        .with_priority(3)
        .mount(&srv)
        .await;
    let c = Client::builder()
        .base_url(srv.uri())
        .api_key("test-key")
        .build()
        .unwrap();
    (srv, c)
}

async fn requests(srv: &MockServer) -> Vec<Request> {
    srv.received_requests().await.unwrap()
}

fn body(r: &Request) -> Value {
    serde_json::from_slice(&r.body).unwrap()
}

fn rl_hourly(n: u32) -> RateLimits {
    RateLimits {
        max_dispatches_per_hour: Some(n),
        ..Default::default()
    }
}

#[tokio::test]
async fn paths_auth_and_errors() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/queues/missing/tasks/x:run"))
        .respond_with(
            ResponseTemplate::new(404)
                .insert_header("content-type", "application/problem+json")
                .set_body_json(
                    json!({"code": "not_found", "detail": "no such task", "status": 404}),
                ),
        )
        .mount(&srv)
        .await;
    Mock::given(path_regex(".*"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name": "q1", "state": "paused"})),
        )
        .mount(&srv)
        .await;
    let c = Client::builder()
        .base_url(srv.uri())
        .api_key("test-key")
        .build()
        .unwrap();

    let q = c.pause_queue("q1").await.unwrap();
    assert_eq!(q.state, QueueState::Paused);
    let reqs = requests(&srv).await;
    assert_eq!(
        reqs[0].url.path(),
        "/v1/queues/q1:pause",
        "colon path mangled"
    );
    assert_eq!(
        reqs[0].headers.get("authorization").unwrap(),
        "Bearer test-key"
    );

    // Folder-style names stay one path segment.
    c.get_queue("tenants/acme").await.unwrap();
    assert_eq!(
        requests(&srv).await[1].url.path(),
        "/v1/queues/tenants%2Facme"
    );

    let err = c.run_task("missing", "x").await.unwrap_err();
    assert!(err.is_code("not_found"), "{err}");
    assert_eq!(err.status(), Some(404));
    assert_eq!(err.to_string(), "pushq: not_found (404): no such task");
}

#[tokio::test]
async fn no_api_key_sends_no_auth_header() {
    let (srv, _) = recorder().await;
    let c = Client::builder().base_url(srv.uri()).build().unwrap();
    c.get_queue("q").await.unwrap();
    assert!(
        requests(&srv).await[0]
            .headers
            .get("authorization")
            .is_none()
    );
}

#[derive(serde::Serialize)]
struct SendDm {
    account_id: i64,
    text: String,
    note: Option<String>,
}

#[tokio::test]
async fn task_wire_format() {
    let (srv, c) = recorder().await;
    let t = c
        .create_task(
            "q1",
            &TaskCreate {
                path: Some("/p".into()),
                json_body: Some(json!({"k": "v"})),
                delay_seconds: Some(5.0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((t.id.as_str(), t.state), ("t1", TaskState::Pending));

    let typed = TaskCreate::to_path("/dm")
        .json(&SendDm {
            account_id: 42,
            text: "hi".into(),
            note: None,
        })
        .unwrap();
    c.create_task("q1", &typed).await.unwrap();

    let raw = TaskCreate {
        body: Some(b"hello".to_vec()),
        ..TaskCreate::to_url("https://x.test/a")
    };
    c.create_task("q1", &raw).await.unwrap();

    let at = FixedOffset::east_opt(5 * 3600 + 1800)
        .unwrap()
        .with_ymd_and_hms(2026, 1, 2, 8, 34, 5)
        .unwrap();
    c.create_task(
        "q1",
        &TaskCreate {
            schedule_time: Some(at.into()),
            ..TaskCreate::to_path("/s")
        },
    )
    .await
    .unwrap();

    let reqs = requests(&srv).await;
    assert_eq!(reqs[0].url.path(), "/v1/queues/q1/tasks");
    assert_eq!(
        body(&reqs[0]),
        json!({"path": "/p", "json_body": {"k": "v"}, "delay_seconds": 5.0})
    );
    assert_eq!(
        body(&reqs[1]),
        json!({"path": "/dm", "json_body": {"account_id": 42, "text": "hi", "note": null}})
    );
    assert_eq!(
        body(&reqs[2]),
        json!({"url": "https://x.test/a", "body_base64": "aGVsbG8="})
    );
    assert_eq!(body(&reqs[3])["schedule_time"], "2026-01-02T03:04:05Z");
}

#[tokio::test]
async fn create_queue_on_enqueue() {
    let (srv, c) = recorder().await;
    let cfg = QueueConfig {
        rate_limits: Some(RateLimits {
            max_dispatches_per_second: Some(10.0),
            ..Default::default()
        }),
        ..Default::default()
    };
    c.create_task(
        "q",
        &TaskCreate {
            create_queue: Some(cfg.clone()),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();
    c.create_task(
        "q",
        &TaskCreate {
            create_queue: Some(QueueConfig::default()),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();
    c.create_tasks_with_queue("q", &[TaskCreate::to_path("/p")], &cfg)
        .await
        .unwrap();
    c.create_tasks("q", &[TaskCreate::to_path("/p")])
        .await
        .unwrap();
    let hourly = QueueConfig {
        rate_limits: Some(rl_hourly(1000)),
        ..Default::default()
    };
    c.create_task(
        "q",
        &TaskCreate {
            create_queue: Some(hourly),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();

    let reqs = requests(&srv).await;
    assert_eq!(
        body(&reqs[0])["create_queue"],
        json!({"rate_limits": {"max_dispatches_per_second": 10.0}})
    );
    assert_eq!(body(&reqs[1])["create_queue"], json!({}));
    assert_eq!(reqs[2].url.path(), "/v1/queues/q/tasks:batch");
    assert_eq!(
        body(&reqs[2]),
        json!({"tasks": [{"path": "/p"}], "create_queue": {"rate_limits": {"max_dispatches_per_second": 10.0}}})
    );
    assert_eq!(body(&reqs[3]), json!({"tasks": [{"path": "/p"}]}));
    assert_eq!(
        body(&reqs[4])["create_queue"],
        json!({"rate_limits": {"max_dispatches_per_hour": 1000}})
    );

    // Item-level create_queue in a batch is rejected before sending.
    let n = reqs.len();
    let bad = TaskCreate {
        create_queue: Some(cfg),
        ..TaskCreate::to_path("/p")
    };
    assert!(matches!(
        c.create_tasks("q", &[bad]).await,
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(requests(&srv).await.len(), n);
}

#[tokio::test]
async fn queue_config_wire() {
    let (srv, c) = recorder().await;
    let cfg = QueueConfig {
        rate_limits: Some(RateLimits {
            max_dispatches_per_hour: Some(500),
            min_dispatches_per_hour: Some(50),
            override_duration_seconds: Some(3600.0),
            ..Default::default()
        }),
        retry: Some(Retry {
            max_cooldown_seconds: Some(3600.0),
            retry_after_counts_as_attempt: Some(false),
            max_retry_after_retries: Some(20),
            ..Default::default()
        }),
        target: Some(Target {
            base_url: Some("https://api.example.com".into()),
            signing_secret: Some("whsec_abc".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    c.upsert_queue("q", &cfg).await.unwrap();
    c.create_queue(
        "q2",
        &QueueConfig {
            dead_letter_queue: Some("dlq".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // Clearing the signing secret sends an explicit empty string.
    let clear = Target {
        signing_secret: Some(String::new()),
        ..Default::default()
    };
    c.patch_queue(
        "q",
        &QueuePatch {
            target: Some(clear),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let reqs = requests(&srv).await;
    assert_eq!(reqs[0].method.as_str(), "PUT");
    assert_eq!(
        body(&reqs[0]),
        json!({
            "rate_limits": {"max_dispatches_per_hour": 500, "min_dispatches_per_hour": 50, "override_duration_seconds": 3600.0},
            "retry": {"max_cooldown_seconds": 3600.0, "retry_after_counts_as_attempt": false, "max_retry_after_retries": 20},
            "target": {"base_url": "https://api.example.com", "signing_secret": "whsec_abc"}
        })
    );
    assert_eq!(
        (reqs[1].method.as_str(), reqs[1].url.path()),
        ("POST", "/v1/queues")
    );
    assert_eq!(
        body(&reqs[1]),
        json!({"name": "q2", "dead_letter_queue": "dlq"})
    );
    assert_eq!(reqs[2].method.as_str(), "PATCH");
    assert_eq!(body(&reqs[2]), json!({"target": {"signing_secret": ""}}));
}

#[tokio::test]
async fn patch_rate_limit_override() {
    let (srv, c) = recorder().await;
    let at = Utc.with_ymd_and_hms(2026, 12, 17, 0, 0, 0).unwrap();

    let set = |o: RateLimitOverride| QueuePatch {
        rate_limit_override: Some(OverrideUpdate::Set(o)),
        ..Default::default()
    };
    c.patch_queue(
        "q",
        &set(RateLimitOverride {
            max_dispatches_per_hour: Some(250),
            expires_in_seconds: Some(21600.0),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    c.patch_queue(
        "q",
        &set(RateLimitOverride {
            max_dispatches_per_second: Some(2.0),
            max_burst_size: Some(4),
            expires_at: Some(at),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    c.patch_queue(
        "q",
        &QueuePatch {
            rate_limit_override: Some(OverrideUpdate::Clear),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    c.patch_queue(
        "q",
        &QueuePatch {
            rate_limits: Some(rl_hourly(500)),
            state: Some(QueueState::Running),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let reqs = requests(&srv).await;
    assert_eq!(
        body(&reqs[0]),
        json!({"rate_limit_override": {"max_dispatches_per_hour": 250, "expires_in_seconds": 21600.0}})
    );
    assert_eq!(
        body(&reqs[1]),
        json!({"rate_limit_override": {"max_dispatches_per_second": 2.0, "max_burst_size": 4, "expires_at": "2026-12-17T00:00:00Z"}})
    );
    assert_eq!(
        body(&reqs[2]),
        json!({"rate_limit_override": null}),
        "clear must send an explicit null"
    );
    assert_eq!(
        body(&reqs[3]),
        json!({"rate_limits": {"max_dispatches_per_hour": 500}, "state": "running"})
    );
}

#[tokio::test]
async fn task_expiry_wire() {
    let (srv, c) = recorder().await;
    let at = FixedOffset::east_opt(5 * 3600 + 1800)
        .unwrap()
        .with_ymd_and_hms(2026, 12, 23, 5, 30, 0)
        .unwrap();
    let at: chrono::DateTime<Utc> = at.into();

    c.create_task(
        "q",
        &TaskCreate {
            expire_after_seconds: Some(7.0 * 86400.0),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();
    c.create_task(
        "q",
        &TaskCreate {
            expires_at: Some(at),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();
    c.create_tasks(
        "q",
        &[
            TaskCreate {
                expires_at: Some(at),
                ..TaskCreate::to_path("/a")
            },
            TaskCreate {
                expire_after_seconds: Some(60.0),
                ..TaskCreate::to_path("/b")
            },
            TaskCreate::to_path("/c"),
        ],
    )
    .await
    .unwrap();

    let reqs = requests(&srv).await;
    assert_eq!(
        body(&reqs[0]),
        json!({"path": "/p", "expire_after_seconds": 604800.0})
    );
    assert_eq!(
        body(&reqs[1]),
        json!({"path": "/p", "expires_at": "2026-12-23T00:00:00Z"})
    );
    assert_eq!(
        body(&reqs[2])["tasks"],
        json!([
            {"path": "/a", "expires_at": "2026-12-23T00:00:00Z"},
            {"path": "/b", "expire_after_seconds": 60.0},
            {"path": "/c"}
        ])
    );
}

#[tokio::test]
async fn list_queries_and_pages() {
    let srv = MockServer::start().await;
    Mock::given(path("/v1/queues/q/tasks"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tasks": [{"id": "a", "queue": "q", "state": "expired"}], "next_page_token": "tok"
        })))
        .mount(&srv)
        .await;
    Mock::given(path("/v1/queues"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"queues": [], "next_page_token": ""})),
        )
        .mount(&srv)
        .await;
    Mock::given(path("/v1/queues/q/stats"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"state": "running", "pending": 3})),
        )
        .mount(&srv)
        .await;
    let c = Client::builder().base_url(srv.uri()).build().unwrap();

    let page = c
        .list_tasks(
            "q",
            &ListTasksParams {
                state: Some(TaskState::Expired),
                page_size: Some(50),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.tasks[0].state, TaskState::Expired);
    assert_eq!(page.next_page_token.as_deref(), Some("tok"));

    let qp = c
        .list_queues(&ListQueuesParams {
            name_prefix: Some("tenants/".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(qp.queues.is_empty());
    assert_eq!(qp.next_page_token, None, "empty token means last page");

    assert_eq!(c.queue_stats("q", Some("user-")).await.unwrap().pending, 3);

    let reqs = requests(&srv).await;
    assert_eq!(reqs[0].url.query(), Some("state=expired&page_size=50"));
    assert_eq!(reqs[1].url.query(), Some("name_prefix=tenants%2F"));
    assert_eq!(reqs[2].url.query(), Some("id_prefix=user-"));
}

const QUEUE_JSON: &str = r#"{
  "name": "ig/1/dm", "state": "running",
  "rate_limits": {"max_dispatches_per_second": 0.1388, "max_dispatches_per_hour": 500,
    "max_burst_size": 1, "max_concurrent_dispatches": 1,
    "min_dispatches_per_second": 0.0138, "min_dispatches_per_hour": 50,
    "override_duration_seconds": 21600},
  "retry": {"max_attempts": 5, "max_retry_duration_seconds": 0, "min_backoff_seconds": 0.1,
    "max_backoff_seconds": 3600, "max_doublings": 16, "max_cooldown_seconds": 3600,
    "retry_after_counts_as_attempt": false, "max_retry_after_retries": 100},
  "rate_limit_override": {"max_dispatches_per_second": 0.0694, "max_dispatches_per_hour": 250,
    "max_burst_size": 1, "expires_at": "2026-12-16T18:00:00Z", "source": "response"},
  "effective_rate_limits": {"max_dispatches_per_second": 0.0694, "max_dispatches_per_hour": 250,
    "max_burst_size": 1, "max_concurrent_dispatches": 1},
  "cooldown_until": "2026-12-16T12:30:00Z",
  "last_cooldown": {"status": 429, "task_id": "dm-1",
    "started_at": "2026-12-16T12:00:00Z", "until": "2026-12-16T12:30:00Z"},
  "target": {"base_url": "https://x", "headers": null, "has_signing_secret": true},
  "dead_letter_queue": "",
  "some_future_field": {"ignored": true}
}"#;

#[test]
fn queue_reads_all_fields() {
    let q: Queue = serde_json::from_str(QUEUE_JSON).unwrap();
    let rl = &q.rate_limits;
    assert_eq!(
        (
            rl.min_dispatches_per_hour,
            rl.min_dispatches_per_second,
            rl.override_duration_seconds
        ),
        (Some(50), 0.0138, 21600.0)
    );
    assert_eq!(
        (
            q.retry.max_cooldown_seconds,
            q.retry.retry_after_counts_as_attempt,
            q.retry.max_retry_after_retries
        ),
        (3600.0, false, 100)
    );
    let o = q.rate_limit_override.as_ref().unwrap();
    assert_eq!(
        (
            o.max_dispatches_per_hour,
            o.max_burst_size,
            o.source.as_str()
        ),
        (Some(250), 1, "response")
    );
    assert_eq!(
        o.expires_at,
        Utc.with_ymd_and_hms(2026, 12, 16, 18, 0, 0).unwrap()
    );
    assert_eq!(q.effective_rate_limits.max_dispatches_per_hour, Some(250));
    assert_eq!(
        q.cooldown_until,
        Some(Utc.with_ymd_and_hms(2026, 12, 16, 12, 30, 0).unwrap())
    );
    let lc = q.last_cooldown.as_ref().unwrap();
    assert_eq!((lc.status, lc.task_id.as_str()), (429, "dm-1"));
    assert!(q.target.has_signing_secret && q.target.headers.is_empty());
    assert_eq!(q.dead_letter_queue, None);
}

#[test]
fn queue_without_optional_fields() {
    let q: Queue = serde_json::from_str(
        r#"{"name":"q","state":"hibernating","rate_limits":{},"retry":{},"rate_limit_override":null,"cooldown_until":null}"#,
    )
    .unwrap();
    assert_eq!(
        q.state,
        QueueState::Unknown,
        "unknown states must not fail decoding"
    );
    assert!(
        q.rate_limit_override.is_none() && q.cooldown_until.is_none() && q.last_cooldown.is_none()
    );
}

#[test]
fn task_and_stats_read_fields() {
    let t: Task = serde_json::from_str(
        r#"{"id":"t1","queue":"q","state":"expired","expires_at":"2026-12-23T00:00:00Z","retry_after_retries":3,
            "body_base64":"aGVsbG8=","last_attempt":{"at":"2026-12-22T00:00:00Z","status":503,"error":""},"retry":null}"#,
    )
    .unwrap();
    assert_eq!((t.state, t.retry_after_retries), (TaskState::Expired, 3));
    assert_eq!(
        t.expires_at,
        Some(Utc.with_ymd_and_hms(2026, 12, 23, 0, 0, 0).unwrap())
    );
    assert_eq!(t.body().unwrap(), b"hello");
    assert_eq!(t.last_attempt.unwrap().status, 503);

    let st: QueueStats = serde_json::from_str(
        r#"{"state":"running","expired":7,"expired_last_1m":1,"expired_last_1h":4}"#,
    )
    .unwrap();
    assert_eq!(
        (st.expired, st.expired_last_1m, st.expired_last_1h),
        (7, 1, 4)
    );
}

#[tokio::test]
async fn unlimited_max_attempts() {
    // -1 means unlimited: it must be sendable and must decode on queues and tasks.
    let (srv, c) = recorder().await;
    let cfg = QueueConfig {
        retry: Some(Retry {
            max_attempts: Some(-1),
            ..Default::default()
        }),
        ..Default::default()
    };
    c.upsert_queue("q", &cfg).await.unwrap();
    assert_eq!(
        body(&requests(&srv).await[0]),
        json!({"retry": {"max_attempts": -1}})
    );

    let q: Queue =
        serde_json::from_str(r#"{"name":"q","state":"running","retry":{"max_attempts":-1}}"#)
            .unwrap();
    assert_eq!(q.retry.max_attempts, -1);
    let t: Task = serde_json::from_str(
        r#"{"id":"t","queue":"q","state":"pending","retry":{"max_attempts":-1}}"#,
    )
    .unwrap();
    assert_eq!(t.retry.unwrap().max_attempts, Some(-1));
}
