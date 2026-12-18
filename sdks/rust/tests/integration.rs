//! End-to-end tests against a real pushq server. Skipped unless PUSHQ_BIN
//! points at a pushq binary (`go build -o pushq ./cmd/pushq`).

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pushq::*;
use serde_json::json;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

struct Server {
    child: Child,
    url: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn start() -> Option<Server> {
    let Ok(bin) = std::env::var("PUSHQ_BIN") else {
        eprintln!("PUSHQ_BIN not set; skipping");
        return None;
    };
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let child = Command::new(bin)
        .args(["dev", "--listen", &format!("127.0.0.1:{port}"), "--memory"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start pushq");
    let server = Server {
        child,
        url: format!("http://127.0.0.1:{port}"),
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok(r) = reqwest::get(format!("{}/healthz", server.url)).await
            && r.status().is_success()
        {
            return Some(server);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("pushq did not start");
}

async fn wait_for<F, Fut>(what: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn receiver() -> MockServer {
    let r = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&r)
        .await;
    r
}

async fn deliveries(r: &MockServer, queue: &str) -> Vec<Request> {
    r.received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|req| req.headers.get("x-pushq-queue").is_some_and(|v| v == queue))
        .collect()
}

#[tokio::test]
async fn lifecycle_with_signed_delivery() {
    let Some(srv) = start().await else { return };
    let rx = receiver().await;
    let secret = "whsec_dGVzdC1zZWNyZXQ=";
    let pq = Client::builder().base_url(&srv.url).build().unwrap();

    let q = pq
        .upsert_queue(
            "rs-e2e",
            &QueueConfig {
                rate_limits: Some(RateLimits {
                    max_dispatches_per_second: Some(50.0),
                    ..Default::default()
                }),
                retry: Some(Retry {
                    max_attempts: Some(3),
                    min_backoff_seconds: Some(0.05),
                    ..Default::default()
                }),
                target: Some(Target {
                    base_url: Some(rx.uri()),
                    signing_secret: Some(secret.into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(q.name, "rs-e2e");
    assert!(q.target.has_signing_secret);

    let task = pq
        .create_task(
            "rs-e2e",
            &TaskCreate {
                task_id: Some("rs-task-1".into()),
                json_body: Some(json!({"n": 42})),
                ..TaskCreate::to_path("/hook")
            },
        )
        .await
        .unwrap();
    assert_eq!(task.state, TaskState::Pending);

    wait_for("delivery", || async {
        !deliveries(&rx, "rs-e2e").await.is_empty()
    })
    .await;
    let d = &deliveries(&rx, "rs-e2e").await[0];
    assert_eq!(d.url.path(), "/hook");
    assert_eq!(
        verify_signature(secret, &d.headers, &d.body).unwrap(),
        "rs-e2e/rs-task-1"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&d.body).unwrap(),
        json!({"n": 42})
    );

    wait_for("success", || async {
        pq.get_task("rs-e2e", "rs-task-1").await.unwrap().state == TaskState::Succeeded
    })
    .await;
    let attempts = pq.list_attempts("rs-e2e", "rs-task-1").await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].response_status, 200);
    assert_eq!(pq.queue_stats("rs-e2e", None).await.unwrap().succeeded, 1);

    let full = pq.get_task_full("rs-e2e", "rs-task-1").await.unwrap();
    assert_eq!(full.body().unwrap(), br#"{"n":42}"#);
}

#[tokio::test]
async fn dedup_batch_and_errors() {
    let Some(srv) = start().await else { return };
    let rx = receiver().await;
    let pq = Client::builder().base_url(&srv.url).build().unwrap();
    let target = Target {
        base_url: Some(rx.uri()),
        ..Default::default()
    };
    pq.upsert_queue(
        "rs-dedup",
        &QueueConfig {
            target: Some(target),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let later = |id: &str, p: &str| TaskCreate {
        task_id: Some(id.into()),
        delay_seconds: Some(60.0),
        ..TaskCreate::to_path(p)
    };
    pq.create_task("rs-dedup", &later("same", "/x"))
        .await
        .unwrap();
    let err = pq
        .create_task("rs-dedup", &later("same", "/x"))
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"), "{err}");
    assert_eq!(err.status(), Some(409));

    let results = pq
        .create_tasks("rs-dedup", &[later("b1", "/b"), later("same", "/b")])
        .await
        .unwrap();
    assert_eq!(results[0].task.as_ref().unwrap().id, "b1");
    assert_eq!(results[1].error.as_ref().unwrap().code, "already_exists");

    let page = pq
        .list_tasks("rs-dedup", &ListTasksParams::default())
        .await
        .unwrap();
    assert_eq!(page.tasks.len(), 2);

    let err = pq.get_queue("rs-no-such-queue").await.unwrap_err();
    assert!(err.is_code("not_found"), "{err}");
}

#[tokio::test]
async fn pause_run_purge_and_patch() {
    let Some(srv) = start().await else { return };
    let rx = receiver().await;
    let pq = Client::builder().base_url(&srv.url).build().unwrap();
    let target = Target {
        base_url: Some(rx.uri()),
        ..Default::default()
    };
    pq.upsert_queue(
        "rs-ops",
        &QueueConfig {
            target: Some(target),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(
        pq.pause_queue("rs-ops").await.unwrap().state,
        QueueState::Paused
    );
    pq.create_task(
        "rs-ops",
        &TaskCreate {
            task_id: Some("f1".into()),
            delay_seconds: Some(3600.0),
            ..TaskCreate::to_path("/forced")
        },
    )
    .await
    .unwrap();
    pq.run_task("rs-ops", "f1").await.unwrap();
    wait_for("forced delivery", || async {
        !deliveries(&rx, "rs-ops").await.is_empty()
    })
    .await;

    pq.create_task(
        "rs-ops",
        &TaskCreate {
            delay_seconds: Some(3600.0),
            ..TaskCreate::to_path("/later")
        },
    )
    .await
    .unwrap();
    pq.purge_queue("rs-ops").await.unwrap();
    assert_eq!(pq.queue_stats("rs-ops", None).await.unwrap().pending, 0);

    // Hourly rate with a temporary override, then clear it.
    let q = pq
        .patch_queue(
            "rs-ops",
            &QueuePatch {
                rate_limits: Some(RateLimits {
                    max_dispatches_per_hour: Some(500),
                    ..Default::default()
                }),
                state: Some(QueueState::Running),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (q.state, q.rate_limits.max_dispatches_per_hour),
        (QueueState::Running, Some(500))
    );
    let q = pq
        .patch_queue(
            "rs-ops",
            &QueuePatch {
                rate_limit_override: Some(OverrideUpdate::Set(RateLimitOverride {
                    max_dispatches_per_hour: Some(250),
                    expires_in_seconds: Some(600.0),
                    ..Default::default()
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let o = q.rate_limit_override.expect("override set");
    assert_eq!(
        (o.max_dispatches_per_hour, o.source.as_str()),
        (Some(250), "api")
    );
    assert_eq!(q.effective_rate_limits.max_dispatches_per_hour, Some(250));
    let q = pq
        .patch_queue(
            "rs-ops",
            &QueuePatch {
                rate_limit_override: Some(OverrideUpdate::Clear),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(q.rate_limit_override.is_none());

    pq.delete_queue("rs-ops").await.unwrap();
    assert!(
        pq.get_queue("rs-ops")
            .await
            .unwrap_err()
            .is_code("not_found")
    );
}
