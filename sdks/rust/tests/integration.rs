//! End-to-end tests against a real pushq server. Skipped unless PUSHQ_BIN
//! points at a pushq binary (`go build -o pushq ./cmd/pushq`).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

#[tokio::test]
async fn queue_counts_and_header_clearing() {
    let Some(srv) = start().await else { return };
    let pq = Client::builder().base_url(&srv.url).build().unwrap();
    let cfg = QueueConfig {
        target: Some(Target {
            base_url: Some("http://127.0.0.1:9".into()),
            headers: Some([("x-env".to_owned(), "prod".to_owned())].into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    pq.upsert_queue("rs-count/a", &cfg).await.unwrap();
    pq.upsert_queue("rs-count/b", &cfg).await.unwrap();
    pq.pause_queue("rs-count/b").await.unwrap();
    pq.create_task(
        "rs-count/b",
        &TaskCreate {
            delay_seconds: Some(3600.0),
            ..TaskCreate::to_path("/x")
        },
    )
    .await
    .unwrap();

    let n = pq.count_queues(Some("rs-count/")).await.unwrap();
    assert_eq!((n.total, n.running, n.paused, n.disabled), (2, 1, 1, 0));

    let page = pq
        .list_queues(&ListQueuesParams {
            name_prefix: Some("rs-count/".into()),
            state: Some(QueueState::Paused),
            task_counts: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.queues.len(), 1);
    assert_eq!(
        (page.queues[0].name.as_str(), page.queues[0].task_count),
        ("rs-count/b", Some(1))
    );
    let page = pq
        .list_queues(&ListQueuesParams {
            name_prefix: Some("rs-count/".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(page.queues.iter().all(|q| q.task_count.is_none()));

    // None keeps the headers; an empty map clears them.
    let patch = |headers| QueuePatch {
        target: Some(Target {
            headers,
            ..Default::default()
        }),
        ..Default::default()
    };
    let q = pq.patch_queue("rs-count/a", &patch(None)).await.unwrap();
    assert_eq!(
        q.target.headers.get("x-env").map(String::as_str),
        Some("prod")
    );
    let q = pq
        .patch_queue("rs-count/a", &patch(Some(Default::default())))
        .await
        .unwrap();
    assert!(q.target.headers.is_empty(), "{:?}", q.target.headers);
}

/// What the test proxy does with a request.
#[derive(Clone, Copy, PartialEq)]
enum Action {
    /// Pass it to pushq and its response back.
    Forward,
    /// Pass it to pushq, drop pushq's response and answer 502.
    LoseResponse,
    /// Close the connection without an answer.
    Close,
}

/// A proxy to pushq that does what `policy(connection number, request
/// line)` says. One request per connection.
fn proxy<F>(upstream: &str, policy: F) -> String
where
    F: Fn(usize, &str) -> Action + Send + Sync + 'static,
{
    let upstream = upstream.trim_start_matches("http://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let policy = Arc::new(policy);
    std::thread::spawn(move || {
        for (n, conn) in listener.incoming().enumerate() {
            let Ok(mut client) = conn else { continue };
            let (policy, upstream) = (policy.clone(), upstream.clone());
            std::thread::spawn(move || {
                let req = read_request(&mut client);
                let line = String::from_utf8_lossy(&req)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                let action = policy(n, &line);
                if action == Action::Close {
                    return;
                }
                // Ask pushq to close after answering, so reading to EOF
                // gets the whole response.
                let split = req.windows(2).position(|w| w == b"\r\n").unwrap() + 2;
                let mut up = TcpStream::connect(&upstream).unwrap();
                up.write_all(&req[..split]).unwrap();
                up.write_all(b"connection: close\r\n").unwrap();
                up.write_all(&req[split..]).unwrap();
                let mut resp = Vec::new();
                up.read_to_end(&mut resp).unwrap();
                if action == Action::LoseResponse {
                    resp = b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 11\r\nconnection: close\r\n\r\nbad gateway".to_vec();
                }
                let _ = client.write_all(&resp);
            });
        }
    });
    url
}

/// Reads one HTTP/1.1 request (head and Content-Length body).
fn read_request(s: &mut TcpStream) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
            let len: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map_or(0, |v| v.trim().parse().unwrap());
            if buf.len() >= end + 4 + len {
                return buf;
            }
        }
        match s.read(&mut chunk) {
            Ok(0) | Err(_) => return buf,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}

fn fast_retries() -> RetryConfig {
    RetryConfig {
        max_elapsed: Duration::from_secs(10),
        initial_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(50),
    }
}

#[tokio::test]
async fn lost_response_creates_exactly_one_task() {
    let Some(srv) = start().await else { return };
    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    direct
        .upsert_queue(
            "rs-lost",
            &QueueConfig {
                target: Some(Target {
                    base_url: Some("http://127.0.0.1:9".into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let lost = Arc::new(AtomicBool::new(false));
    let seen = lost.clone();
    let url = proxy(&srv.url, move |_, line| {
        if line.starts_with("POST /v1/queues/rs-lost/tasks ") && !seen.swap(true, Ordering::SeqCst)
        {
            Action::LoseResponse
        } else {
            Action::Forward
        }
    });
    let pq = Client::builder()
        .base_url(url)
        .retry(fast_retries())
        .build()
        .unwrap();

    let task = pq
        .create_task(
            "rs-lost",
            &TaskCreate {
                delay_seconds: Some(3600.0),
                ..TaskCreate::to_path("/x")
            },
        )
        .await
        .unwrap();
    assert!(
        lost.load(Ordering::SeqCst),
        "the proxy never lost a response"
    );
    assert_eq!(task.id.len(), 36, "generated UUIDv7 id: {}", task.id);

    let page = direct
        .list_tasks("rs-lost", &ListTasksParams::default())
        .await
        .unwrap();
    assert_eq!(page.tasks.len(), 1);
    assert_eq!(page.tasks[0].id, task.id);
}

#[tokio::test]
async fn closed_connections_then_success() {
    let Some(srv) = start().await else { return };
    let closed = Arc::new(AtomicUsize::new(0));
    let count = closed.clone();
    let url = proxy(&srv.url, move |n, _| {
        if n < 2 {
            count.fetch_add(1, Ordering::SeqCst);
            Action::Close
        } else {
            Action::Forward
        }
    });
    let pq = Client::builder()
        .base_url(url)
        .retry(fast_retries())
        .build()
        .unwrap();
    let task = pq
        .create_task(
            "rs-closed",
            &TaskCreate {
                delay_seconds: Some(3600.0),
                create_queue: Some(QueueConfig::default()),
                ..TaskCreate::to_url("http://127.0.0.1:9/x")
            },
        )
        .await
        .unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 2);

    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    let page = direct
        .list_tasks("rs-closed", &ListTasksParams::default())
        .await
        .unwrap();
    assert_eq!(page.tasks.len(), 1);
    assert_eq!(page.tasks[0].id, task.id);
}
