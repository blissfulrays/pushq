//! Automatic retries against a mock server.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use pushq::*;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// Tiny delays so the tests run fast.
fn fast() -> RetryConfig {
    RetryConfig {
        max_elapsed: Duration::from_secs(5),
        initial_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    }
}

fn client(uri: &str) -> Client {
    Client::builder()
        .base_url(uri)
        .retry(fast())
        .build()
        .unwrap()
}

fn problem(status: u16, code: &str, detail: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .insert_header("content-type", "application/problem+json")
        .set_body_json(json!({"code": code, "detail": detail, "status": status}))
}

fn unavailable() -> ResponseTemplate {
    problem(503, "unavailable", "try again")
}

fn task_json(id: &str) -> Value {
    json!({"id": id, "queue": "q", "state": "pending"})
}

/// Mounts `first` for the first `n` matching requests, then `then`.
async fn sequence(srv: &MockServer, n: u64, first: ResponseTemplate, then: ResponseTemplate) {
    Mock::given(path_regex(".*"))
        .respond_with(first)
        .up_to_n_times(n)
        .with_priority(1)
        .mount(srv)
        .await;
    Mock::given(path_regex(".*"))
        .respond_with(then)
        .with_priority(10)
        .mount(srv)
        .await;
}

async fn requests(srv: &MockServer) -> Vec<Request> {
    srv.received_requests().await.unwrap()
}

fn body(r: &Request) -> Value {
    serde_json::from_slice(&r.body).unwrap()
}

fn is_uuid_v7(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 36
        && b.iter().enumerate().all(|(i, &c)| match i {
            8 | 13 | 18 | 23 => c == b'-',
            14 => c == b'7',
            19 => matches!(c, b'8' | b'9' | b'a' | b'b'),
            _ => c.is_ascii_digit() || (b'a'..=b'f').contains(&c),
        })
}

#[tokio::test]
async fn retries_then_succeeds() {
    for status in [500, 502, 503, 504] {
        let srv = MockServer::start().await;
        sequence(
            &srv,
            2,
            problem(status, "internal", "boom"),
            ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
        )
        .await;
        let q = client(&srv.uri()).get_queue("q").await.unwrap();
        assert_eq!(q.name, "q");
        assert_eq!(requests(&srv).await.len(), 3, "status {status}");
    }
}

#[tokio::test]
async fn no_retry_on_4xx() {
    for status in [400, 401, 403, 404, 409, 422] {
        let srv = MockServer::start().await;
        sequence(
            &srv,
            1,
            problem(status, "invalid_argument", "nope"),
            ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
        )
        .await;
        let err = client(&srv.uri()).get_queue("q").await.unwrap_err();
        assert_eq!(err.status(), Some(status));
        assert_eq!(requests(&srv).await.len(), 1);
    }
}

#[tokio::test]
async fn create_task_generates_one_id_for_all_attempts() {
    let srv = MockServer::start().await;
    sequence(
        &srv,
        2,
        unavailable(),
        ResponseTemplate::new(201).set_body_json(task_json("echo")),
    )
    .await;
    let c = client(&srv.uri());
    let task = TaskCreate::to_path("/p");
    c.create_task("q", &task).await.unwrap();
    assert_eq!(task.task_id, None, "caller's input must not change");

    let reqs = requests(&srv).await;
    assert_eq!(reqs.len(), 3);
    let id = body(&reqs[0])["task_id"].as_str().unwrap().to_owned();
    assert!(is_uuid_v7(&id), "{id}");
    assert!(reqs.iter().all(|r| body(r)["task_id"] == id.as_str()));
    assert!(reqs.iter().all(|r| body(r)["path"] == "/p"));

    // A caller's own ID is sent as is; a fresh call gets a fresh ID.
    c.create_task(
        "q",
        &TaskCreate {
            task_id: Some("mine".into()),
            ..TaskCreate::to_path("/p")
        },
    )
    .await
    .unwrap();
    c.create_task("q", &task).await.unwrap();
    let reqs = requests(&srv).await;
    assert_eq!(body(&reqs[3])["task_id"], "mine");
    let other = body(&reqs[4])["task_id"].as_str().unwrap().to_owned();
    assert!(is_uuid_v7(&other) && other != id);
}

#[tokio::test]
async fn create_task_conflict_after_retry_returns_the_task() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(unavailable())
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(problem(409, "already_exists", "task exists"))
        .with_priority(2)
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(task_json("t-1")))
        .mount(&srv)
        .await;
    let c = client(&srv.uri());

    let t = c
        .create_task(
            "q",
            &TaskCreate {
                task_id: Some("t-1".into()),
                ..TaskCreate::to_path("/p")
            },
        )
        .await
        .unwrap();
    assert_eq!(t.id, "t-1");
    let reqs = requests(&srv).await;
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[2].method.as_str(), "GET");
    assert_eq!(reqs[2].url.path(), "/v1/queues/q/tasks/t-1");
    assert_eq!(reqs[2].url.query(), Some("view=basic"));

    // 409 on the first attempt is a real conflict.
    let err = c
        .create_task(
            "q",
            &TaskCreate {
                task_id: Some("t-1".into()),
                ..TaskCreate::to_path("/p")
            },
        )
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"), "{err}");
    assert_eq!(requests(&srv).await.len(), 4);
}

#[tokio::test]
async fn conflict_after_retry_with_failing_get_returns_the_conflict() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(unavailable())
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(problem(409, "already_exists", "task exists"))
        .with_priority(2)
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .respond_with(problem(404, "not_found", "gone"))
        .mount(&srv)
        .await;
    let err = client(&srv.uri())
        .create_task("q", &TaskCreate::to_path("/p"))
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"), "{err}");
}

#[tokio::test]
async fn create_queue_conflict_after_retry_returns_the_queue() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(problem(502, "internal", "bad gateway"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(problem(409, "already_exists", "queue exists"))
        .with_priority(2)
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/queues/q"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"name": "q"})))
        .mount(&srv)
        .await;
    let c = client(&srv.uri());
    let q = c.create_queue("q", &QueueConfig::default()).await.unwrap();
    assert_eq!(q.name, "q");
    assert_eq!(requests(&srv).await.len(), 3);

    let err = c
        .create_queue("q", &QueueConfig::default())
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"));
}

#[tokio::test]
async fn batch_retries_and_recovers_already_exists_items() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(unavailable())
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results": [
            {"index": 0, "task": task_json("given")},
            {"index": 1, "error": {"code": "already_exists", "detail": "exists"}},
            {"index": 2, "error": {"code": "invalid_argument", "detail": "bad"}},
        ]})))
        .with_priority(2)
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .respond_with(|req: &Request| {
            let id = req.url.path().rsplit('/').next().unwrap().to_owned();
            ResponseTemplate::new(200).set_body_json(task_json(&id))
        })
        .mount(&srv)
        .await;
    let c = client(&srv.uri());
    let tasks = [
        TaskCreate {
            task_id: Some("given".into()),
            ..TaskCreate::to_path("/a")
        },
        TaskCreate::to_path("/b"),
        TaskCreate::to_path("/c"),
    ];
    let results = c.create_tasks("q", &tasks).await.unwrap();
    assert_eq!(tasks[1].task_id, None, "caller's input must not change");

    let reqs = requests(&srv).await;
    let sent: Vec<Value> = [&reqs[0], &reqs[1]]
        .iter()
        .map(|r| body(r)["tasks"].clone())
        .collect();
    assert_eq!(sent[0], sent[1], "a retry sends the same IDs");
    assert_eq!(sent[0][0]["task_id"], "given");
    let generated = sent[0][1]["task_id"].as_str().unwrap();
    assert!(is_uuid_v7(generated));

    assert_eq!(results[0].task.as_ref().unwrap().id, "given");
    assert_eq!(results[1].task.as_ref().unwrap().id, generated);
    assert!(results[1].error.is_none());
    assert_eq!(results[2].error.as_ref().unwrap().code, "invalid_argument");
    assert_eq!(reqs.len(), 3, "one GET, for the already_exists item only");
}

#[tokio::test]
async fn batch_already_exists_on_first_attempt_stays_an_error() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results": [
            {"index": 0, "error": {"code": "already_exists", "detail": "exists"}},
        ]})))
        .mount(&srv)
        .await;
    let results = client(&srv.uri())
        .create_tasks_with_queue("q", &[TaskCreate::to_path("/a")], &QueueConfig::default())
        .await
        .unwrap();
    assert_eq!(results[0].error.as_ref().unwrap().code, "already_exists");
    assert_eq!(requests(&srv).await.len(), 1);
}

#[tokio::test]
async fn delete_not_found_after_retry_is_success() {
    let srv = MockServer::start().await;
    sequence(
        &srv,
        1,
        problem(504, "internal", "timeout"),
        problem(404, "not_found", "gone"),
    )
    .await;
    let c = client(&srv.uri());
    c.delete_task("q", "t").await.unwrap();
    c.delete_queue("q").await.unwrap_err();
    let reqs = requests(&srv).await;
    assert_eq!(reqs.len(), 3);
    assert!(reqs.iter().all(|r| r.method.as_str() == "DELETE"));

    // 500 is retried for deletes too.
    let srv = MockServer::start().await;
    sequence(
        &srv,
        1,
        problem(500, "internal", "boom"),
        ResponseTemplate::new(204),
    )
    .await;
    client(&srv.uri()).delete_queue("q").await.unwrap();
    assert_eq!(requests(&srv).await.len(), 2);
}

#[tokio::test]
async fn retry_after_is_honoured() {
    let srv = MockServer::start().await;
    sequence(
        &srv,
        1,
        problem(429, "resource_exhausted", "slow down").insert_header("retry-after", "0.2"),
        ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
    )
    .await;
    let start = Instant::now();
    client(&srv.uri()).get_queue("q").await.unwrap();
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert_eq!(requests(&srv).await.len(), 2);

    // A Retry-After past the budget returns the 429 right away.
    let srv = MockServer::start().await;
    sequence(
        &srv,
        1,
        problem(429, "resource_exhausted", "slow down").insert_header("retry-after", "60"),
        ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
    )
    .await;
    let start = Instant::now();
    let err = client(&srv.uri()).get_queue("q").await.unwrap_err();
    assert_eq!(err.status(), Some(429));
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(requests(&srv).await.len(), 1);
}

#[tokio::test]
async fn budget_stops_and_returns_the_last_error() {
    let srv = MockServer::start().await;
    sequence(&srv, 1, unavailable(), problem(502, "internal", "last one")).await;
    let c = Client::builder()
        .base_url(srv.uri())
        .retry(RetryConfig {
            max_elapsed: Duration::from_millis(150),
            initial_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(20),
        })
        .build()
        .unwrap();
    let start = Instant::now();
    let err = c.get_queue("q").await.unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(
        (err.status(), err.api().unwrap().detail.as_str()),
        (Some(502), "last one")
    );
    assert!(requests(&srv).await.len() > 2);
}

#[tokio::test]
async fn disabled_retries_make_one_attempt() {
    for c in [
        Client::builder().no_retry(),
        Client::builder().retry(RetryConfig {
            max_elapsed: Duration::ZERO,
            ..fast()
        }),
    ] {
        let srv = MockServer::start().await;
        sequence(
            &srv,
            1,
            unavailable(),
            ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
        )
        .await;
        let c = c.base_url(srv.uri()).build().unwrap();
        assert_eq!(c.get_queue("q").await.unwrap_err().status(), Some(503));
        assert_eq!(requests(&srv).await.len(), 1);
    }
}

#[tokio::test]
async fn purge_and_run_are_not_retried_after_reaching_the_server() {
    let srv = MockServer::start().await;
    sequence(
        &srv,
        2,
        unavailable(),
        ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
    )
    .await;
    let c = client(&srv.uri());
    assert_eq!(c.purge_queue("q").await.unwrap_err().status(), Some(503));
    assert_eq!(c.run_task("q", "t").await.unwrap_err().status(), Some(503));
    assert_eq!(requests(&srv).await.len(), 2);

    // 429 means it wasn't executed: retried.
    let srv = MockServer::start().await;
    sequence(
        &srv,
        1,
        problem(429, "resource_exhausted", "slow down"),
        ResponseTemplate::new(200).set_body_json(json!({"name": "q"})),
    )
    .await;
    client(&srv.uri()).purge_queue("q").await.unwrap();
    assert_eq!(requests(&srv).await.len(), 2);
}

/// Finds a free port, then starts answering on it only after `delay`, with
/// `response` to every request. Until then connections are refused.
fn late_server(delay: Duration, response: &'static str) -> String {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        let l = TcpListener::bind(("127.0.0.1", port)).unwrap();
        for conn in l.incoming() {
            let Ok(mut s) = conn else { continue };
            read_request(&mut s);
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                response.len()
            );
        }
    });
    format!("http://127.0.0.1:{port}")
}

fn read_request(s: &mut TcpStream) {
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
                return;
            }
        }
        match s.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}

#[tokio::test]
async fn purge_and_run_are_retried_when_connection_refused() {
    let url = late_server(Duration::from_millis(150), r#"{"name":"q"}"#);
    let q = client(&url).purge_queue("q").await.unwrap();
    assert_eq!(q.name, "q");

    let url = late_server(Duration::from_millis(150), r#"{"id":"t"}"#);
    let t = client(&url).run_task("q", "t").await.unwrap();
    assert_eq!(t.id, "t");

    // With retries off, the refusal is the error.
    let url = late_server(Duration::from_secs(60), "{}");
    let c = Client::builder().base_url(url).no_retry().build().unwrap();
    assert!(matches!(c.purge_queue("q").await, Err(Error::Http(_))));
}

fn too_many() -> ResponseTemplate {
    problem(429, "resource_exhausted", "slow down")
}

/// Mounts POST answers in order: each of `first` once, then `then`.
async fn posts(srv: &MockServer, first: Vec<ResponseTemplate>, then: ResponseTemplate) {
    for (i, r) in first.into_iter().enumerate() {
        Mock::given(method("POST"))
            .respond_with(r)
            .up_to_n_times(1)
            .with_priority(1 + i as u8)
            .mount(srv)
            .await;
    }
    Mock::given(method("POST"))
        .respond_with(then)
        .with_priority(100)
        .mount(srv)
        .await;
}

#[tokio::test]
async fn conflicts_after_only_unsent_attempts_are_real() {
    // Every earlier attempt got 429 (not executed): a 409 is genuine.
    let srv = MockServer::start().await;
    posts(
        &srv,
        vec![too_many(), too_many()],
        problem(409, "already_exists", "task exists"),
    )
    .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(task_json("t")))
        .mount(&srv)
        .await;
    let c = client(&srv.uri());
    let err = c
        .create_task("q", &TaskCreate::to_path("/p"))
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"), "{err}");
    assert_eq!(requests(&srv).await.len(), 3, "no GET");

    // One 503 among them is enough: that attempt may have created it.
    let srv = MockServer::start().await;
    posts(
        &srv,
        vec![too_many(), unavailable()],
        problem(409, "already_exists", "task exists"),
    )
    .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(task_json("t")))
        .mount(&srv)
        .await;
    let t = client(&srv.uri())
        .create_task("q", &TaskCreate::to_path("/p"))
        .await
        .unwrap();
    assert_eq!(t.id, "t");

    // Same for create_queue, batches and deletes.
    let srv = MockServer::start().await;
    posts(
        &srv,
        vec![too_many()],
        problem(409, "already_exists", "queue exists"),
    )
    .await;
    let c = client(&srv.uri());
    let err = c
        .create_queue("q", &QueueConfig::default())
        .await
        .unwrap_err();
    assert!(err.is_code("already_exists"));

    let srv = MockServer::start().await;
    posts(
        &srv,
        vec![too_many()],
        ResponseTemplate::new(200).set_body_json(json!({"results": [
            {"index": 0, "error": {"code": "already_exists", "detail": "exists"}},
        ]})),
    )
    .await;
    let results = client(&srv.uri())
        .create_tasks("q", &[TaskCreate::to_path("/a")])
        .await
        .unwrap();
    assert_eq!(results[0].error.as_ref().unwrap().code, "already_exists");
    assert_eq!(requests(&srv).await.len(), 2, "no GET");

    let srv = MockServer::start().await;
    sequence(&srv, 1, too_many(), problem(404, "not_found", "gone")).await;
    let err = client(&srv.uri()).delete_task("q", "t").await.unwrap_err();
    assert!(err.is_code("not_found"));
}

#[tokio::test]
async fn batch_duplicate_ids_only_first_converts() {
    let srv = MockServer::start().await;
    posts(
        &srv,
        vec![unavailable()],
        ResponseTemplate::new(200).set_body_json(json!({"results": [
            {"index": 0, "error": {"code": "already_exists", "detail": "exists"}},
            {"index": 1, "error": {"code": "already_exists", "detail": "exists"}},
        ]})),
    )
    .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(task_json("dup")))
        .mount(&srv)
        .await;
    let dup = TaskCreate {
        task_id: Some("dup".into()),
        ..TaskCreate::to_path("/a")
    };
    let results = client(&srv.uri())
        .create_tasks("q", &[dup.clone(), dup])
        .await
        .unwrap();
    assert_eq!(results[0].task.as_ref().unwrap().id, "dup");
    assert_eq!(results[1].error.as_ref().unwrap().code, "already_exists");
    assert!(results[1].task.is_none());
    assert_eq!(requests(&srv).await.len(), 3, "one GET");
}

#[tokio::test]
async fn no_generated_ids_without_retries() {
    let srv = MockServer::start().await;
    Mock::given(path_regex(r":batch$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results": []})))
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(201).set_body_json(task_json("server-id")))
        .with_priority(2)
        .mount(&srv)
        .await;
    let c = Client::builder()
        .base_url(srv.uri())
        .no_retry()
        .build()
        .unwrap();
    c.create_task("q", &TaskCreate::to_path("/p"))
        .await
        .unwrap();
    c.create_tasks("q", &[TaskCreate::to_path("/p")])
        .await
        .unwrap();
    let reqs = requests(&srv).await;
    assert_eq!(body(&reqs[0]), json!({"path": "/p"}));
    assert_eq!(body(&reqs[1]), json!({"tasks": [{"path": "/p"}]}));
}
