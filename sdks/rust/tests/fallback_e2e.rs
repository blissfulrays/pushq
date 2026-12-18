//! The fallback store end to end, against a real pushq server (PUSHQ_BIN)
//! with a DirectoryStore and, with the `s3` feature and PUSHQ_S3_ENDPOINT
//! set (e.g. a local moto server), an S3Store.

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use common::*;
use pushq::fallback::Record;
use pushq::*;
use serde_json::Value;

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

// What the proxy does (a shared mode).
const FORWARD: u8 = 0;
/// Answer 503 without asking pushq.
const DOWN: u8 = 1;
/// Pass creates to pushq, drop its response and answer 502.
const LOSE_CREATES: u8 = 2;

/// A proxy to pushq that does what `mode` says. One request per
/// connection.
fn proxy(upstream: &str, mode: Arc<AtomicU8>) -> String {
    let upstream = upstream.trim_start_matches("http://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut client) = conn else { continue };
            let (mode, upstream) = (mode.clone(), upstream.clone());
            std::thread::spawn(move || {
                let req = read_request(&mut client);
                let line = String::from_utf8_lossy(&req)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                let m = mode.load(Ordering::SeqCst);
                if m == DOWN {
                    let _ = client.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 11\r\nconnection: close\r\n\r\nunavailable");
                    return;
                }
                let split = req.windows(2).position(|w| w == b"\r\n").unwrap() + 2;
                let mut up = TcpStream::connect(&upstream).unwrap();
                up.write_all(&req[..split]).unwrap();
                up.write_all(b"connection: close\r\n").unwrap();
                up.write_all(&req[split..]).unwrap();
                let mut resp = Vec::new();
                up.read_to_end(&mut resp).unwrap();
                let create = line.starts_with("POST ") && line.contains("/tasks ");
                if m == LOSE_CREATES && create {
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

fn fast() -> RetryConfig {
    RetryConfig {
        max_elapsed: Duration::from_millis(300),
        initial_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
    }
}

/// A store to test with; keeps its temporary directory alive.
struct TestStore {
    name: &'static str,
    store: Arc<dyn Store>,
    _dir: Option<TempDir>,
}

/// A fresh DirectoryStore, plus a fresh S3Store if configured.
async fn stores() -> Vec<TestStore> {
    let dir = TempDir::new();
    #[cfg_attr(not(feature = "s3"), allow(unused_mut))]
    let mut out = vec![TestStore {
        name: "directory",
        store: Arc::new(DirectoryStore::new(dir.path()).unwrap()),
        _dir: Some(dir),
    }];
    #[cfg(feature = "s3")]
    if let Some(store) = s3::store().await {
        out.push(TestStore {
            name: "s3",
            store: Arc::new(store),
            _dir: None,
        });
    }
    out
}

fn client(url: &str, store: &Arc<dyn Store>, events: &Events) -> Client {
    Client::builder()
        .base_url(url)
        .retry(fast())
        .fallback(events.attach(Fallback::new(store.clone()).auto_flush(false)))
        .build()
        .unwrap()
}

async fn make_queue(direct: &Client, name: &str) {
    direct
        .upsert_queue(
            name,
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
}

fn later() -> TaskCreate {
    TaskCreate {
        delay_seconds: Some(3600.0),
        ..TaskCreate::to_path("/x")
    }
}

async fn task_ids(direct: &Client, queue: &str) -> Vec<String> {
    let page = direct
        .list_tasks(
            queue,
            &ListTasksParams {
                page_size: Some(500),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    page.tasks.into_iter().map(|t| t.id).collect()
}

#[tokio::test]
async fn outage_then_recovery() {
    let Some(srv) = start().await else { return };
    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    for ts in stores().await {
        let queue = format!("rs-outage-{}", ts.name);
        make_queue(&direct, &queue).await;
        let mode = Arc::new(AtomicU8::new(DOWN));
        let url = proxy(&srv.url, mode.clone());
        let events = Events::default();
        let pq = client(&url, &ts.store, &events);

        let res = pq.enqueue(&queue, &later()).await.unwrap();
        assert!(res.is_deferred(), "{}: {res:?}", ts.name);
        assert_eq!(pq.pending_count().await.unwrap(), 1, "{}", ts.name);

        // Still down: the record stays.
        let r = pq.flush().await;
        assert_eq!((r.delivered, r.remaining), (0, 1), "{}", ts.name);

        mode.store(FORWARD, Ordering::SeqCst);
        let r = pq.flush().await;
        assert_eq!((r.delivered, r.remaining), (1, 0), "{}", ts.name);
        assert_eq!(pq.pending_count().await.unwrap(), 0, "{}", ts.name);
        assert_eq!(
            task_ids(&direct, &queue).await,
            [res.task_id()],
            "{}",
            ts.name
        );
        assert_eq!(events.count("delivered "), 1);
        assert!(events.all().iter().any(|e| e.ends_with("existed=false")));
    }
}

#[tokio::test]
async fn lost_response_then_recovery() {
    let Some(srv) = start().await else { return };
    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    for ts in stores().await {
        let queue = format!("rs-lost-{}", ts.name);
        make_queue(&direct, &queue).await;
        let mode = Arc::new(AtomicU8::new(LOSE_CREATES));
        let url = proxy(&srv.url, mode.clone());
        let events = Events::default();
        let pq = client(&url, &ts.store, &events);

        let res = pq.enqueue(&queue, &later()).await.unwrap();
        assert!(res.is_deferred(), "{}: {res:?}", ts.name);
        let key = ts.store.list().await.unwrap().remove(0);
        let rec = Record::from_json(&ts.store.get(&key).await.unwrap().unwrap()).unwrap();
        assert!(rec.may_have_applied, "{}", ts.name);
        assert_eq!(
            task_ids(&direct, &queue).await,
            [res.task_id()],
            "{}",
            ts.name
        );

        mode.store(FORWARD, Ordering::SeqCst);
        let r = pq.flush().await;
        assert_eq!((r.delivered, r.remaining), (1, 0), "{}", ts.name);
        assert_eq!(
            events.all().last().unwrap(),
            &format!("delivered {} task=true existed=true", res.task_id())
        );
        assert_eq!(
            task_ids(&direct, &queue).await,
            [res.task_id()],
            "{}",
            ts.name
        );
    }
}

#[tokio::test]
async fn two_clients_flush_one_store_concurrently() {
    let Some(srv) = start().await else { return };
    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    for ts in stores().await {
        let queue = format!("rs-shared-{}", ts.name);
        make_queue(&direct, &queue).await;
        let mode = Arc::new(AtomicU8::new(DOWN));
        let url = proxy(&srv.url, mode.clone());
        let (ea, eb) = (Events::default(), Events::default());
        let a = client(&url, &ts.store, &ea);
        let b = client(&url, &ts.store, &eb);

        let mut ids = Vec::new();
        for i in 0..10 {
            let pq = if i % 2 == 0 { &a } else { &b };
            let res = pq.enqueue(&queue, &later()).await.unwrap();
            assert!(res.is_deferred());
            ids.push(res.task_id().to_owned());
        }
        assert_eq!(a.pending_count().await.unwrap(), 10);

        mode.store(FORWARD, Ordering::SeqCst);
        let (ra, rb) = tokio::join!(a.flush(), b.flush());
        assert_eq!(
            ra.delivered + rb.delivered,
            10,
            "{}: {ra:?} {rb:?}",
            ts.name
        );
        assert_eq!(ea.count("delivered ") + eb.count("delivered "), 10);
        assert_eq!(a.pending_count().await.unwrap(), 0, "{}", ts.name);
        let mut got = task_ids(&direct, &queue).await;
        got.sort();
        ids.sort();
        assert_eq!(got, ids, "{}", ts.name);
    }
}

fn rfc3339(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

#[tokio::test]
async fn fixture_record_is_replayed() {
    let Some(srv) = start().await else { return };
    let direct = Client::builder().base_url(&srv.url).build().unwrap();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testdata/fallback/record-v1.json"
    );
    let fixture: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    for ts in stores().await {
        let mut v = fixture.clone();
        let id = unique("fixture-");
        v["base_url"] = srv.url.clone().into();
        v["task_id"] = id.clone().into();
        v["request"]["task_id"] = id.clone().into();
        v["saved_at"] = Utc::now().to_rfc3339().into();
        // Keep the fixture's times unless they've passed.
        let now = Utc::now();
        if rfc3339(v["request"]["schedule_time"].as_str().unwrap())
            < now + chrono::Duration::minutes(5)
        {
            let t = (now + chrono::Duration::hours(1)).to_rfc3339_opts(SecondsFormat::Secs, true);
            v["request"]["schedule_time"] = t.into();
        }
        if rfc3339(v["request"]["expires_at"].as_str().unwrap())
            < rfc3339(v["request"]["schedule_time"].as_str().unwrap()) + chrono::Duration::hours(1)
        {
            let t = (now + chrono::Duration::hours(25)).to_rfc3339_opts(SecondsFormat::Secs, true);
            v["request"]["expires_at"] = t.into();
        }
        let rec = Record::from_json(v.to_string().as_bytes()).unwrap();
        ts.store.put(&rec.key(), &rec.to_json()).await.unwrap();

        let events = Events::default();
        let pq = client(&srv.url, &ts.store, &events);
        let r = pq.flush().await;
        assert_eq!(
            (r.delivered, r.remaining, r.errors),
            (1, 0, 0),
            "{}: {:?}",
            ts.name,
            events.all()
        );

        let task = direct.get_task_full(&rec.queue, &id).await.unwrap();
        assert_eq!(task.url, "/hooks/send-welcome"); // path tasks report the path
        assert_eq!(task.method, "POST");
        let header = task
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("x-source"))
            .map(|(_, v)| v.as_str());
        assert_eq!(header, Some("signup"));
        let body: Value = serde_json::from_slice(&task.body().unwrap()).unwrap();
        assert_eq!(body, rec.request["json_body"]);
        assert_eq!(
            task.schedule_time,
            rfc3339(rec.request["schedule_time"].as_str().unwrap())
        );
        assert_eq!(
            task.expires_at,
            Some(rfc3339(rec.request["expires_at"].as_str().unwrap()))
        );
        assert_eq!(task.retry.and_then(|r| r.max_attempts), Some(-1));
        let q = direct.get_queue(&rec.queue).await.unwrap();
        assert_eq!(q.rate_limits.max_dispatches_per_second, 10.0);
        assert_eq!(q.target.base_url, "https://app.example.com");
    }
}

#[cfg(feature = "s3")]
mod s3 {
    use super::*;
    use pushq::s3::aws_sdk_s3::{self, config};
    use pushq::s3::{S3Store, Sse};

    pub async fn client() -> Option<aws_sdk_s3::Client> {
        let Ok(endpoint) = std::env::var("PUSHQ_S3_ENDPOINT") else {
            eprintln!("PUSHQ_S3_ENDPOINT not set; skipping S3");
            return None;
        };
        let conf = config::Builder::new()
            .behavior_version(config::BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(config::Region::new("us-east-1"))
            .credentials_provider(config::Credentials::new("test", "test", None, None, "test"))
            .build();
        Some(aws_sdk_s3::Client::from_conf(conf))
    }

    /// A new bucket with a store in it.
    pub async fn store() -> Option<S3Store> {
        let (s3, bucket) = bucket().await?;
        Some(S3Store::new(s3, bucket).prefix(unique("p")))
    }

    async fn bucket() -> Option<(aws_sdk_s3::Client, String)> {
        let s3 = client().await?;
        let bucket = unique("pushq-rs-");
        s3.create_bucket().bucket(&bucket).send().await.unwrap();
        Some((s3, bucket))
    }

    #[tokio::test]
    async fn s3_store_contract() {
        let Some((s3, bucket)) = bucket().await else {
            return;
        };
        let store = S3Store::new(s3.clone(), &bucket).prefix("pushq");
        check_store(&store).await;

        // Layout.
        store.put("abcd", b"{}").await.unwrap();
        assert!(
            store
                .try_claim("abcd", "o", Duration::from_secs(60))
                .await
                .unwrap()
        );
        let out = s3.list_objects_v2().bucket(&bucket).send().await.unwrap();
        let mut keys: Vec<_> = out.contents().iter().filter_map(|o| o.key()).collect();
        keys.sort();
        assert_eq!(keys, ["pushq/locks/abcd.lock", "pushq/pending/abcd.json"]);
        let head = s3
            .head_object()
            .bucket(&bucket)
            .key("pushq/pending/abcd.json")
            .send()
            .await
            .unwrap();
        assert_eq!(head.content_type(), Some("application/json"));

        // An unreadable lock expires one lease after it was written.
        s3.put_object()
            .bucket(&bucket)
            .key("pushq/locks/garb.lock")
            .body(b"not json".to_vec().into())
            .send()
            .await
            .unwrap();
        assert!(
            !store
                .try_claim("garb", "o", Duration::from_secs(60))
                .await
                .unwrap()
        );
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(
            store
                .try_claim("garb", "o", Duration::from_secs(1))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn s3_store_pagination_limits_and_sse() {
        let Some((s3, bucket)) = bucket().await else {
            return;
        };
        let store = S3Store::new(s3.clone(), &bucket).max_records(2);
        store.put("aaaa", b"1").await.unwrap();
        store.put("bbbb", b"2").await.unwrap();
        assert!(store.put("cccc", b"3").await.unwrap_err().is_full());
        store.put("aaaa", b"replaced").await.unwrap();

        // More than one page of records.
        let store = S3Store::new(s3.clone(), &bucket)
            .prefix("many/")
            .sse(Sse::Aes256);
        for i in 0..1005 {
            store.put(&format!("k{i:04}"), b"{}").await.unwrap();
        }
        assert_eq!(store.list().await.unwrap().len(), 1005);
        let head = s3
            .head_object()
            .bucket(&bucket)
            .key("many/pending/k0000.json")
            .send()
            .await
            .unwrap();
        assert_eq!(
            head.server_side_encryption().map(|s| s.as_str()),
            Some("AES256")
        );
    }
}
