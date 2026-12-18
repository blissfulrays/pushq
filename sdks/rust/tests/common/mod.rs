//! Helpers shared by the fallback store tests.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pushq::fallback::Record;
use pushq::{Fallback, Store};
use serde_json::Value;

/// A directory removed on drop.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> TempDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let p = std::env::temp_dir().join(format!(
            "pushq-rs-{}-{}-{nanos}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        TempDir(p)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A unique name (bucket, queue, task ID…): lowercase letters and digits.
pub fn unique(prefix: &str) -> String {
    static N: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{prefix}{}{nanos:x}{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

/// What the fallback callbacks saw, as strings.
#[derive(Clone, Default)]
pub struct Events(pub Arc<Mutex<Vec<String>>>);

impl Events {
    pub fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    fn push(&self, s: String) {
        self.0.lock().unwrap().push(s);
    }

    /// Hooks every callback up to this log.
    pub fn attach(&self, fb: Fallback) -> Fallback {
        let (a, b, c, d) = (self.clone(), self.clone(), self.clone(), self.clone());
        fb.on_deferred(move |i, e| a.push(format!("deferred {} {}", i.task_id, e)))
            .on_delivered(move |i, t, existed| {
                b.push(format!(
                    "delivered {} task={} existed={existed}",
                    i.task_id,
                    t.is_some()
                ))
            })
            .on_dropped(move |i, reason, _| c.push(format!("dropped {} {reason}", i.task_id)))
            .on_error(move |e| d.push(format!("error {e}")))
    }

    pub fn count(&self, prefix: &str) -> usize {
        self.all().iter().filter(|e| e.starts_with(prefix)).count()
    }
}

/// A record built from JSON fields (on top of sensible defaults).
pub fn record(base_url: &str, queue: &str, task_id: &str, extra: Value) -> Record {
    let mut v = serde_json::json!({
        "v": 1,
        "base_url": base_url,
        "queue": queue,
        "task_id": task_id,
        "request": {"task_id": task_id, "url": "http://127.0.0.1:9/x"},
        "saved_at": chrono::Utc::now().to_rfc3339(),
        "may_have_applied": false,
        "attempts": 1,
        "last_error": "503 unavailable",
    });
    for (k, val) in extra.as_object().unwrap() {
        v[k] = val.clone();
    }
    Record::from_json(v.to_string().as_bytes()).unwrap()
}

pub async fn put_record(store: &dyn Store, rec: &Record) {
    store.put(&rec.key(), &rec.to_json()).await.unwrap();
}

/// The behaviour every store must have.
pub async fn check_store(store: &dyn Store) {
    let lease = Duration::from_secs(60);
    assert!(store.list().await.unwrap().is_empty());
    assert_eq!(store.get("aaaa").await.unwrap(), None);

    store.put("aaaa", b"{\"a\":1}").await.unwrap();
    store.put("bbbb", b"{\"b\":2}").await.unwrap();
    store.put("aaaa", b"{\"a\":3}").await.unwrap();
    assert_eq!(store.get("aaaa").await.unwrap().unwrap(), b"{\"a\":3}");
    let mut keys = store.list().await.unwrap();
    keys.sort();
    assert_eq!(keys, ["aaaa", "bbbb"]);

    // Claims.
    assert!(store.try_claim("aaaa", "owner1", lease).await.unwrap());
    assert!(!store.try_claim("aaaa", "owner2", lease).await.unwrap());
    assert!(!store.try_claim("aaaa", "owner1", lease).await.unwrap());
    store.release("aaaa", "owner2").await.unwrap(); // not the owner: no-op
    assert!(!store.try_claim("aaaa", "owner2", lease).await.unwrap());
    store.release("aaaa", "owner1").await.unwrap();
    assert!(store.try_claim("aaaa", "owner2", lease).await.unwrap());
    store.release("aaaa", "owner2").await.unwrap();

    // An expired lock is taken over.
    assert!(
        store
            .try_claim("bbbb", "owner1", Duration::ZERO)
            .await
            .unwrap()
    );
    assert!(store.try_claim("bbbb", "owner2", lease).await.unwrap());
    assert!(!store.try_claim("bbbb", "owner1", lease).await.unwrap());

    // Delete removes the lock too, and is idempotent.
    store.delete("bbbb").await.unwrap();
    store.delete("bbbb").await.unwrap();
    assert_eq!(store.get("bbbb").await.unwrap(), None);
    assert!(store.try_claim("bbbb", "owner1", lease).await.unwrap());
    store.release("bbbb", "owner1").await.unwrap();
    store.release("never-locked", "owner1").await.unwrap();
    store.delete("aaaa").await.unwrap();
    assert!(store.list().await.unwrap().is_empty());
}
