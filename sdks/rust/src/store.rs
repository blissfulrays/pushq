//! Where the fallback keeps tasks it couldn't send: the [`Store`] trait and
//! the built-in [`DirectoryStore`].

use std::fmt;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::retry::random_u64;

/// The future a [`Store`] method returns.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

/// Storage for fallback records: opaque bytes under a key, plus a lease
/// lock per key so several clients (processes, languages) can share one
/// store without sending a record twice at the same time.
///
/// Implement it to keep records somewhere else (a database, Redis…).
/// Methods return boxed futures, so implementations look like
/// `Box::pin(async move { … })`.
pub trait Store: Send + Sync + 'static {
    /// Creates or replaces the record `key`. May fail with
    /// [`StoreError::Full`] when creating a new key would exceed the store's
    /// limits.
    fn put<'a>(&'a self, key: &'a str, data: &'a [u8]) -> StoreFuture<'a, ()>;

    /// The record `key`, or `None` if there is none.
    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>>;

    /// Every record key.
    fn list(&self) -> StoreFuture<'_, Vec<String>>;

    /// Deletes the record `key` and its lock. Deleting a missing key is not
    /// an error.
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()>;

    /// Locks `key` for `owner` for `lease`. `true` if there was no lock or
    /// the existing one had expired (it is taken over); `false` if a lock
    /// that hasn't expired exists.
    fn try_claim<'a>(
        &'a self,
        key: &'a str,
        owner: &'a str,
        lease: Duration,
    ) -> StoreFuture<'a, bool>;

    /// Removes the lock on `key` if `owner` still holds it (best effort).
    fn release<'a>(&'a self, key: &'a str, owner: &'a str) -> StoreFuture<'a, ()>;
}

impl<S: Store + ?Sized> Store for Arc<S> {
    fn put<'a>(&'a self, key: &'a str, data: &'a [u8]) -> StoreFuture<'a, ()> {
        (**self).put(key, data)
    }
    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        (**self).get(key)
    }
    fn list(&self) -> StoreFuture<'_, Vec<String>> {
        (**self).list()
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        (**self).delete(key)
    }
    fn try_claim<'a>(
        &'a self,
        key: &'a str,
        owner: &'a str,
        lease: Duration,
    ) -> StoreFuture<'a, bool> {
        (**self).try_claim(key, owner, lease)
    }
    fn release<'a>(&'a self, key: &'a str, owner: &'a str) -> StoreFuture<'a, ()> {
        (**self).release(key, owner)
    }
}

/// Why a [`Store`] call failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError {
    /// The store's limits were hit (too many records or bytes).
    Full(String),
    /// A filesystem error.
    Io(io::Error),
    /// Anything else (a storage service error…).
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl StoreError {
    /// Wraps any error as [`StoreError::Other`].
    pub fn other(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        StoreError::Other(e.into())
    }

    /// Whether this is [`StoreError::Full`].
    pub fn is_full(&self) -> bool {
        matches!(self, StoreError::Full(_))
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Full(m) => write!(f, "store full: {m}"),
            StoreError::Io(e) => e.fmt(f),
            StoreError::Other(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Full(_) => None,
            StoreError::Io(e) => Some(e),
            StoreError::Other(e) => Some(&**e),
        }
    }
}

impl From<io::Error> for StoreError {
    fn from(e: io::Error) -> Self {
        StoreError::Io(e)
    }
}

/// The lock object (`{"owner": "…", "expires_at": "RFC3339"}`), the same in
/// every pushq SDK.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Lock {
    pub(crate) owner: String,
    pub(crate) expires_at: DateTime<Utc>,
}

impl Lock {
    pub(crate) fn new(owner: &str, lease: Duration) -> Lock {
        let lease = chrono::Duration::from_std(lease).unwrap_or(chrono::Duration::MAX);
        Lock {
            owner: owner.to_owned(),
            expires_at: Utc::now()
                .checked_add_signed(lease)
                .unwrap_or(DateTime::<Utc>::MAX_UTC),
        }
    }

    pub(crate) fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("lock serializes")
    }

    pub(crate) fn expired(&self) -> bool {
        self.expires_at <= Utc::now()
    }
}

/// Rejects keys that could escape the store's directory or prefix.
pub(crate) fn check_key(key: &str) -> Result<(), StoreError> {
    let ok = !key.is_empty()
        && key.len() <= 200
        && !key.starts_with('.')
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(StoreError::other(format!("invalid record key {key:?}")))
    }
}

const TEMP_MAX_AGE: Duration = Duration::from_secs(3600);

/// Keeps records as files in a local directory: `<key>.json` (mode 0600)
/// in a directory created with mode 0700, written atomically (temporary
/// file, fsync, rename), with `<key>.lock` lock files.
///
/// Good for long-running servers with a persistent disk. Several processes
/// on one machine can share a directory. Not for serverless functions or
/// containers whose disk disappears: use
/// [`S3Store`](crate::s3::S3Store) (feature `s3`) or your own [`Store`].
///
/// ```no_run
/// let store = pushq::DirectoryStore::new("/var/lib/myapp/pushq")?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct DirectoryStore {
    dir: PathBuf,
    max_records: usize,
    max_bytes: u64,
}

impl DirectoryStore {
    /// Default limit on the number of records.
    pub const DEFAULT_MAX_RECORDS: usize = 10_000;
    /// Default limit on the records' total size (100 MiB).
    pub const DEFAULT_MAX_BYTES: u64 = 100 * 1024 * 1024;

    /// A store in `path`, created (with parents, mode 0700) if missing.
    pub fn new(path: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = path.into();
        let mut b = fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
        b.create(&dir)?;
        Ok(DirectoryStore {
            dir,
            max_records: Self::DEFAULT_MAX_RECORDS,
            max_bytes: Self::DEFAULT_MAX_BYTES,
        })
    }

    /// Caps the number of records (default 10,000). Saving a new record
    /// past it fails with [`StoreError::Full`].
    pub fn max_records(mut self, n: usize) -> Self {
        self.max_records = n;
        self
    }

    /// Caps the records' total size in bytes (default 100 MiB).
    pub fn max_bytes(mut self, n: u64) -> Self {
        self.max_bytes = n;
        self
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.dir
    }

    fn record_path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.json"))
    }

    fn lock_path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.lock"))
    }

    async fn blocking<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&DirectoryStore) -> Result<T, StoreError> + Send + 'static,
    {
        let this = self.clone();
        tokio::task::spawn_blocking(move || f(&this))
            .await
            .map_err(StoreError::other)?
    }

    fn put_sync(&self, key: &str, data: &[u8]) -> Result<(), StoreError> {
        check_key(key)?;
        let target = self.record_path(key);
        if !target.exists() {
            let (mut count, mut bytes) = (0usize, 0u64);
            for e in fs::read_dir(&self.dir)? {
                let e = e?;
                let name = e.file_name();
                let name = name.to_string_lossy();
                if is_record_file(&name) {
                    count += 1;
                    bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
            }
            if count + 1 > self.max_records {
                return Err(StoreError::Full(format!(
                    "{count} records (max_records {})",
                    self.max_records
                )));
            }
            if bytes + data.len() as u64 > self.max_bytes {
                return Err(StoreError::Full(format!(
                    "{} bytes (max_bytes {})",
                    bytes + data.len() as u64,
                    self.max_bytes
                )));
            }
        }
        let tmp = self.dir.join(format!(".{key}.{:016x}.tmp", random_u64()));
        let res = (|| {
            let mut f = create_new(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, &target)
        })();
        if let Err(e) = res {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        #[cfg(unix)]
        if let Ok(d) = fs::File::open(&self.dir) {
            let _ = d.sync_all();
        }
        Ok(())
    }

    fn list_sync(&self) -> Result<Vec<String>, StoreError> {
        let mut keys = Vec::new();
        for e in fs::read_dir(&self.dir)? {
            let e = e?;
            let name = e.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') && name.ends_with(".tmp") {
                // A write that crashed halfway; clean up old ones.
                let old = e
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| SystemTime::now().duration_since(t).ok())
                    .is_some_and(|age| age > TEMP_MAX_AGE);
                if old {
                    let _ = fs::remove_file(e.path());
                }
                continue;
            }
            if is_record_file(&name) {
                keys.push(name.trim_end_matches(".json").to_owned());
            }
        }
        keys.sort();
        Ok(keys)
    }

    fn try_claim_sync(&self, key: &str, owner: &str, lease: Duration) -> Result<bool, StoreError> {
        check_key(key)?;
        let path = self.lock_path(key);
        let lock = Lock::new(owner, lease).to_json();
        for attempt in 0..2 {
            match create_new(&path) {
                Ok(mut f) => {
                    f.write_all(&lock)?;
                    f.sync_all()?;
                    return Ok(true);
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
            if attempt == 1 || !lock_file_expired(&path, lease)? {
                return Ok(false);
            }
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(false)
    }

    fn release_sync(&self, key: &str, owner: &str) -> Result<(), StoreError> {
        check_key(key)?;
        let path = self.lock_path(key);
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        if serde_json::from_slice::<Lock>(&data).is_ok_and(|l| l.owner == owner) {
            remove_if_exists(&path)?;
        }
        Ok(())
    }
}

/// `<key>.json`, not a hidden or temporary file.
fn is_record_file(name: &str) -> bool {
    name.len() > ".json".len() && name.ends_with(".json") && !name.starts_with('.')
}

fn create_new(path: &Path) -> io::Result<fs::File> {
    let mut o = OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path)
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Whether the lock file at `path` has expired. A lock that can't be parsed
/// (a writer crashed, or is writing it right now) counts as expired once
/// the file is older than `lease`.
fn lock_file_expired(path: &Path, lease: Duration) -> io::Result<bool> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(e),
    };
    if let Ok(lock) = serde_json::from_slice::<Lock>(&data) {
        return Ok(lock.expired());
    }
    let age = fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| SystemTime::now().duration_since(t).ok())
        .unwrap_or_default();
    Ok(age > lease)
}

impl Store for DirectoryStore {
    fn put<'a>(&'a self, key: &'a str, data: &'a [u8]) -> StoreFuture<'a, ()> {
        let (key, data) = (key.to_owned(), data.to_vec());
        Box::pin(self.blocking(move |s| s.put_sync(&key, &data)))
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        let key = key.to_owned();
        Box::pin(self.blocking(move |s| {
            check_key(&key)?;
            match fs::read(s.record_path(&key)) {
                Ok(d) => Ok(Some(d)),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            }
        }))
    }

    fn list(&self) -> StoreFuture<'_, Vec<String>> {
        Box::pin(self.blocking(|s| s.list_sync()))
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        let key = key.to_owned();
        Box::pin(self.blocking(move |s| {
            check_key(&key)?;
            remove_if_exists(&s.record_path(&key))?;
            remove_if_exists(&s.lock_path(&key))?;
            Ok(())
        }))
    }

    fn try_claim<'a>(
        &'a self,
        key: &'a str,
        owner: &'a str,
        lease: Duration,
    ) -> StoreFuture<'a, bool> {
        let (key, owner) = (key.to_owned(), owner.to_owned());
        Box::pin(self.blocking(move |s| s.try_claim_sync(&key, &owner, lease)))
    }

    fn release<'a>(&'a self, key: &'a str, owner: &'a str) -> StoreFuture<'a, ()> {
        let (key, owner) = (key.to_owned(), owner.to_owned());
        Box::pin(self.blocking(move |s| s.release_sync(&key, &owner)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_fixture_parses() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../testdata/fallback/lock-v1.json"
        );
        let Ok(data) = fs::read(path) else {
            return; // Not in the repository checkout (e.g. a packaged crate).
        };
        let lock: Lock = serde_json::from_slice(&data).unwrap();
        assert_eq!(lock.owner, "3f6c2a9e8b7d4c1a");
        assert_eq!(lock.expires_at.to_rfc3339(), "2026-12-18T14:01:00+00:00");
        let back: serde_json::Value = serde_json::from_slice(&lock.to_json()).unwrap();
        let orig: serde_json::Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn keys_are_checked() {
        assert!(check_key("9f92a1f128f31badc8b41416176cd2d1").is_ok());
        for bad in ["", "../x", "a/b", ".hidden", "a\\b"] {
            assert!(check_key(bad).is_err(), "{bad}");
        }
    }
}
