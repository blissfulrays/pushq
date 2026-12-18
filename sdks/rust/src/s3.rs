//! [`S3Store`]: a fallback store in Amazon S3 or an S3-compatible service.
//! Needs the `s3` feature.

use std::time::{Duration, SystemTime};

use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::put_object::builders::PutObjectFluentBuilder;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::ServerSideEncryption;

use crate::store::{Lock, Store, StoreError, StoreFuture, check_key};

/// The AWS SDK version this module is built against, so you can build an
/// [`aws_sdk_s3::Client`] that matches.
pub use aws_sdk_s3;

/// Server-side encryption for the objects an [`S3Store`] writes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Sse {
    /// SSE-S3 (`AES256`).
    Aes256,
    /// SSE-KMS (`aws:kms`), with the bucket's default key or `key_id`.
    Kms { key_id: Option<String> },
}

/// Keeps fallback records in an S3 bucket: `<prefix>pending/<key>.json`,
/// with locks at `<prefix>locks/<key>.lock` taken with conditional writes
/// (`If-None-Match: *`, `If-Match`). Works for serverless functions and for
/// any number of processes (in any pushq SDK) sharing one prefix.
///
/// The credentials need `s3:PutObject`, `s3:GetObject` and
/// `s3:DeleteObject` on `<bucket>/<prefix>*`, and `s3:ListBucket` on the
/// bucket (conditioned on `s3:prefix` if you like).
///
/// Services without conditional writes (501 or 400 `InvalidArgument`) get a
/// plain write instead and the claim always succeeds; then two clients may
/// send a record at the same time, and pushq's task ID check keeps it from
/// being created twice.
///
/// ```no_run
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// use pushq::s3::{S3Store, Sse};
///
/// let store = S3Store::from_env("my-bucket").await.prefix("pushq/").sse(Sse::Aes256);
/// // Or with your own client: S3Store::new(aws_sdk_s3::Client::new(&config), "my-bucket")
/// let pq = pushq::Client::builder()
///     .api_key("pq_...")
///     .fallback(pushq::Fallback::new(store))
///     .build()?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct S3Store {
    client: S3Client,
    bucket: String,
    prefix: String,
    sse: Option<Sse>,
    max_records: Option<usize>,
}

impl S3Store {
    /// A store in `bucket` using your S3 client, with prefix `pushq/`.
    pub fn new(client: S3Client, bucket: impl Into<String>) -> Self {
        S3Store {
            client,
            bucket: bucket.into(),
            prefix: "pushq/".into(),
            sse: None,
            max_records: None,
        }
    }

    /// A store in `bucket` with a client configured from the environment
    /// (the standard AWS credential and region chain).
    pub async fn from_env(bucket: impl Into<String>) -> Self {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        Self::new(S3Client::new(&config), bucket)
    }

    /// The key prefix (default `pushq/`); a `/` is added if missing.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        let mut p = prefix.into();
        if !p.is_empty() && !p.ends_with('/') {
            p.push('/');
        }
        self.prefix = p;
        self
    }

    /// Server-side encryption for records and locks (none by default:
    /// the bucket's default applies).
    pub fn sse(mut self, sse: Sse) -> Self {
        self.sse = Some(sse);
        self
    }

    /// Caps the number of records (unlimited by default). Saving a new
    /// record past it fails with [`StoreError::Full`]. Checking it lists the
    /// prefix on every new record.
    pub fn max_records(mut self, n: usize) -> Self {
        self.max_records = Some(n);
        self
    }

    fn record_key(&self, key: &str) -> String {
        format!("{}pending/{key}.json", self.prefix)
    }

    fn lock_key(&self, key: &str) -> String {
        format!("{}locks/{key}.lock", self.prefix)
    }

    fn put_request(&self, object: String, data: Vec<u8>) -> PutObjectFluentBuilder {
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(object)
            .content_type("application/json")
            .body(ByteStream::from(data));
        match &self.sse {
            Some(Sse::Aes256) => req = req.server_side_encryption(ServerSideEncryption::Aes256),
            Some(Sse::Kms { key_id }) => {
                req = req.server_side_encryption(ServerSideEncryption::AwsKms);
                if let Some(id) = key_id {
                    req = req.ssekms_key_id(id);
                }
            }
            None => {}
        }
        req
    }

    /// The object's bytes, ETag and last-modified time, or `None` if it
    /// doesn't exist.
    async fn get_object(&self, object: String) -> Result<Option<Object>, StoreError> {
        let res = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(object)
            .send()
            .await;
        match res {
            Ok(out) => {
                let etag = out.e_tag().unwrap_or_default().to_owned();
                let modified = out
                    .last_modified()
                    .and_then(|t| SystemTime::try_from(*t).ok());
                let data = out.body.collect().await.map_err(StoreError::other)?;
                Ok(Some(Object {
                    data: data.into_bytes().to_vec(),
                    etag,
                    modified,
                }))
            }
            Err(e) if status(&e) == Some(404) || code(&e) == Some("NoSuchKey") => Ok(None),
            Err(e) => Err(sdk_error(e)),
        }
    }

    async fn delete_object(&self, object: String) -> Result<(), StoreError> {
        match self
            .client
            .delete_object()
            .bucket(&self.bucket)
            .key(object)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if status(&e) == Some(404) => Ok(()),
            Err(e) => Err(sdk_error(e)),
        }
    }

    async fn list_keys(&self) -> Result<Vec<String>, StoreError> {
        let prefix = format!("{}pending/", self.prefix);
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let out = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&prefix)
                .set_continuation_token(token.take())
                .send()
                .await
                .map_err(sdk_error)?;
            for obj in out.contents() {
                let Some(name) = obj.key().and_then(|k| k.strip_prefix(&prefix)) else {
                    continue;
                };
                if let Some(k) = name.strip_suffix(".json")
                    && check_key(k).is_ok()
                {
                    keys.push(k.to_owned());
                }
            }
            match out.next_continuation_token() {
                Some(t) if out.is_truncated() == Some(true) => token = Some(t.to_owned()),
                _ => break,
            }
        }
        Ok(keys)
    }

    async fn put_record(&self, key: &str, data: &[u8]) -> Result<(), StoreError> {
        check_key(key)?;
        if let Some(max) = self.max_records {
            let keys = self.list_keys().await?;
            if keys.len() >= max && !keys.iter().any(|k| k == key) {
                return Err(StoreError::Full(format!(
                    "{} records (max_records {max})",
                    keys.len()
                )));
            }
        }
        self.put_request(self.record_key(key), data.to_vec())
            .send()
            .await
            .map_err(sdk_error)?;
        Ok(())
    }

    async fn claim(&self, key: &str, owner: &str, lease: Duration) -> Result<bool, StoreError> {
        check_key(key)?;
        let object = self.lock_key(key);
        let lock = Lock::new(owner, lease).to_json();
        let res = self
            .put_request(object.clone(), lock.clone())
            .if_none_match("*")
            .send()
            .await;
        match res {
            Ok(_) => return Ok(true),
            Err(e) if unsupported(&e) => return self.plain_put(object, lock).await,
            Err(e) if status(&e) != Some(412) => return Err(sdk_error(e)),
            Err(_) => {}
        }
        // Someone holds it; take it over if it has expired.
        let Some(current) = self.get_object(object.clone()).await? else {
            // Released in the meantime; let the next pass take it.
            return Ok(false);
        };
        let expired = match serde_json::from_slice::<Lock>(&current.data) {
            Ok(l) => l.expired(),
            // Not a lock we can read: expired one lease after it was written.
            Err(_) => current
                .modified
                .and_then(|t| SystemTime::now().duration_since(t).ok())
                .is_some_and(|age| age > lease),
        };
        if !expired {
            return Ok(false);
        }
        let etag = current.etag;
        let res = self
            .put_request(object.clone(), lock.clone())
            .if_match(etag)
            .send()
            .await;
        match res {
            Ok(_) => Ok(true),
            Err(e) if status(&e) == Some(412) => Ok(false),
            Err(e) if unsupported(&e) => self.plain_put(object, lock).await,
            Err(e) => Err(sdk_error(e)),
        }
    }

    async fn plain_put(&self, object: String, data: Vec<u8>) -> Result<bool, StoreError> {
        self.put_request(object, data)
            .send()
            .await
            .map_err(sdk_error)?;
        Ok(true)
    }

    async fn unlock(&self, key: &str, owner: &str) -> Result<(), StoreError> {
        check_key(key)?;
        let object = self.lock_key(key);
        if let Some(current) = self.get_object(object.clone()).await?
            && serde_json::from_slice::<Lock>(&current.data).is_ok_and(|l| l.owner == owner)
        {
            self.delete_object(object).await?;
        }
        Ok(())
    }
}

/// An object read from S3.
struct Object {
    data: Vec<u8>,
    etag: String,
    modified: Option<SystemTime>,
}

fn status<E, R: HttpStatus>(e: &SdkError<E, R>) -> Option<u16> {
    e.raw_response().map(|r| r.status_code())
}

fn code<E: ProvideErrorMetadata, R>(e: &SdkError<E, R>) -> Option<&str> {
    e.as_service_error().and_then(|s| s.code())
}

/// The service doesn't support conditional writes.
fn unsupported<E: ProvideErrorMetadata, R: HttpStatus>(e: &SdkError<E, R>) -> bool {
    status(e) == Some(501) || (status(e) == Some(400) && code(e) == Some("InvalidArgument"))
}

fn sdk_error<E, R>(e: SdkError<E, R>) -> StoreError
where
    E: std::error::Error + Send + Sync + 'static,
    R: std::fmt::Debug + Send + Sync + 'static,
{
    StoreError::other(DisplayErrorContext(e).to_string())
}

/// The HTTP status of a raw response.
trait HttpStatus {
    fn status_code(&self) -> u16;
}

impl HttpStatus for aws_sdk_s3::config::http::HttpResponse {
    fn status_code(&self) -> u16 {
        self.status().as_u16()
    }
}

impl Store for S3Store {
    fn put<'a>(&'a self, key: &'a str, data: &'a [u8]) -> StoreFuture<'a, ()> {
        Box::pin(self.put_record(key, data))
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            check_key(key)?;
            Ok(self.get_object(self.record_key(key)).await?.map(|o| o.data))
        })
    }

    fn list(&self) -> StoreFuture<'_, Vec<String>> {
        Box::pin(self.list_keys())
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            check_key(key)?;
            self.delete_object(self.record_key(key)).await?;
            self.delete_object(self.lock_key(key)).await
        })
    }

    fn try_claim<'a>(
        &'a self,
        key: &'a str,
        owner: &'a str,
        lease: Duration,
    ) -> StoreFuture<'a, bool> {
        Box::pin(self.claim(key, owner, lease))
    }

    fn release<'a>(&'a self, key: &'a str, owner: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(self.unlock(key, owner))
    }
}
