//! Rust client for [pushq](https://pushqueue.dev), the HTTP push task queue.
//!
//! Enqueue a task and pushq delivers it to your endpoint, with rate limits,
//! retries, scheduling and signed delivery. This crate has the async API
//! client ([`Client`]) and [`verify_signature`] for the app that receives
//! deliveries.
//!
//! ```no_run
//! use pushq::{Client, QueueConfig, RateLimits, Target, TaskCreate};
//!
//! # async fn run() -> pushq::Result<()> {
//! let pq = Client::new(std::env::var("PUSHQ_API_KEY").unwrap());
//!
//! // One queue per destination (or per customer), with its own rate limit.
//! pq.upsert_queue("emails", &QueueConfig {
//!     rate_limits: Some(RateLimits {
//!         max_dispatches_per_second: Some(10.0),
//!         max_concurrent_dispatches: Some(5),
//!         ..Default::default()
//!     }),
//!     target: Some(Target {
//!         base_url: Some("https://api.example.com".into()),
//!         signing_secret: Some(std::env::var("PUSHQ_SIGNING_SECRET").unwrap()),
//!         ..Default::default()
//!     }),
//!     ..Default::default()
//! }).await?;
//!
//! // POST https://api.example.com/hooks/send-welcome in an hour, at most once per task ID.
//! pq.create_task("emails", &TaskCreate {
//!     task_id: Some("welcome-user-42".into()),
//!     path: Some("/hooks/send-welcome".into()),
//!     json_body: Some(serde_json::json!({ "user_id": 42 })),
//!     delay_seconds: Some(3600.0),
//!     ..Default::default()
//! }).await?;
//! # Ok(()) }
//! ```
//!
//! ## Retries
//!
//! Calls that fail because of pushq or the network (connection errors,
//! timeouts, 502/503/504, 429, and 500 where repeating is safe) are retried
//! with exponential backoff for up to 30 seconds. `create_task` and
//! `create_tasks` generate a UUIDv7 `task_id` when you don't set one, so a
//! retry never enqueues a task twice. See [`RetryConfig`] to tune or turn
//! this off. Dropping a call's future stops its retries.
//!
//! ## Fallback store
//!
//! With [`ClientBuilder::fallback`], [`Client::enqueue`] saves a task it
//! can't create because pushq is unreachable or failing (after retries) to
//! a [`Store`] — a local [`DirectoryStore`], [`s3::S3Store`] (feature
//! `s3`), or your own — and sends it later in the background or on
//! [`Client::flush`]. See [`Fallback`].
//!
//! ## TLS
//!
//! The default `rustls` feature uses rustls. Turn off default features and
//! enable `native-tls` to use the platform's TLS instead.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_debug_implementations)]

mod client;
mod error;
pub mod fallback;
mod retry;
#[cfg(feature = "s3")]
#[cfg_attr(docsrs, doc(cfg(feature = "s3")))]
pub mod s3;
pub mod store;
pub mod types;
pub mod webhooks;

pub use client::{Client, ClientBuilder, DEFAULT_BASE_URL};
pub use error::{ApiError, Error, Result};
pub use fallback::{
    BatchEnqueueResult, EnqueueResult, EnqueueStatus, Fallback, FlushReport, RecordInfo,
};
pub use retry::RetryConfig;
pub use store::{DirectoryStore, Store, StoreError, StoreFuture};
pub use types::*;
pub use webhooks::{
    DEFAULT_TOLERANCE, Headers, VerificationError, sign, verify_signature,
    verify_signature_with_tolerance,
};

// Re-exported so you can build `json_body` values without adding the crate.
pub use serde_json;
