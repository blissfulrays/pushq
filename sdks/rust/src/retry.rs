//! Automatic retries of failed API calls, and the small helpers they need
//! (backoff jitter, UUIDv7 task IDs).

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

use crate::error::Error;

/// How a [`Client`](crate::Client) retries calls that failed because of
/// pushq or the network (connection errors, timeouts, 502/503/504, 429, and
/// 500 on calls that are safe to repeat). Set it with
/// [`ClientBuilder::retry`](crate::ClientBuilder::retry); turn retries off
/// with [`ClientBuilder::no_retry`](crate::ClientBuilder::no_retry).
///
/// Delays grow exponentially with full jitter: before retry `n` the client
/// waits a random time between zero and
/// `min(max_delay, initial_delay * 2^n)`, or the server's `Retry-After` on a
/// 429/503. It stops once the next wait would end more than `max_elapsed`
/// after the call started, and returns the last error.
///
/// ```
/// use std::time::Duration;
/// let retry = pushq::RetryConfig {
///     max_elapsed: Duration::from_secs(10),
///     ..Default::default()
/// };
/// let pq = pushq::Client::builder().retry(retry).build()?;
/// # Ok::<(), pushq::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryConfig {
    /// Total time budget for a call, including waits between attempts.
    /// Default 30 seconds. Zero disables retries.
    pub max_elapsed: Duration,
    /// Base delay before the first retry. Default 500 ms.
    pub initial_delay: Duration,
    /// Cap on the delay between attempts. Default 10 seconds.
    pub max_delay: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        RetryConfig {
            max_elapsed: Duration::from_secs(30),
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl RetryConfig {
    pub(crate) fn enabled(&self) -> bool {
        !self.max_elapsed.is_zero()
    }

    /// One attempt per call, no retries.
    pub const DISABLED: RetryConfig = RetryConfig {
        max_elapsed: Duration::ZERO,
        initial_delay: Duration::from_millis(500),
        max_delay: Duration::from_secs(10),
    };

    /// The wait before retry number `n` (0-based), or `None` to stop.
    /// `elapsed` is the time since the call started.
    pub(crate) fn delay(
        &self,
        class: Class,
        failure: &Failure,
        n: u32,
        elapsed: Duration,
    ) -> Option<Duration> {
        if self.max_elapsed.is_zero() || !class.retries(failure) {
            return None;
        }
        let honours_retry_after = matches!(failure.err.status(), Some(429 | 503));
        let delay = match failure.retry_after {
            Some(ra) if honours_retry_after => ra,
            _ => {
                let cap = self
                    .initial_delay
                    .checked_mul(1u32.checked_shl(n.min(31)).unwrap_or(u32::MAX))
                    .unwrap_or(self.max_delay)
                    .min(self.max_delay);
                jitter(cap)
            }
        };
        (elapsed.saturating_add(delay) <= self.max_elapsed).then_some(delay)
    }
}

/// What a call may be retried on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Class {
    /// Repeating it changes nothing (reads, PUT, PATCH, pause/resume,
    /// deletes), or it's made repeatable (creates with a fixed ID): every
    /// retryable failure, including 500.
    Safe,
    /// Purge and run: only failures where the request never reached the
    /// server (connection refused, DNS) and 429.
    NotSent,
}

impl Class {
    fn retries(self, f: &Failure) -> bool {
        self.retries_err(&f.err)
    }

    fn retries_err(self, err: &Error) -> bool {
        match err {
            Error::Http(e) => {
                if self == Class::NotSent {
                    e.is_connect()
                } else {
                    e.is_connect() || e.is_timeout() || e.is_request() || e.is_body()
                }
            }
            Error::Api(e) => match e.status {
                429 => true,
                502..=504 => self != Class::NotSent,
                500 => self == Class::Safe,
                _ => false,
            },
            _ => false,
        }
    }
}

/// A failed attempt: the error and the response's `Retry-After`, if any.
#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) err: Error,
    pub(crate) retry_after: Option<Duration>,
}

impl Failure {
    /// Whether the request may have been processed: anything but a failure
    /// to connect (refused, DNS, TLS) or a 429.
    pub(crate) fn may_have_reached_server(&self) -> bool {
        may_have_reached_server(&self.err)
    }
}

/// See [`Failure::may_have_reached_server`].
pub(crate) fn may_have_reached_server(err: &Error) -> bool {
    match err {
        Error::Http(e) => !e.is_connect(),
        Error::Api(e) => e.status != 429,
        _ => true,
    }
}

/// Whether a failed create may be saved to the fallback store: pushq or
/// the network failed (connection errors, timeouts, 500, 502, 503, 504,
/// 429), which is exactly what a repeatable call is retried on.
pub(crate) fn deferrable(err: &Error) -> bool {
    Class::Safe.retries_err(err)
}

impl From<reqwest::Error> for Failure {
    fn from(e: reqwest::Error) -> Self {
        Failure {
            err: Error::Http(e),
            retry_after: None,
        }
    }
}

/// Parses `Retry-After`: delay seconds (fractions accepted) or an HTTP date.
pub(crate) fn parse_retry_after(v: &str) -> Option<Duration> {
    let v = v.trim();
    if let Ok(secs) = v.parse::<f64>() {
        return Duration::try_from_secs_f64(secs).ok();
    }
    let at = DateTime::parse_from_rfc2822(v).ok()?.with_timezone(&Utc);
    Some((at - Utc::now()).to_std().unwrap_or(Duration::ZERO))
}

/// A uniformly random duration in `[0, cap]`.
fn jitter(cap: Duration) -> Duration {
    let nanos = cap.as_nanos().min(u64::MAX as u128) as u64;
    if nanos == 0 {
        return Duration::ZERO;
    }
    Duration::from_nanos(random_u64() % nanos.saturating_add(1))
}

/// 64 unpredictable bits without a dependency: SipHash keyed by the
/// standard library's OS-seeded `RandomState`, over a process-wide counter
/// and the clock.
pub(crate) fn random_u64() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut h = RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    h.write_u128(now.as_nanos());
    h.finish()
}

/// A new UUIDv7 (RFC 9562) as a lowercase hyphenated string: 48-bit Unix
/// millisecond timestamp, version 7, variant `10`, the rest random.
pub(crate) fn uuid_v7() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let mut b = [0u8; 16];
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6..8].copy_from_slice(&random_u64().to_be_bytes()[..2]);
    b[8..].copy_from_slice(&random_u64().to_be_bytes());
    b[6] = 0x70 | (b[6] & 0x0f);
    b[8] = 0x80 | (b[8] & 0x3f);
    let mut s = String::with_capacity(36);
    for (i, byte) in b.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            s.push('-');
        }
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ApiError;

    fn api(status: u16, retry_after: Option<Duration>) -> Failure {
        Failure {
            err: Error::Api(ApiError {
                status,
                code: "x".into(),
                detail: String::new(),
            }),
            retry_after,
        }
    }

    /// `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`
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

    #[test]
    fn uuid_v7_format() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..1000 {
            let id = uuid_v7();
            assert!(is_uuid_v7(&id), "{id}");
            // The server's task_id rule: ^[A-Za-z0-9_-]{1,500}$
            assert!(
                id.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            );
            assert!(seen.insert(id), "duplicate id");
        }
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let id = uuid_v7().replace('-', "");
        let ts = u64::from_str_radix(&id[..12], 16).unwrap();
        assert!(ts.abs_diff(ms) < 5_000, "timestamp {ts} vs {ms}");
        assert!(!is_uuid_v7("0190a6e0-0000-4000-8000-000000000000"));
    }

    #[test]
    fn retry_after_parsing() {
        assert_eq!(parse_retry_after("2"), Some(Duration::from_secs(2)));
        assert_eq!(parse_retry_after(" 0.5 "), Some(Duration::from_millis(500)));
        assert_eq!(parse_retry_after("-1"), None);
        assert_eq!(parse_retry_after("soon"), None);
        assert_eq!(
            parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(Duration::ZERO)
        );
        let later = (Utc::now() + chrono::Duration::seconds(120)).to_rfc2822();
        let d = parse_retry_after(&later).unwrap();
        assert!(d > Duration::from_secs(100) && d <= Duration::from_secs(120));
    }

    #[test]
    fn classes_and_budget() {
        let cfg = RetryConfig::default();
        let zero = Duration::ZERO;
        for s in [500, 502, 503, 504, 429] {
            assert!(cfg.delay(Class::Safe, &api(s, None), 0, zero).is_some());
        }
        for s in [400, 401, 403, 404, 409, 422] {
            assert!(cfg.delay(Class::Safe, &api(s, None), 0, zero).is_none());
        }
        assert!(
            cfg.delay(Class::NotSent, &api(503, None), 0, zero)
                .is_none()
        );
        assert!(
            cfg.delay(Class::NotSent, &api(429, None), 0, zero)
                .is_some()
        );

        // Backoff stays within min(max_delay, initial * 2^n).
        for n in 0..40 {
            let d = cfg.delay(Class::Safe, &api(503, None), n, zero).unwrap();
            let cap = Duration::from_millis(500)
                .saturating_mul(1 << n.min(20))
                .min(Duration::from_secs(10));
            assert!(d <= cap, "n={n}: {d:?} > {cap:?}");
        }
        // Retry-After wins on 429/503, and stops retries past the budget.
        let ra = Some(Duration::from_secs(7));
        assert_eq!(cfg.delay(Class::Safe, &api(429, ra), 0, zero), ra);
        assert_eq!(cfg.delay(Class::Safe, &api(503, ra), 3, zero), ra);
        assert!(
            cfg.delay(Class::Safe, &api(429, ra), 0, Duration::from_secs(24))
                .is_none()
        );
        // The budget: the next wait would end past max_elapsed.
        let slow = RetryConfig {
            initial_delay: Duration::from_secs(10),
            max_delay: Duration::from_secs(10),
            ..cfg
        };
        assert!(
            slow.delay(
                Class::Safe,
                &api(503, Some(Duration::from_secs(11))),
                0,
                Duration::from_secs(20)
            )
            .is_none()
        );
        assert!(
            RetryConfig::DISABLED
                .delay(Class::Safe, &api(503, None), 0, zero)
                .is_none()
        );
    }
}
