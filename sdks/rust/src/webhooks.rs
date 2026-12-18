//! Verifying pushq deliveries in your receiving app.
//!
//! pushq signs deliveries with the [Standard Webhooks] scheme: HMAC-SHA256
//! over `"{webhook-id}.{webhook-timestamp}.{body}"`, sent in the
//! `webhook-signature` header as `v1,<base64>`.
//!
//! [Standard Webhooks]: https://www.standardwebhooks.com/

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

/// The timestamp tolerance [`verify_signature`] uses: 5 minutes.
pub const DEFAULT_TOLERANCE: Duration = Duration::from_secs(300);

/// A delivery that failed verification. Answer it with 401.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationError {
    reason: &'static str,
}

impl VerificationError {
    fn new(reason: &'static str) -> Self {
        VerificationError { reason }
    }

    /// Why verification failed.
    pub fn reason(&self) -> &str {
        self.reason
    }
}

impl fmt::Display for VerificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pushq webhook verification failed: {}", self.reason)
    }
}

impl std::error::Error for VerificationError {}

/// Header collections [`verify_signature`] can read. Lookups are
/// case-insensitive.
///
/// Implemented for [`http::HeaderMap`] (axum, hyper, reqwest, …), string
/// maps, and slices or vectors of `(name, value)` pairs. For a framework with
/// its own header type, collect the three `webhook-*` headers into a
/// `Vec<(&str, &str)>`.
pub trait Headers {
    /// The value of header `name` (lowercase), if present.
    fn header(&self, name: &str) -> Option<&str>;
}

impl Headers for http::HeaderMap {
    fn header(&self, name: &str) -> Option<&str> {
        self.get(name).and_then(|v| v.to_str().ok())
    }
}

impl<K: AsRef<str>, V: AsRef<str>, S> Headers for HashMap<K, V, S> {
    fn header(&self, name: &str) -> Option<&str> {
        find(self.iter(), name)
    }
}

impl<K: AsRef<str>, V: AsRef<str>> Headers for BTreeMap<K, V> {
    fn header(&self, name: &str) -> Option<&str> {
        find(self.iter(), name)
    }
}

impl<K: AsRef<str>, V: AsRef<str>> Headers for [(K, V)] {
    fn header(&self, name: &str) -> Option<&str> {
        find(self.iter().map(|(k, v)| (k, v)), name)
    }
}

impl<K: AsRef<str>, V: AsRef<str>> Headers for Vec<(K, V)> {
    fn header(&self, name: &str) -> Option<&str> {
        self.as_slice().header(name)
    }
}

impl<K: AsRef<str>, V: AsRef<str>, const N: usize> Headers for [(K, V); N] {
    fn header(&self, name: &str) -> Option<&str> {
        self.as_slice().header(name)
    }
}

impl<H: Headers + ?Sized> Headers for &H {
    fn header(&self, name: &str) -> Option<&str> {
        (**self).header(name)
    }
}

fn find<'a, K, V>(mut it: impl Iterator<Item = (&'a K, &'a V)>, name: &str) -> Option<&'a str>
where
    K: AsRef<str> + 'a,
    V: AsRef<str> + 'a,
{
    it.find(|(k, _)| k.as_ref().eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_ref())
}

/// Verifies a pushq delivery and returns its webhook ID
/// (`"queue/task_id"`). The ID is stable across retries, so use it as an
/// idempotency key.
///
/// `payload` must be the raw request body, exactly as received. Timestamps
/// more than [`DEFAULT_TOLERANCE`] (5 minutes) from now are rejected; use
/// [`verify_signature_with_tolerance`] to change that.
///
/// ```
/// # let secret = "whsec_dGVzdC1zZWNyZXQ=";
/// # let body = br#"{"user_id":42}"#;
/// # let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
/// # let sig = pushq::sign(secret, "emails/welcome-42", now, body).unwrap();
/// # let ts = now.to_string();
/// # let headers = [("webhook-id", "emails/welcome-42"), ("webhook-timestamp", ts.as_str()), ("webhook-signature", sig.as_str())];
/// match pushq::verify_signature(secret, &headers, body) {
///     Ok(id) => assert_eq!(id, "emails/welcome-42"),
///     Err(_) => { /* respond 401 */ }
/// }
/// ```
pub fn verify_signature<H: Headers + ?Sized>(
    secret: &str,
    headers: &H,
    payload: &[u8],
) -> Result<String, VerificationError> {
    verify_signature_with_tolerance(secret, headers, payload, Some(DEFAULT_TOLERANCE))
}

/// Like [`verify_signature`] with your own timestamp tolerance. `None`
/// disables the timestamp check.
pub fn verify_signature_with_tolerance<H: Headers + ?Sized>(
    secret: &str,
    headers: &H,
    payload: &[u8],
    tolerance: Option<Duration>,
) -> Result<String, VerificationError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    verify_at(secret, headers, payload, tolerance, now)
}

pub(crate) fn verify_at<H: Headers + ?Sized>(
    secret: &str,
    headers: &H,
    payload: &[u8],
    tolerance: Option<Duration>,
    now: i64,
) -> Result<String, VerificationError> {
    let (Some(id), Some(ts_raw), Some(sig_header)) = (
        headers.header("webhook-id").filter(|s| !s.is_empty()),
        headers
            .header("webhook-timestamp")
            .filter(|s| !s.is_empty()),
        headers
            .header("webhook-signature")
            .filter(|s| !s.is_empty()),
    ) else {
        return Err(VerificationError::new(
            "missing webhook-id/-timestamp/-signature headers",
        ));
    };
    let ts: i64 = ts_raw
        .trim()
        .parse()
        .map_err(|_| VerificationError::new("invalid timestamp"))?;
    if let Some(tol) = tolerance.filter(|t| !t.is_zero())
        && now.abs_diff(ts) > tol.as_secs()
    {
        return Err(VerificationError::new("timestamp outside tolerance"));
    }

    let expected = mac(secret, id, ts, payload)?;
    let b64 = base64::engine::general_purpose::STANDARD;
    for part in sig_header.split_whitespace() {
        let Some(("v1", sig)) = part.split_once(',') else {
            continue;
        };
        let Ok(candidate) = b64.decode(sig) else {
            continue;
        };
        if bool::from(expected.as_slice().ct_eq(&candidate)) {
            return Ok(id.to_owned());
        }
    }
    Err(VerificationError::new("no matching signature"))
}

/// Computes the `v1,<base64>` signature pushq sends for a delivery. Useful
/// for tests and tooling.
///
/// `secret` is a `whsec_<base64>` secret (the base64 part is the key) or any
/// other string (used as the key as-is).
pub fn sign(
    secret: &str,
    msg_id: &str,
    timestamp: i64,
    payload: &[u8],
) -> Result<String, VerificationError> {
    let sig = mac(secret, msg_id, timestamp, payload)?;
    Ok(format!(
        "v1,{}",
        base64::engine::general_purpose::STANDARD.encode(sig)
    ))
}

fn mac(secret: &str, id: &str, ts: i64, payload: &[u8]) -> Result<Vec<u8>, VerificationError> {
    let key = match secret.strip_prefix("whsec_") {
        Some(enc) => base64::engine::general_purpose::STANDARD
            .decode(enc)
            .map_err(|_| VerificationError::new("invalid whsec_ secret"))?,
        None => secret.as_bytes().to_vec(),
    };
    let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(&key)
        .map_err(|_| VerificationError::new("invalid secret"))?;
    m.update(format!("{id}.{ts}.").as_bytes());
    m.update(payload);
    Ok(m.finalize().into_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "whsec_dGVzdC1zZWNyZXQ=";
    const TS: i64 = 1_700_000_000;
    const TOL: Option<Duration> = Some(DEFAULT_TOLERANCE);

    fn headers(sig: &str) -> Vec<(&'static str, String)> {
        vec![
            ("Webhook-Id", "q/t1".to_string()),
            ("webhook-timestamp", TS.to_string()),
            ("webhook-signature", format!("v1,AAAA {sig}")),
        ]
    }

    #[test]
    fn round_trip() {
        let payload = br#"{"a":1}"#;
        let sig = sign(SECRET, "q/t1", TS, payload).unwrap();
        let h = headers(&sig);
        assert_eq!(verify_at(SECRET, &h, payload, TOL, TS).unwrap(), "q/t1");
        assert!(
            verify_at(SECRET, &h, br#"{"a":1}x"#, TOL, TS).is_err(),
            "tampered payload"
        );
        assert!(
            verify_at("whsec_d3Jvbmc=", &h, payload, TOL, TS).is_err(),
            "wrong secret"
        );
        assert_eq!(
            verify_at(SECRET, &h, payload, TOL, TS + 3600)
                .unwrap_err()
                .reason(),
            "timestamp outside tolerance"
        );
        assert!(
            verify_at(SECRET, &h, payload, None, TS + 3600).is_ok(),
            "tolerance disabled"
        );
    }

    #[test]
    fn matches_go_sdk_signature() {
        // Same inputs as the other SDKs' tests; must produce the same bytes.
        let sig = sign(SECRET, "q/t1", TS, br#"{"a":1}"#).unwrap();
        let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(b"test-secret").unwrap();
        m.update(b"q/t1.1700000000.{\"a\":1}");
        let want = base64::engine::general_purpose::STANDARD.encode(m.finalize().into_bytes());
        assert_eq!(sig, format!("v1,{want}"));
    }

    #[test]
    fn plain_secret_and_http_headermap() {
        let sig = sign("plain", "q/t2", TS, b"x").unwrap();
        let mut h = http::HeaderMap::new();
        h.insert("webhook-id", "q/t2".parse().unwrap());
        h.insert("webhook-timestamp", TS.to_string().parse().unwrap());
        h.insert("webhook-signature", sig.parse().unwrap());
        assert_eq!(verify_at("plain", &h, b"x", TOL, TS).unwrap(), "q/t2");
    }

    #[test]
    fn missing_headers() {
        let h: HashMap<String, String> = HashMap::new();
        assert!(verify_at(SECRET, &h, b"", TOL, TS).is_err());
        let h = [
            ("webhook-id", "q/t1"),
            ("webhook-timestamp", "nope"),
            ("webhook-signature", "v1,x"),
        ];
        assert_eq!(
            verify_at(SECRET, &h, b"", TOL, TS).unwrap_err().reason(),
            "invalid timestamp"
        );
    }
}
