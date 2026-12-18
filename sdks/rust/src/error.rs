use std::fmt;

/// An error returned by the pushq API (any non-2xx response, RFC 9457
/// problem+json).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// HTTP status code.
    pub status: u16,
    /// Machine-readable code: `already_exists`, `not_found`,
    /// `failed_precondition`, `invalid_argument`, …
    pub code: String,
    /// Human-readable explanation.
    pub detail: String,
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pushq: {} ({}): {}", self.code, self.status, self.detail)
    }
}

impl std::error::Error for ApiError {}

/// Everything a [`Client`](crate::Client) call can fail with.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The API answered with a non-2xx status.
    Api(ApiError),
    /// The request could not be sent or the response could not be read
    /// (connection refused, timeout, TLS, …).
    Http(reqwest::Error),
    /// A response body was not the JSON this SDK expected.
    Decode(serde_json::Error),
    /// The call was rejected before anything was sent.
    InvalidArgument(String),
    /// The fallback store failed (only passed to
    /// [`Fallback::on_error`](crate::Fallback::on_error)).
    Store(crate::store::StoreError),
}

impl Error {
    /// The API error, if this is one.
    pub fn api(&self) -> Option<&ApiError> {
        match self {
            Error::Api(e) => Some(e),
            _ => None,
        }
    }

    /// Whether this is an API error with the given code, e.g.
    /// `err.is_code("already_exists")`.
    pub fn is_code(&self, code: &str) -> bool {
        self.api().is_some_and(|e| e.code == code)
    }

    /// The HTTP status of an API error.
    pub fn status(&self) -> Option<u16> {
        self.api().map(|e| e.status)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Api(e) => e.fmt(f),
            Error::Http(e) => write!(f, "pushq: request failed: {e}"),
            Error::Decode(e) => write!(f, "pushq: unexpected response body: {e}"),
            Error::InvalidArgument(msg) => write!(f, "pushq: {msg}"),
            Error::Store(e) => write!(f, "pushq: fallback store: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Api(e) => Some(e),
            Error::Http(e) => Some(e),
            Error::Decode(e) => Some(e),
            Error::InvalidArgument(_) => None,
            Error::Store(e) => Some(e),
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Error::Http(e)
    }
}

impl From<crate::store::StoreError> for Error {
    fn from(e: crate::store::StoreError) -> Self {
        Error::Store(e)
    }
}

/// Shorthand for `Result<T, pushq::Error>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;
