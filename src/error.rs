//! Crate error type, error classification, and convenience result alias.

use std::fmt;
use std::io;

/// Convenient result alias for fallible operations across the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Coarse classification for structured error handling without string-grepping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Filesystem or transport I/O error.
    Io,
    /// JSON serialization or deserialization error.
    Json,
    /// Invalid user, config, or protocol input.
    InvalidInput,
    /// Operation cancelled by operator or shutdown signal.
    Cancelled,
    /// Operation exceeded its configured deadline.
    Timeout,
    /// Transient upstream rate limit or overload.
    RateLimited,
    /// Uncategorized runtime error.
    Other,
}

/// Failure returned by storage, engine, kernel, bootloader, or plugin operations.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

impl Error {
    /// Construct a plain message error.
    #[must_use]
    pub fn msg(message: impl Into<String>) -> Self {
        Self::with_kind(ErrorKind::Other, message)
    }

    /// Construct a typed message error.
    #[must_use]
    pub fn with_kind(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    /// Wrap an I/O error with human-readable context.
    #[must_use]
    pub fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self {
            kind: ErrorKind::Io,
            message: context.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Wrap a JSON error with human-readable context (e.g. file path).
    #[must_use]
    pub fn json(context: impl Into<String>, source: serde_json::Error) -> Self {
        Self {
            kind: ErrorKind::Json,
            message: context.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Construct a cancellation error.
    #[must_use]
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::with_kind(ErrorKind::Cancelled, message)
    }

    /// Construct a timeout error.
    #[must_use]
    pub fn timeout(message: impl Into<String>) -> Self {
        Self::with_kind(ErrorKind::Timeout, message)
    }

    /// Construct an invalid-input error.
    #[must_use]
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::with_kind(ErrorKind::InvalidInput, message)
    }

    /// Coarse classification of this error.
    #[must_use]
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Whether this error represents an operator/shutdown cancellation.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self.kind, ErrorKind::Cancelled)
    }

    /// Whether this error represents a timeout.
    #[must_use]
    pub const fn is_timeout(&self) -> bool {
        matches!(self.kind, ErrorKind::Timeout)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.source {
            Some(source) => write!(f, "{}: {source}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|err| err as &(dyn std::error::Error + 'static))
    }
}

impl From<io::Error> for Error {
    fn from(source: io::Error) -> Self {
        Self::io("i/o error", source)
    }
}

impl From<serde_json::Error> for Error {
    fn from(source: serde_json::Error) -> Self {
        Self::json("json error", source)
    }
}

const _: () = {
    const fn assert_error_traits<T: std::error::Error + Send + Sync + 'static>() {}
    assert_error_traits::<Error>();
};
