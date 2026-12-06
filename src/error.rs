//! Crate error type and convenience alias.

use std::fmt;
use std::io;

/// Convenient result alias for fallible operations across the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Failure returned by kernel, bus, storage, engine, or adapter operations.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorKind {
    Io,
    Json,
    InvalidInput,
    Protocol,
    AdapterUnavailable,
    Engine,
    Boot,
    Other,
}

impl Error {
    fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    fn with_source<E>(kind: ErrorKind, message: impl Into<String>, source: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        Self {
            kind,
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Construct an invalid-input error.
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidInput, message)
    }

    /// Construct a bus/wire protocol error.
    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Protocol, message)
    }

    /// Construct an error indicating that a target Comms adapter is not connected.
    pub fn adapter_unavailable(adapter: &str) -> Self {
        Self::new(
            ErrorKind::AdapterUnavailable,
            format!("adapter not connected: {adapter}"),
        )
    }

    /// Construct an engine execution or output-parsing error.
    pub fn engine(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Engine, message)
    }

    /// Construct a Layer 0 bootloader/rollback error.
    pub fn boot(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Boot, message)
    }

    /// Construct a general operational error.
    pub fn other(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Other, message)
    }

    /// Wrap an I/O error with human-readable context.
    pub fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self::with_source(ErrorKind::Io, context, source)
    }

    /// Whether this error indicates an adapter is temporarily disconnected.
    #[must_use]
    pub fn is_adapter_unavailable(&self) -> bool {
        self.kind == ErrorKind::AdapterUnavailable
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
        Self::with_source(ErrorKind::Io, "i/o error", source)
    }
}

impl From<serde_json::Error> for Error {
    fn from(source: serde_json::Error) -> Self {
        Self::with_source(ErrorKind::Json, "json error", source)
    }
}

const _: () = {
    const fn assert_error_traits<T: std::error::Error + Send + Sync + 'static>() {}
    assert_error_traits::<Error>();
};
