//! Error type shared by every queue in this crate.
//!
//! The two "control-flow" outcomes of the Python API — `queue.Empty` and
//! `queue.Full` — map to [`Error::Empty`] and [`Error::Full`]; everything
//! else (`ValueError`, `sqlite3.Error`, `OSError`, pickling errors) maps to
//! the remaining variants.

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by the persistent queues.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No item is available right now (`persistqueue.exceptions.Empty`).
    #[error("queue is empty")]
    Empty,
    /// The queue has reached its `maxsize` (`persistqueue.exceptions.Full`).
    #[error("queue is full")]
    Full,
    /// `task_done()` was called more times than there were `put()`s
    /// (Python raises `ValueError("task_done() called too many times.")`).
    #[error("task_done() called too many times")]
    TaskDoneTooMany,
    /// The caller passed an inconsistent combination of arguments
    /// (Python raises `ValueError`).
    #[error("invalid argument: {0}")]
    InvalidInput(String),
    /// A queue is not in a usable state, e.g. closed or never opened.
    #[error("queue is not open")]
    NotOpen,
    /// On-disk metadata and chunk contents disagree, or a frame is truncated.
    #[error("corrupted queue data: {0}")]
    Corrupted(String),
    /// A frame ended before a full value could be read.
    #[error("unexpected end of data")]
    UnexpectedEof,
    /// Underlying filesystem error.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// Serializing an item failed.
    #[error("serialization failed: {0}")]
    Serialize(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Deserializing an item failed.
    #[error("deserialization failed: {0}")]
    Deserialize(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// SQLite returned an error.
    #[cfg(feature = "sqlite")]
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// MySQL returned an error.
    #[cfg(feature = "mysql")]
    #[error("mysql error: {0}")]
    Mysql(#[from] mysql::Error),
}

impl Error {
    /// `true` when the error is [`Error::Empty`] (Python: `except Empty`).
    pub fn is_empty(&self) -> bool {
        matches!(self, Error::Empty)
    }

    /// `true` when the error is [`Error::Full`] (Python: `except Full`).
    pub fn is_full(&self) -> bool {
        matches!(self, Error::Full)
    }

    /// `true` when the error denotes corrupted or truncated on-disk data.
    pub fn is_corrupted(&self) -> bool {
        matches!(self, Error::Corrupted(_) | Error::UnexpectedEof)
    }

    /// Build an [`Error::Corrupted`] with a formatted message.
    pub(crate) fn corrupted(msg: impl Into<String>) -> Error {
        Error::Corrupted(msg.into())
    }
}

impl From<Error> for std::io::Error {
    fn from(err: Error) -> Self {
        match err {
            Error::Io(e) => e,
            other => std::io::Error::new(std::io::ErrorKind::Other, other.to_string()),
        }
    }
}

/// Box a foreign error type without depending on its concrete type.
pub(crate) fn boxed<E>(err: E) -> Box<dyn std::error::Error + Send + Sync>
where
    E: std::error::Error + Send + Sync + 'static,
{
    Box::new(err)
}

/// Convert an `io::Error` into [`Error::UnexpectedEof`] when it denotes a
/// truncated frame, otherwise into [`Error::Io`].
pub(crate) fn eof_as_corrupted(err: std::io::Error) -> Error {
    if err.kind() == std::io::ErrorKind::UnexpectedEof {
        Error::UnexpectedEof
    } else {
        Error::Io(err)
    }
}
