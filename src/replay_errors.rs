use std::fmt;

/// Send-safe error types for traffic replay system
#[derive(Debug, Clone)]
pub enum ReplayError {
    /// Database connection error
    ConnectionError(String),
    /// SQL execution error
    SqlExecutionError(String),
    /// Queue operation error
    QueueError(String),
    /// Configuration error
    ConfigError(String),
    /// Network error
    NetworkError(String),
    /// Timeout error
    TimeoutError(String),
    /// Generic error with message
    GenericError(String),
    /// Storage/RocksDB error
    StorageError(String),
    /// Serialization/deserialization error
    SerializationError(String),
    /// Query processing error
    QueryError(String),
    /// Invalid state error
    InvalidState(String),
    /// Startup/initialization error
    StartupError(String),
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplayError::ConnectionError(msg) => write!(f, "Connection error: {}", msg),
            ReplayError::SqlExecutionError(msg) => write!(f, "SQL execution error: {}", msg),
            ReplayError::QueueError(msg) => write!(f, "Queue error: {}", msg),
            ReplayError::ConfigError(msg) => write!(f, "Configuration error: {}", msg),
            ReplayError::NetworkError(msg) => write!(f, "Network error: {}", msg),
            ReplayError::TimeoutError(msg) => write!(f, "Timeout error: {}", msg),
            ReplayError::GenericError(msg) => write!(f, "Error: {}", msg),
            ReplayError::StorageError(msg) => write!(f, "Storage error: {}", msg),
            ReplayError::SerializationError(msg) => write!(f, "Serialization error: {}", msg),
            ReplayError::QueryError(msg) => write!(f, "Query error: {}", msg),
            ReplayError::InvalidState(msg) => write!(f, "Invalid state: {}", msg),
            ReplayError::StartupError(msg) => write!(f, "Startup error: {}", msg),
        }
    }
}

impl std::error::Error for ReplayError {}

// ReplayError is Send + Sync by design (all fields are String which is Send + Sync)
unsafe impl Send for ReplayError {}
unsafe impl Sync for ReplayError {}

/// Convert various error types to ReplayError
impl From<tokio_postgres::Error> for ReplayError {
    fn from(err: tokio_postgres::Error) -> Self {
        ReplayError::SqlExecutionError(err.to_string())
    }
}

impl From<bb8::RunError<tokio_postgres::Error>> for ReplayError {
    fn from(err: bb8::RunError<tokio_postgres::Error>) -> Self {
        ReplayError::ConnectionError(err.to_string())
    }
}

impl From<std::io::Error> for ReplayError {
    fn from(err: std::io::Error) -> Self {
        ReplayError::NetworkError(err.to_string())
    }
}

impl From<serde_json::Error> for ReplayError {
    fn from(err: serde_json::Error) -> Self {
        ReplayError::ConfigError(err.to_string())
    }
}

impl From<String> for ReplayError {
    fn from(err: String) -> Self {
        ReplayError::GenericError(err)
    }
}

impl From<&str> for ReplayError {
    fn from(err: &str) -> Self {
        ReplayError::GenericError(err.to_string())
    }
}

impl From<rocksdb::Error> for ReplayError {
    fn from(err: rocksdb::Error) -> Self {
        ReplayError::StorageError(err.to_string())
    }
}

impl From<bincode::Error> for ReplayError {
    fn from(err: bincode::Error) -> Self {
        ReplayError::SerializationError(err.to_string())
    }
}

/// Result type using ReplayError
pub type ReplayResult<T> = Result<T, ReplayError>;
