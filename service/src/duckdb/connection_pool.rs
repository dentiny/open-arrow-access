use super::DuckDbDatabase;
use duckdb_session_wrapper::{ConnectionPool, PoolableConnection};
use open_arrow_access_core::{Error, ErrorKind, Result};

/// A checked-out connection, automatically returned to its pool on drop.
pub type PooledConnection<'a> = duckdb_session_wrapper::PooledConnection<'a, DuckDbDatabase>;

impl PoolableConnection for DuckDbDatabase {
    type Error = Error;

    fn try_clone_connection(&self) -> Result<Self> {
        self.try_clone()
    }

    fn pool_poisoned_error() -> Self::Error {
        Error::new(
            ErrorKind::Io,
            "duckdb_pool",
            "connection pool lock poisoned",
        )
    }
}

/// Reuse connections and their prepared statements while sharing one database.
/// Active checkouts grow on demand; retained idle connections are bounded.
pub struct DuckDbConnectionPool {
    inner: ConnectionPool<DuckDbDatabase>,
}

impl DuckDbConnectionPool {
    /// Retain at most 16 idle connections.
    pub fn new(database: DuckDbDatabase) -> Self {
        Self {
            inner: ConnectionPool::new(database),
        }
    }

    /// Retain at most `max_idle` connections, evicting the least recently returned.
    /// Zero disables idle retention. Active checkouts are not limited.
    pub fn with_max_idle(database: DuckDbDatabase, max_idle: usize) -> Self {
        Self {
            inner: ConnectionPool::with_max_idle(database, max_idle),
        }
    }

    /// Check out the most recently returned connection, or clone one if none is idle.
    /// The returned guard returns it to the pool on drop, including on errors.
    /// No pool lock is held while callers execute queries.
    pub fn get_connection(&self) -> Result<PooledConnection<'_>> {
        self.inner.get()
    }
}
