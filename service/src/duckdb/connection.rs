//! Keep scratch storage alive for every DuckDB connection, including import workers.
use super::{CachePolicy, error};
use ::duckdb::Connection;
use duckdb_session_wrapper::{
    ConnectionOptions, ExtensionSpec, RemoteAttachConfig, load_community_extension, quote_ident,
};
use open_arrow_access_core::Result;
use std::{ops::Deref, path::Path};

/// A column described by DuckDB, retaining its SQL type name.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TableColumn {
    pub(crate) name: String,
    pub(crate) data_type: String,
}

pub(crate) struct ManagedConnection {
    inner: duckdb_session_wrapper::ManagedConnection,
    cache_policy: CachePolicy,
}

impl ManagedConnection {
    fn base_options() -> ConnectionOptions {
        ConnectionOptions::new().enable_external_file_cache(false)
    }

    pub(crate) fn in_memory() -> Result<Self> {
        let inner = duckdb_session_wrapper::ManagedConnection::open_in_memory(&Self::base_options())
            .map_err(error::session)?;
        Ok(Self {
            inner,
            cache_policy: CachePolicy::on_disk(),
        })
    }

    pub(crate) fn open(path: impl AsRef<Path>, read_only: bool) -> Result<Self> {
        let options = Self::base_options().read_only(read_only);
        let inner = duckdb_session_wrapper::ManagedConnection::open_local(path, &options)
            .map_err(error::session)?;
        Ok(Self {
            inner,
            cache_policy: CachePolicy::on_disk(),
        })
    }

    /// Initialize secrets before attaching an existing local or remote database.
    /// The script is trusted caller SQL, executed once per database instance.
    pub(crate) fn connect(
        location: &str,
        init_sql: Option<&str>,
        cache_policy: CachePolicy,
    ) -> Result<Self> {
        cache_policy.validate()?;
        let mut options = Self::base_options()
            .with_extension(ExtensionSpec::community("cache_httpfs"))
            .with_cache_policy(cache_policy.to_wrapper())
            .with_remote_attach(RemoteAttachConfig::new(location));
        if let Some(sql) = init_sql {
            options = options.init_sql(sql);
        }
        let inner = duckdb_session_wrapper::ManagedConnection::open_in_memory(&options)
            .map_err(error::session)?;
        Ok(Self {
            inner,
            cache_policy,
        })
    }

    pub(crate) fn in_memory_with_init(
        init_sql: Option<&str>,
        cache_policy: CachePolicy,
    ) -> Result<Self> {
        cache_policy.validate()?;
        let mut options = Self::base_options();
        if let Some(sql) = init_sql {
            options = options.init_sql(sql);
        }
        let inner = duckdb_session_wrapper::ManagedConnection::open_in_memory(&options)
            .map_err(error::session)?;
        Ok(Self {
            inner,
            cache_policy,
        })
    }

    /// Scratch storage is retained by clones. A caller-configured cache directory
    /// is not removed on close. No full database copy is made.
    pub(crate) fn configure_remote_cache(&self) -> Result<()> {
        load_community_extension(&self.inner, "cache_httpfs").map_err(error::cache_config)?;
        self.inner
            .configure_cache_httpfs(&self.cache_policy.to_wrapper())
            .map_err(error::cache_config)
    }

    /// Describe a caller-owned table in the main schema without copying it.
    pub(crate) fn table_columns(&self, table: &str) -> Result<Vec<TableColumn>> {
        let mut statement = self
            .inner
            .prepare(&format!("DESCRIBE main.{}", quote_ident(table)))
            .map_err(error::database)?;
        statement
            .query_map([], |row| {
                Ok(TableColumn {
                    name: row.get(0)?,
                    data_type: row.get(1)?,
                })
            })
            .map_err(error::database)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(error::database)
    }

    /// Read a main-schema table's row count without materializing its rows.
    pub(crate) fn table_row_count(&self, table: &str) -> Result<u64> {
        self.inner
            .query_row(
                &format!("SELECT count(*) FROM main.{}", quote_ident(table)),
                [],
                |row| row.get(0),
            )
            .map_err(error::database)
    }

    /// Store both the database and its spill files on disposable local disk.
    pub(crate) fn temporary() -> Result<Self> {
        let inner = duckdb_session_wrapper::ManagedConnection::open_temporary(&Self::base_options())
            .map_err(error::session)?;
        Ok(Self {
            inner,
            cache_policy: CachePolicy::on_disk(),
        })
    }

    pub(crate) fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            inner: self.inner.try_clone().map_err(error::session)?,
            cache_policy: self.cache_policy.clone(),
        })
    }

    pub(crate) fn close(self) -> Result<()> {
        self.inner.close().map_err(error::session)
    }
}

impl Deref for ManagedConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
