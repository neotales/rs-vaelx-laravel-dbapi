//! Managed named database pools backed by `neotales-dbapi`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use neotales_dbapi::query::Query;
use neotales_dbapi::{
    Capabilities, DbError, DbFuture, Dialect, Pool, PoolDefaults, PoolQueryExt, PoolQueryRunner,
    Session, SqlitePool,
};

use crate::config::{DbapiConfig, DbapiConnectionConfig};

/// Errors produced when configuring or resolving pools from [`DbapiManager`].
#[derive(Debug)]
pub enum DbapiManagerError {
    /// A requested connection name does not exist in [`DbapiConfig`].
    UnknownConnection(String),
    /// A connection definition could not be constructed twice (consumed single-use provider config).
    ConfigAlreadyConsumed(String),
    /// A SQLite directory parent could not be prepared.
    Io(std::io::Error),
    /// Underlying `neotales-dbapi` error.
    Db(DbError),
}

impl fmt::Display for DbapiManagerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownConnection(name) => write!(f, "unknown dbapi connection `{name}`"),
            Self::ConfigAlreadyConsumed(name) => {
                write!(
                    f,
                    "dbapi configuration for connection `{name}` was already consumed"
                )
            }
            Self::Io(err) => write!(f, "dbapi I/O error: {err}"),
            Self::Db(err) => write!(f, "dbapi error: {err}"),
        }
    }
}

impl std::error::Error for DbapiManagerError {}

/// Cloneable, `Sized` wrapper over `Arc<dyn Pool>` that implements [`Pool`] and [`PoolQueryExt`].
#[derive(Clone)]
pub struct ManagedPool(Arc<dyn Pool>);

impl fmt::Debug for ManagedPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedPool")
            .field("dialect", &self.0.dialect())
            .finish_non_exhaustive()
    }
}

impl ManagedPool {
    /// Returns the underlying shared pool handle.
    #[must_use]
    pub fn into_inner(self) -> Arc<dyn Pool> {
        self.0
    }

    /// Borrows the underlying shared pool handle.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn Pool> {
        &self.0
    }
}

impl Pool for ManagedPool {
    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }

    fn dialect(&self) -> Option<Dialect> {
        self.0.dialect()
    }

    fn close(&self) {
        self.0.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        self.0.wait_for_cleanup_async()
    }

    fn defaults(&self) -> PoolDefaults {
        self.0.defaults()
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        self.0.acquire_async()
    }
}

#[derive(Clone)]
struct ConnectionEntry {
    pool: ManagedPool,
    sqlite: Option<Arc<dyn SqlitePool>>,
    #[cfg(feature = "postgres")]
    postgres: Option<neotales_dbapi_postgres::PostgresPool>,
    #[cfg(feature = "mysql")]
    mysql: Option<Arc<neotales_dbapi_mysql::MySqlPoolProvider>>,
    #[cfg(feature = "mariadb")]
    mariadb: Option<Arc<neotales_dbapi_mariadb::MariaDbPoolProvider>>,
    #[cfg(feature = "mssql")]
    mssql: Option<Arc<neotales_dbapi_mssql::MssqlPoolProvider>>,
    #[cfg(feature = "libsql")]
    libsql: Option<Arc<neotales_dbapi_libsql::LibsqlPoolProvider>>,
    dialect: Option<Dialect>,
}

impl ConnectionEntry {
    fn from_pool(
        pool: ManagedPool,
        sqlite: Option<Arc<dyn SqlitePool>>,
        dialect: Option<Dialect>,
    ) -> Self {
        Self {
            pool,
            sqlite,
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "mysql")]
            mysql: None,
            #[cfg(feature = "mariadb")]
            mariadb: None,
            #[cfg(feature = "mssql")]
            mssql: None,
            #[cfg(feature = "libsql")]
            libsql: None,
            dialect,
        }
    }
}

/// Holds initialized, named `neotales-dbapi` pools registered with Laravel's container.
#[derive(Clone)]
pub struct DbapiManager {
    default_connection: String,
    connections: BTreeMap<String, ConnectionEntry>,
}

impl fmt::Debug for DbapiManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.connections.keys().map(String::as_str).collect();
        f.debug_struct("DbapiManager")
            .field("default_connection", &self.default_connection)
            .field("connections", &names)
            .finish()
    }
}

impl DbapiManager {
    /// Connects every database configured in `config`.
    ///
    /// # Errors
    /// Returns [`DbapiManagerError`] if the default connection is missing or a pool fails to initialize.
    pub async fn connect(config: &DbapiConfig) -> Result<Self, DbapiManagerError> {
        let mut connections = BTreeMap::new();
        for (name, conn_cfg) in &config.connections {
            let entry = connect_one(name, conn_cfg).await?;
            connections.insert(name.clone(), entry);
        }

        if !config.default_connection.is_empty()
            && !connections.contains_key(&config.default_connection)
        {
            return Err(DbapiManagerError::UnknownConnection(
                config.default_connection.clone(),
            ));
        }

        Ok(Self {
            default_connection: config.default_connection.clone(),
            connections,
        })
    }

    /// Returns the configured default connection name.
    #[must_use]
    pub fn default_connection_name(&self) -> &str {
        &self.default_connection
    }

    /// Returns a pool handle by connection name, or the default connection when `name` is `None`.
    ///
    /// # Errors
    /// Returns [`DbapiManagerError::UnknownConnection`] if the connection is not configured.
    pub fn pool(&self, name: Option<&str>) -> Result<Arc<dyn Pool>, DbapiManagerError> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .map(|entry| Arc::clone(entry.pool.inner()))
            .ok_or_else(|| DbapiManagerError::UnknownConnection(target.to_owned()))
    }

    /// Returns a [`ManagedPool`] (`Sized`, `Pool + PoolQueryExt`) for `name` or default when `None`.
    ///
    /// # Errors
    /// Returns [`DbapiManagerError::UnknownConnection`] if the connection is not configured.
    pub fn managed_pool(&self, name: Option<&str>) -> Result<ManagedPool, DbapiManagerError> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .map(|entry| entry.pool.clone())
            .ok_or_else(|| DbapiManagerError::UnknownConnection(target.to_owned()))
    }

    /// Returns the default [`Pool`] handle.
    ///
    /// # Errors
    /// Returns [`DbapiManagerError::UnknownConnection`] if the default connection is absent.
    pub fn default_pool(&self) -> Result<Arc<dyn Pool>, DbapiManagerError> {
        self.pool(None)
    }

    /// Returns a typed [`SqlitePool`] when the named connection (or default) is SQLite-backed.
    #[must_use]
    pub fn sqlite_pool(&self, name: Option<&str>) -> Option<Arc<dyn SqlitePool>> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.sqlite.as_ref().map(Arc::clone))
    }

    /// Returns the default [`SqlitePool`] if the default connection is SQLite-backed.
    #[must_use]
    pub fn default_sqlite_pool(&self) -> Option<Arc<dyn SqlitePool>> {
        self.sqlite_pool(None)
    }

    /// Returns a typed [`neotales_dbapi_postgres::PostgresPool`] when the named connection is PostgreSQL-backed.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn postgres_pool(
        &self,
        name: Option<&str>,
    ) -> Option<neotales_dbapi_postgres::PostgresPool> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.postgres.clone())
    }

    /// Returns a typed [`neotales_dbapi_mysql::MySqlPoolProvider`] when the named connection is MySQL-backed.
    #[cfg(feature = "mysql")]
    #[must_use]
    pub fn mysql_pool(
        &self,
        name: Option<&str>,
    ) -> Option<Arc<neotales_dbapi_mysql::MySqlPoolProvider>> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.mysql.as_ref().map(Arc::clone))
    }

    /// Returns a typed [`neotales_dbapi_mariadb::MariaDbPoolProvider`] when the named connection is MariaDB-backed.
    #[cfg(feature = "mariadb")]
    #[must_use]
    pub fn mariadb_pool(
        &self,
        name: Option<&str>,
    ) -> Option<Arc<neotales_dbapi_mariadb::MariaDbPoolProvider>> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.mariadb.as_ref().map(Arc::clone))
    }

    /// Returns a typed [`neotales_dbapi_mssql::MssqlPoolProvider`] when the named connection is MSSQL-backed.
    #[cfg(feature = "mssql")]
    #[must_use]
    pub fn mssql_pool(
        &self,
        name: Option<&str>,
    ) -> Option<Arc<neotales_dbapi_mssql::MssqlPoolProvider>> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.mssql.as_ref().map(Arc::clone))
    }

    /// Returns a typed [`neotales_dbapi_libsql::LibsqlPoolProvider`] when the named connection is
    /// libSQL/Turso-backed.
    #[cfg(feature = "libsql")]
    #[must_use]
    pub fn libsql_pool(
        &self,
        name: Option<&str>,
    ) -> Option<Arc<neotales_dbapi_libsql::LibsqlPoolProvider>> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections
            .get(target)
            .and_then(|entry| entry.libsql.as_ref().map(Arc::clone))
    }

    /// Returns the [`Dialect`] for the named connection (or the default when `None`).
    #[must_use]
    pub fn dialect(&self, name: Option<&str>) -> Option<Dialect> {
        let target = name.unwrap_or(&self.default_connection);
        self.connections.get(target).and_then(|entry| entry.dialect)
    }

    /// Creates a query-builder runner for `query` on the named (or default) connection.
    ///
    /// # Errors
    /// Returns [`DbapiManagerError::UnknownConnection`] if the target connection is not configured.
    pub fn query_runner<'q>(
        &self,
        name: Option<&str>,
        query: &'q dyn Query,
    ) -> Result<PoolQueryRunner<'_, 'q>, DbapiManagerError> {
        let target = name.unwrap_or(&self.default_connection);
        let entry = self
            .connections
            .get(target)
            .ok_or_else(|| DbapiManagerError::UnknownConnection(target.to_owned()))?;
        Ok(entry.pool.query(query))
    }

    /// Closes all managed pools.
    pub fn close(&self) {
        for entry in self.connections.values() {
            entry.pool.close();
        }
    }
}

#[cfg(feature = "sqlite")]
async fn connect_sqlite(
    path: &std::path::Path,
    max_connections: u32,
    busy_timeout: std::time::Duration,
) -> Result<ConnectionEntry, DbapiManagerError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && path.to_str() != Some(":memory:")
    {
        std::fs::create_dir_all(parent).map_err(DbapiManagerError::Io)?;
    }
    let sqlite_cfg = neotales_dbapi_sqlite::SqliteConfig::new(path)
        .max_connections(max_connections)
        .busy_timeout(busy_timeout);
    let provider = neotales_dbapi_sqlite::SqlitePoolProvider::connect(sqlite_cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    Ok(ConnectionEntry::from_pool(
        ManagedPool(shared.clone() as Arc<dyn Pool>),
        Some(shared as Arc<dyn SqlitePool>),
        dialect,
    ))
}

#[cfg(feature = "sqlite")]
async fn connect_sqlite_memory(
    busy_timeout: std::time::Duration,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let sqlite_cfg = neotales_dbapi_sqlite::SqliteConfig::new(":memory:")
        .max_connections(1)
        .busy_timeout(busy_timeout);
    let provider = neotales_dbapi_sqlite::SqlitePoolProvider::connect(sqlite_cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    Ok(ConnectionEntry::from_pool(
        ManagedPool(shared.clone() as Arc<dyn Pool>),
        Some(shared as Arc<dyn SqlitePool>),
        dialect,
    ))
}

#[cfg(feature = "postgres")]
fn connect_postgres_config(
    name: &str,
    config: &std::sync::Mutex<Option<neotales_dbapi_postgres::Config>>,
    tls: &std::sync::Mutex<Option<neotales_dbapi_postgres::VerifiedTls>>,
    options: neotales_dbapi_postgres::PoolOptions,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let pg_cfg = config
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let pg_tls = tls
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let pool = neotales_dbapi_postgres::PostgresPool::new(pg_cfg, pg_tls, options)
        .map_err(DbapiManagerError::Db)?;
    let dialect = pool.dialect();
    let mut entry = ConnectionEntry::from_pool(
        ManagedPool(Arc::new(pool.clone()) as Arc<dyn Pool>),
        None,
        dialect,
    );
    entry.postgres = Some(pool);
    Ok(entry)
}

#[cfg(feature = "mysql")]
async fn connect_mysql(
    name: &str,
    inner: &std::sync::Mutex<Option<neotales_dbapi_mysql::MySqlConfig>>,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let cfg = inner
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let provider = neotales_dbapi_mysql::MySqlPoolProvider::connect(cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    let mut entry =
        ConnectionEntry::from_pool(ManagedPool(shared.clone() as Arc<dyn Pool>), None, dialect);
    entry.mysql = Some(shared);
    Ok(entry)
}

#[cfg(feature = "mariadb")]
async fn connect_mariadb(
    name: &str,
    inner: &std::sync::Mutex<Option<neotales_dbapi_mariadb::MariaDbConfig>>,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let cfg = inner
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let provider = neotales_dbapi_mariadb::MariaDbPoolProvider::connect(cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    let mut entry =
        ConnectionEntry::from_pool(ManagedPool(shared.clone() as Arc<dyn Pool>), None, dialect);
    entry.mariadb = Some(shared);
    Ok(entry)
}

#[cfg(feature = "mssql")]
async fn connect_mssql(
    name: &str,
    inner: &std::sync::Mutex<Option<neotales_dbapi_mssql::MssqlConfig>>,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let cfg = inner
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let provider = neotales_dbapi_mssql::MssqlPoolProvider::connect(cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    let mut entry =
        ConnectionEntry::from_pool(ManagedPool(shared.clone() as Arc<dyn Pool>), None, dialect);
    entry.mssql = Some(shared);
    Ok(entry)
}

#[cfg(feature = "libsql")]
async fn connect_libsql(
    name: &str,
    inner: &std::sync::Mutex<Option<neotales_dbapi_libsql::LibsqlConfig>>,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let cfg = inner
        .lock()
        .map_err(|_| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?
        .take()
        .ok_or_else(|| DbapiManagerError::ConfigAlreadyConsumed(name.to_owned()))?;
    let provider = neotales_dbapi_libsql::LibsqlPoolProvider::connect(cfg)
        .await
        .map_err(DbapiManagerError::Db)?;
    let shared = Arc::new(provider);
    let dialect = shared.dialect();
    let mut entry =
        ConnectionEntry::from_pool(ManagedPool(shared.clone() as Arc<dyn Pool>), None, dialect);
    entry.libsql = Some(shared);
    Ok(entry)
}

#[allow(clippy::unused_async)]
async fn connect_one(
    name: &str,
    config: &DbapiConnectionConfig,
) -> Result<ConnectionEntry, DbapiManagerError> {
    let _ = name;
    match config {
        #[cfg(feature = "sqlite")]
        DbapiConnectionConfig::Sqlite {
            path,
            max_connections,
            busy_timeout,
        } => connect_sqlite(path, *max_connections, *busy_timeout).await,
        #[cfg(feature = "sqlite")]
        DbapiConnectionConfig::SqliteMemory { busy_timeout } => {
            connect_sqlite_memory(*busy_timeout).await
        }
        #[cfg(feature = "postgres")]
        DbapiConnectionConfig::Postgres(pool) => {
            let dialect = pool.dialect();
            let mut entry = ConnectionEntry::from_pool(
                ManagedPool(Arc::new(pool.clone()) as Arc<dyn Pool>),
                None,
                dialect,
            );
            entry.postgres = Some(pool.clone());
            Ok(entry)
        }
        #[cfg(feature = "postgres")]
        DbapiConnectionConfig::PostgresConfig {
            config,
            tls,
            options,
        } => connect_postgres_config(name, config, tls, *options),
        #[cfg(feature = "mysql")]
        DbapiConnectionConfig::Mysql(inner) => connect_mysql(name, inner).await,
        #[cfg(feature = "mariadb")]
        DbapiConnectionConfig::MariaDb(inner) => connect_mariadb(name, inner).await,
        #[cfg(feature = "mssql")]
        DbapiConnectionConfig::Mssql(inner) => connect_mssql(name, inner).await,
        #[cfg(feature = "libsql")]
        DbapiConnectionConfig::Libsql(inner) => connect_libsql(name, inner).await,
        #[cfg(feature = "d1")]
        DbapiConnectionConfig::D1Binding { .. } => Err(DbapiManagerError::Db(
            neotales_dbapi::DbError::new(neotales_dbapi::ErrorKind::Unsupported),
        )),
        DbapiConnectionConfig::Custom(pool) => {
            let dialect = pool.dialect();
            Ok(ConnectionEntry::from_pool(
                ManagedPool(Arc::clone(pool)),
                None,
                dialect,
            ))
        }
        DbapiConnectionConfig::CustomSqlite(pool) => {
            let dialect = pool.dialect();
            let as_pool: Arc<dyn Pool> = Arc::new(SqlitePoolWrapper(Arc::clone(pool)));
            Ok(ConnectionEntry::from_pool(
                ManagedPool(as_pool),
                Some(Arc::clone(pool)),
                dialect,
            ))
        }
    }
}

struct SqlitePoolWrapper(Arc<dyn SqlitePool>);

impl Pool for SqlitePoolWrapper {
    fn dialect(&self) -> Option<Dialect> {
        self.0.dialect()
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        self.0.acquire_async()
    }

    fn close(&self) {
        self.0.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        self.0.wait_for_cleanup_async()
    }
}
