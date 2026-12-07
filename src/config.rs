//! Configuration types for [`crate::DbapiServiceProvider`].

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "mariadb",
    feature = "mssql",
    feature = "libsql"
))]
use std::sync::Mutex;
use std::time::Duration;

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "mssql",
    feature = "libsql",
    feature = "d1"
))]
use neotales_dbapi::{DbError, ErrorKind};
use neotales_dbapi::{Pool, SqlitePool};

use crate::migrations::{
    DEFAULT_MIGRATION_LEDGER, MigrationModule, MigrationRegistry, MigrationRegistryError,
    laravel_cache_module, laravel_queue_module, laravel_sessions_module,
};

#[cfg(feature = "postgres")]
use neotales_dbapi_postgres::{
    Config as PgConfig, PoolOptions as PgPoolOptions, PostgresPool, Profile as PgProfile,
    VerifiedTls,
};

/// Settings for a single named database connection managed by [`crate::DbapiManager`].
#[derive(Clone)]
pub enum DbapiConnectionConfig {
    /// File-backed SQLite database via [`neotales_dbapi_sqlite`].
    #[cfg(feature = "sqlite")]
    Sqlite {
        /// Filesystem path to the SQLite database file.
        path: PathBuf,
        /// Maximum number of concurrent physical connections in the pool.
        max_connections: u32,
        /// Busy-handler lock wait timeout.
        busy_timeout: Duration,
    },
    /// Isolated single-connection in-memory SQLite database.
    #[cfg(feature = "sqlite")]
    SqliteMemory {
        /// Busy-handler lock wait timeout.
        busy_timeout: Duration,
    },
    /// PostgreSQL connection pool via [`neotales_dbapi_postgres`].
    #[cfg(feature = "postgres")]
    Postgres(PostgresPool),
    /// PostgreSQL deferred configuration built with `VerifiedTls` at manager startup.
    #[cfg(feature = "postgres")]
    PostgresConfig {
        /// Underlying connection parameters.
        config: Arc<Mutex<Option<PgConfig>>>,
        /// Explicit verified TLS root configuration.
        tls: Arc<Mutex<Option<VerifiedTls>>>,
        /// Finite pool and timeout policy.
        options: PgPoolOptions,
    },
    /// MySQL connection configuration via [`neotales_dbapi_mysql`].
    #[cfg(feature = "mysql")]
    Mysql(Arc<Mutex<Option<neotales_dbapi_mysql::MySqlConfig>>>),
    /// MariaDB connection configuration via [`neotales_dbapi_mariadb`].
    #[cfg(feature = "mariadb")]
    MariaDb(Arc<Mutex<Option<neotales_dbapi_mariadb::MariaDbConfig>>>),
    /// Microsoft SQL Server connection configuration via [`neotales_dbapi_mssql`].
    #[cfg(feature = "mssql")]
    Mssql(Arc<Mutex<Option<neotales_dbapi_mssql::MssqlConfig>>>),
    /// libSQL / Turso connection configuration via [`neotales_dbapi_libsql`].
    #[cfg(feature = "libsql")]
    Libsql(Arc<Mutex<Option<neotales_dbapi_libsql::LibsqlConfig>>>),
    /// Cloudflare D1 binding identifier (`D1Pool` is a Workers-only `!Send` isolate handle;
    /// use [`crate::d1::D1ModelBridge`] on host builds and `vaelx_laravel_dbapi::d1::D1Pool::from_env`
    /// on `wasm32`).
    #[cfg(feature = "d1")]
    D1Binding {
        /// Cloudflare Worker `Env` D1 binding name (for example `"VAELSPIRE_DB"`).
        binding: String,
    },
    /// Caller-supplied `neotales_dbapi::Pool`.
    Custom(Arc<dyn Pool>),
    /// Caller-supplied typed `neotales_dbapi::SqlitePool`.
    CustomSqlite(Arc<dyn SqlitePool>),
}

impl fmt::Debug for DbapiConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(feature = "sqlite")]
            Self::Sqlite {
                path,
                max_connections,
                busy_timeout,
            } => f
                .debug_struct("Sqlite")
                .field("path", path)
                .field("max_connections", max_connections)
                .field("busy_timeout", busy_timeout)
                .finish(),
            #[cfg(feature = "sqlite")]
            Self::SqliteMemory { busy_timeout } => f
                .debug_struct("SqliteMemory")
                .field("busy_timeout", busy_timeout)
                .finish(),
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => f.debug_tuple("Postgres").finish_non_exhaustive(),
            #[cfg(feature = "postgres")]
            Self::PostgresConfig { options, .. } => f
                .debug_struct("PostgresConfig")
                .field("options", options)
                .finish_non_exhaustive(),
            #[cfg(feature = "mysql")]
            Self::Mysql(_) => f.debug_tuple("Mysql").finish_non_exhaustive(),
            #[cfg(feature = "mariadb")]
            Self::MariaDb(_) => f.debug_tuple("MariaDb").finish_non_exhaustive(),
            #[cfg(feature = "mssql")]
            Self::Mssql(_) => f.debug_tuple("Mssql").finish_non_exhaustive(),
            #[cfg(feature = "libsql")]
            Self::Libsql(_) => f.debug_tuple("Libsql").finish_non_exhaustive(),
            #[cfg(feature = "d1")]
            Self::D1Binding { binding } => f
                .debug_struct("D1Binding")
                .field("binding", binding)
                .finish(),
            Self::Custom(_) => f.debug_tuple("Custom").finish_non_exhaustive(),
            Self::CustomSqlite(_) => f.debug_tuple("CustomSqlite").finish_non_exhaustive(),
        }
    }
}

impl DbapiConnectionConfig {
    /// Creates a file-backed SQLite connection configuration.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub fn sqlite(path: impl Into<PathBuf>) -> Self {
        Self::Sqlite {
            path: path.into(),
            max_connections: 5,
            busy_timeout: Duration::from_secs(5),
        }
    }

    /// Creates an isolated single-connection `:memory:` SQLite connection configuration.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub const fn sqlite_memory() -> Self {
        Self::SqliteMemory {
            busy_timeout: Duration::from_secs(5),
        }
    }

    /// Wraps an already-constructed [`PostgresPool`].
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn postgres_pool(pool: PostgresPool) -> Self {
        Self::Postgres(pool)
    }

    /// Creates a PostgreSQL connection configuration from `Config`, `VerifiedTls`, and `PoolOptions`.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn postgres(config: PgConfig, tls: VerifiedTls, options: PgPoolOptions) -> Self {
        Self::PostgresConfig {
            config: Arc::new(Mutex::new(Some(config))),
            tls: Arc::new(Mutex::new(Some(tls))),
            options,
        }
    }

    /// Parses a `postgres://` or `postgresql://` connection URL into a PostgreSQL configuration.
    ///
    /// Uses built-in `WebPKI` root certificates and default pool sizing (16 connections, 30s
    /// query ceiling, 300s idle TTL).
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if the URL cannot be parsed as a PostgreSQL URL,
    /// contains NUL bytes, or TLS roots fail to initialize.
    #[cfg(feature = "postgres")]
    pub fn postgres_url(url: &str) -> Result<Self, DbError> {
        let trimmed = url.trim();
        if !(trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://")) {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let parsed_url =
            url::Url::parse(trimmed).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        let use_loopback_plaintext = parsed_url.query_pairs().any(|(k, v)| {
            k.eq_ignore_ascii_case("sslmode")
                && (v.eq_ignore_ascii_case("disable")
                    || v.eq_ignore_ascii_case("plaintext_loopback"))
        });
        let config: PgConfig = trimmed
            .parse()
            .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        let profile = PgProfile::normal(Duration::from_secs(30), Duration::from_secs(5))
            .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        let options = PgPoolOptions::new(16, profile, Duration::from_secs(300))?;
        if use_loopback_plaintext {
            let pool = PostgresPool::plaintext_loopback(config, options)?;
            return Ok(Self::postgres_pool(pool));
        }
        let tls = VerifiedTls::webpki().map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        Ok(Self::postgres(config, tls, options))
    }

    /// Wraps a [`neotales_dbapi_mysql::MySqlConfig`].
    #[cfg(feature = "mysql")]
    #[must_use]
    pub fn mysql(config: neotales_dbapi_mysql::MySqlConfig) -> Self {
        Self::Mysql(Arc::new(Mutex::new(Some(config))))
    }

    /// Parses a `mysql://` connection URL into a [`neotales_dbapi_mysql::MySqlConfig`].
    ///
    /// Supported query parameters:
    /// - `ssl-mode` / `sslmode`: `verify_identity` (default), `insecure`, `plaintext_loopback`,
    ///   or `disabled`/`plaintext`
    /// - `ca`: PEM CA bundle path
    /// - `max_connections`: positive pool size (`1..=u32::MAX`)
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if the scheme, host, user, database, or query
    /// parameters are malformed or invalid.
    #[cfg(feature = "mysql")]
    pub fn mysql_url(url: &str) -> Result<Self, DbError> {
        let parsed = parse_sql_url(url, &["mysql"], 3306)?;
        let mut ssl_mode = None::<String>;
        let mut ca_file = None::<PathBuf>;
        let mut max_conns = None::<u32>;
        for (key, value) in &parsed.params {
            match key.as_str() {
                "ssl-mode" | "sslmode" | "tls" => ssl_mode = Some(value.to_ascii_lowercase()),
                "ca" | "sslrootcert" => ca_file = Some(PathBuf::from(value)),
                "max_connections" => {
                    let count: u32 = value
                        .parse()
                        .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                    if count == 0 {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    max_conns = Some(count);
                }
                _ => {}
            }
        }
        let mut cfg = match ssl_mode.as_deref() {
            None | Some("verify_identity" | "verify-identity" | "verify_full" | "required") => {
                neotales_dbapi_mysql::MySqlConfig::new(
                    &parsed.host,
                    parsed.port,
                    &parsed.user,
                    &parsed.database,
                )
                .tls(neotales_dbapi_mysql::MySqlTls::VerifyIdentity)
            }
            Some("insecure") => neotales_dbapi_mysql::MySqlConfig::new(
                &parsed.host,
                parsed.port,
                &parsed.user,
                &parsed.database,
            )
            .tls(neotales_dbapi_mysql::MySqlTls::Insecure),
            Some("plaintext_loopback" | "plaintext-loopback") => {
                neotales_dbapi_mysql::MySqlConfig::plaintext_loopback(
                    &parsed.host,
                    parsed.port,
                    &parsed.user,
                    &parsed.database,
                )?
            }
            Some("disabled" | "disable" | "plaintext") => neotales_dbapi_mysql::MySqlConfig::new(
                &parsed.host,
                parsed.port,
                &parsed.user,
                &parsed.database,
            )
            .plaintext(),
            Some(_) => return Err(DbError::new(ErrorKind::InvalidArgument)),
        };
        if let Some(password) = parsed.password {
            cfg = cfg.password(password);
        }
        if let Some(ca) = ca_file {
            cfg = cfg.ca_file(ca);
        }
        if let Some(count) = max_conns {
            cfg = cfg.max_connections(count);
        }
        Ok(Self::mysql(cfg))
    }

    /// Wraps a [`neotales_dbapi_mariadb::MariaDbConfig`].
    #[cfg(feature = "mariadb")]
    #[must_use]
    pub fn mariadb(config: neotales_dbapi_mariadb::MariaDbConfig) -> Self {
        Self::MariaDb(Arc::new(Mutex::new(Some(config))))
    }

    /// Wraps a [`neotales_dbapi_mssql::MssqlConfig`].
    #[cfg(feature = "mssql")]
    #[must_use]
    pub fn mssql(config: neotales_dbapi_mssql::MssqlConfig) -> Self {
        Self::Mssql(Arc::new(Mutex::new(Some(config))))
    }

    /// Parses an `mssql://` or `sqlserver://` connection URL into a
    /// [`neotales_dbapi_mssql::MssqlConfig`].
    ///
    /// Supported query parameters:
    /// - `tls` / `encrypt`: `verify_identity` (default), `insecure` (or `trust_server_certificate=true`),
    ///   `plaintext_loopback`, or `plaintext`/`false`
    /// - `ca`: DER/PEM CA bundle path (`MssqlTls::PinnedCertificate`)
    /// - `max_connections`: positive pool size (`1..=u32::MAX`)
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if the URL or TLS policy parameters are invalid.
    #[cfg(feature = "mssql")]
    pub fn mssql_url(url: &str) -> Result<Self, DbError> {
        let parsed = parse_sql_url(url, &["mssql", "sqlserver"], 1433)?;
        let mut tls_mode = None::<String>;
        let mut ca_file = None::<PathBuf>;
        let mut trust_cert = false;
        let mut max_conns = None::<u32>;
        for (key, value) in &parsed.params {
            match key.as_str() {
                "tls" | "encrypt" => tls_mode = Some(value.to_ascii_lowercase()),
                "ca" => ca_file = Some(PathBuf::from(value)),
                "trust_server_certificate" | "trustservercertificate" => {
                    trust_cert = value.eq_ignore_ascii_case("true") || value == "1";
                }
                "max_connections" => {
                    let count: u32 = value
                        .parse()
                        .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                    if count == 0 {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    max_conns = Some(count);
                }
                _ => {}
            }
        }
        let tls = if let Some(path) = ca_file {
            neotales_dbapi_mssql::MssqlTls::PinnedCertificate(path)
        } else {
            match tls_mode.as_deref() {
                None | Some("verify_identity" | "verify-identity" | "required" | "true") => {
                    if trust_cert {
                        neotales_dbapi_mssql::MssqlTls::Insecure
                    } else {
                        neotales_dbapi_mssql::MssqlTls::VerifyIdentity
                    }
                }
                Some("insecure") => neotales_dbapi_mssql::MssqlTls::Insecure,
                Some("plaintext_loopback" | "plaintext-loopback") => {
                    neotales_dbapi_mssql::MssqlTls::PlaintextLoopbackOnly
                }
                Some("plaintext" | "false" | "disabled" | "disable") => {
                    neotales_dbapi_mssql::MssqlTls::Plaintext
                }
                Some(_) => return Err(DbError::new(ErrorKind::InvalidArgument)),
            }
        };
        let password = parsed.password.unwrap_or_default();
        let mut cfg = neotales_dbapi_mssql::MssqlConfig::new(
            &parsed.host,
            parsed.port,
            &parsed.user,
            password,
            &parsed.database,
        )
        .tls(tls);
        if let Some(count) = max_conns {
            cfg = cfg.max_connections(count);
        }
        Ok(Self::mssql(cfg))
    }

    /// Wraps a [`neotales_dbapi_libsql::LibsqlConfig`].
    #[cfg(feature = "libsql")]
    #[must_use]
    pub fn libsql(config: neotales_dbapi_libsql::LibsqlConfig) -> Self {
        Self::Libsql(Arc::new(Mutex::new(Some(config))))
    }

    /// Parses a `libsql://`, `https://`, or numeric loopback `http://` Turso/libSQL URL into a
    /// [`neotales_dbapi_libsql::LibsqlConfig`].
    ///
    /// Supported query parameters:
    /// - `auth_token` or `token`: bearer JWT token
    /// - `max_connections`: concurrency semaphore size (`1..=1024`)
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if the scheme, host, path, or parameters are
    /// invalid (including non-loopback `http://` URLs).
    #[cfg(feature = "libsql")]
    pub fn libsql_url(url: &str) -> Result<Self, DbError> {
        let parsed =
            url::Url::parse(url.trim()).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        let is_plaintext_http = parsed.scheme() == "http";
        if !matches!(parsed.scheme(), "libsql" | "https" | "http") {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        if parsed.username() != ""
            || parsed.password().is_some()
            || parsed.fragment().is_some()
            || parsed.port() == Some(0)
            || !matches!(parsed.path(), "" | "/")
            || parsed.host_str().is_none_or(str::is_empty)
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        let mut token = String::new();
        let mut max_conns = None::<u32>;
        for (key, value) in parsed.query_pairs() {
            match key.to_ascii_lowercase().as_str() {
                "auth_token" | "token" => token = value.into_owned(),
                "max_connections" => {
                    let count: u32 = value
                        .parse()
                        .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                    if count == 0 || count > 1024 {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    max_conns = Some(count);
                }
                _ => return Err(DbError::new(ErrorKind::InvalidArgument)),
            }
        }

        let mut endpoint_url = parsed;
        endpoint_url.set_query(None);
        endpoint_url.set_fragment(None);
        let endpoint = endpoint_url.to_string();
        let mut cfg = if is_plaintext_http {
            neotales_dbapi_libsql::LibsqlConfig::plaintext_loopback(endpoint, token)?
        } else {
            neotales_dbapi_libsql::LibsqlConfig::remote(endpoint, token)
        };
        if let Some(count) = max_conns {
            cfg = cfg.max_connections(count);
        }
        Ok(Self::libsql(cfg))
    }

    /// Configures a Cloudflare D1 Workers binding name (`d1://<BINDING>`).
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if `binding` is empty, longer than 128 bytes, or
    /// contains characters outside `[A-Za-z0-9_-]`.
    #[cfg(feature = "d1")]
    pub fn d1_binding(binding: impl Into<String>) -> Result<Self, DbError> {
        let binding = binding.into();
        let valid = !binding.is_empty()
            && binding.len() <= 128
            && binding
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        if !valid {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        Ok(Self::D1Binding { binding })
    }

    /// Parses a `d1://<BINDING>` URL into a Cloudflare D1 binding configuration.
    ///
    /// # Errors
    /// Returns [`DbError`] (`InvalidArgument`) if the scheme is not `d1://` or the binding name is
    /// invalid or has unexpected path/query/credential components.
    #[cfg(feature = "d1")]
    pub fn d1_url(url: &str) -> Result<Self, DbError> {
        let parsed =
            url::Url::parse(url.trim()).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
        if parsed.scheme() != "d1"
            || parsed.username() != ""
            || parsed.password().is_some()
            || parsed.port().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || !matches!(parsed.path(), "" | "/")
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let binding = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
        Self::d1_binding(binding)
    }

    /// Wraps a caller-supplied [`Pool`].
    #[must_use]
    pub fn custom(pool: Arc<dyn Pool>) -> Self {
        Self::Custom(pool)
    }

    /// Wraps a caller-supplied typed [`SqlitePool`].
    #[must_use]
    pub fn custom_sqlite(pool: Arc<dyn SqlitePool>) -> Self {
        Self::CustomSqlite(pool)
    }
}

/// Top-level `neotales-dbapi` configuration stored as a Laravel config section.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct DbapiConfig {
    /// Default connection name resolved when no explicit connection is named.
    pub default_connection: String,
    /// Named connection definitions.
    pub connections: BTreeMap<String, DbapiConnectionConfig>,
    /// When `true` (the default), replaces Laravel's built-in `"database"` session driver.
    pub replace_session_driver: bool,
    /// When `true` (the default), replaces Laravel's built-in `"database"` cache driver.
    pub replace_cache_driver: bool,
    /// When `true` (the default), replaces Laravel's built-in `"database"` queue driver.
    pub replace_queue_driver: bool,
    /// Default table used by [`crate::DbapiSessionStore`] if Laravel's session config is overridden.
    pub session_table: String,
    /// Default table used by [`crate::DbapiCacheStore`] if no table is supplied by the cache config.
    pub cache_table: String,
    /// Default table used by [`crate::DbapiQueueDriver`] if no table is supplied by the queue config.
    pub queue_table: String,
    /// Default table used by [`crate::DbapiFailedJobs`].
    pub failed_jobs_table: String,
    /// Shared `neotales-migration` ledger table name.
    pub migration_ledger: String,
    /// When `true` (the default), runs enabled modules in [`MigrationRegistry`] at startup.
    pub auto_migrate: bool,
    /// Additional application or extension [`MigrationModule`] entries managed alongside Laravel tables.
    pub extra_migration_modules: Vec<MigrationModule>,
}

impl Default for DbapiConfig {
    fn default() -> Self {
        let connections = BTreeMap::new();
        #[cfg(feature = "sqlite")]
        let connections = {
            let mut map = connections;
            map.insert(
                "sqlite".to_owned(),
                DbapiConnectionConfig::sqlite("database/database.sqlite"),
            );
            map
        };

        Self {
            default_connection: "sqlite".to_owned(),
            connections,
            replace_session_driver: true,
            replace_cache_driver: true,
            replace_queue_driver: true,
            session_table: "sessions".to_owned(),
            cache_table: "cache".to_owned(),
            queue_table: "jobs".to_owned(),
            failed_jobs_table: "failed_jobs".to_owned(),
            migration_ledger: DEFAULT_MIGRATION_LEDGER.to_owned(),
            auto_migrate: true,
            extra_migration_modules: Vec::new(),
        }
    }
}

impl DbapiConfig {
    /// Creates a configuration with a single file-backed SQLite connection as the default.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub fn sqlite(path: impl Into<PathBuf>) -> Self {
        Self::with_default("sqlite", DbapiConnectionConfig::sqlite(path))
    }

    /// Creates a configuration with a single `:memory:` SQLite connection as the default.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub fn sqlite_memory() -> Self {
        Self::with_default("sqlite", DbapiConnectionConfig::sqlite_memory())
    }

    /// Creates a configuration with a single PostgreSQL URL connection as the default.
    ///
    /// # Errors
    /// Returns [`DbError`] if `url` is not a valid PostgreSQL connection URL.
    #[cfg(feature = "postgres")]
    pub fn postgres_url(url: &str) -> Result<Self, DbError> {
        Ok(Self::with_default(
            "postgres",
            DbapiConnectionConfig::postgres_url(url)?,
        ))
    }

    /// Creates a configuration with a single `MySQL` URL connection as the default.
    ///
    /// # Errors
    /// Returns [`DbError`] if `url` is not a valid `MySQL` connection URL.
    #[cfg(feature = "mysql")]
    pub fn mysql_url(url: &str) -> Result<Self, DbError> {
        Ok(Self::with_default(
            "mysql",
            DbapiConnectionConfig::mysql_url(url)?,
        ))
    }

    /// Creates a configuration with a single `MSSQL` URL connection as the default.
    ///
    /// # Errors
    /// Returns [`DbError`] if `url` is not a valid `MSSQL` connection URL.
    #[cfg(feature = "mssql")]
    pub fn mssql_url(url: &str) -> Result<Self, DbError> {
        Ok(Self::with_default(
            "mssql",
            DbapiConnectionConfig::mssql_url(url)?,
        ))
    }

    /// Creates a configuration with a single libSQL / Turso URL connection as the default.
    ///
    /// # Errors
    /// Returns [`DbError`] if `url` is not a valid `libsql://`, `https://`, or loopback `http://` URL.
    #[cfg(feature = "libsql")]
    pub fn libsql_url(url: &str) -> Result<Self, DbError> {
        Ok(Self::with_default(
            "libsql",
            DbapiConnectionConfig::libsql_url(url)?,
        ))
    }

    /// Creates a configuration with a single Cloudflare D1 binding (`d1://<BINDING>`) as default.
    ///
    /// # Errors
    /// Returns [`DbError`] if `url` is not a valid `d1://` binding URL.
    #[cfg(feature = "d1")]
    pub fn d1_url(url: &str) -> Result<Self, DbError> {
        Ok(Self::with_default(
            "d1",
            DbapiConnectionConfig::d1_url(url)?,
        ))
    }

    /// Creates a configuration with `name` registered and selected as the default connection.
    #[must_use]
    pub fn with_default(name: impl Into<String>, config: DbapiConnectionConfig) -> Self {
        let name = name.into();
        let mut connections = BTreeMap::new();
        connections.insert(name.clone(), config);
        Self {
            default_connection: name,
            connections,
            replace_session_driver: true,
            replace_cache_driver: true,
            replace_queue_driver: true,
            session_table: "sessions".to_owned(),
            cache_table: "cache".to_owned(),
            queue_table: "jobs".to_owned(),
            failed_jobs_table: "failed_jobs".to_owned(),
            migration_ledger: DEFAULT_MIGRATION_LEDGER.to_owned(),
            auto_migrate: true,
            extra_migration_modules: Vec::new(),
        }
    }

    /// Builds a configuration from Laravel's environment (`DB_CONNECTION`, `DB_DATABASE`,
    /// `DB_MAX_CONNECTIONS`, `DB_BUSY_TIMEOUT_MS`, `SESSION_TABLE`, `DB_CACHE_TABLE`,
    /// `DB_QUEUE_TABLE`, `DB_QUEUE_FAILED_TABLE`).
    ///
    /// Defaults to a `sqlite` connection pointing at `database/database.sqlite`, or `:memory:`
    /// when `DB_DATABASE=:memory:`.
    #[must_use]
    pub fn from_env(env: &laravel::config::Env) -> Self {
        let mut cfg = Self::default();
        if let Some(table) = env.get::<String>("SESSION_TABLE") {
            cfg.session_table = table;
        }
        if let Some(table) = env.get::<String>("DB_CACHE_TABLE") {
            cfg.cache_table = table;
        }
        if let Some(table) = env.get::<String>("DB_QUEUE_TABLE") {
            cfg.queue_table = table;
        }
        if let Some(table) = env.get::<String>("DB_QUEUE_FAILED_TABLE") {
            cfg.failed_jobs_table = table;
        }

        let conn_name = env
            .get::<String>("DB_CONNECTION")
            .unwrap_or_else(|| "sqlite".to_owned());
        cfg.default_connection.clone_from(&conn_name);

        if let Some(conn) = connection_from_env(&conn_name, env) {
            cfg.connections.insert(conn_name, conn);
        }

        cfg
    }

    /// Adds or replaces a named connection.
    #[must_use]
    pub fn connection(mut self, name: impl Into<String>, config: DbapiConnectionConfig) -> Self {
        self.connections.insert(name.into(), config);
        self
    }

    /// Sets the default connection name.
    #[must_use]
    pub fn default_connection(mut self, name: impl Into<String>) -> Self {
        self.default_connection = name.into();
        self
    }

    /// Controls whether the provider replaces Laravel's built-in `"database"` session driver.
    #[must_use]
    pub const fn replace_session_driver(mut self, replace: bool) -> Self {
        self.replace_session_driver = replace;
        self
    }

    /// Controls whether the provider replaces Laravel's built-in `"database"` cache driver.
    #[must_use]
    pub const fn replace_cache_driver(mut self, replace: bool) -> Self {
        self.replace_cache_driver = replace;
        self
    }

    /// Sets the fallback session table name.
    #[must_use]
    pub fn session_table(mut self, table: impl Into<String>) -> Self {
        self.session_table = table.into();
        self
    }

    /// Sets the fallback cache table name.
    #[must_use]
    pub fn cache_table(mut self, table: impl Into<String>) -> Self {
        self.cache_table = table.into();
        self
    }

    /// Controls whether the provider replaces Laravel's built-in `"database"` queue driver.
    #[must_use]
    pub const fn replace_queue_driver(mut self, replace: bool) -> Self {
        self.replace_queue_driver = replace;
        self
    }

    /// Sets the fallback queue jobs table name.
    #[must_use]
    pub fn queue_table(mut self, table: impl Into<String>) -> Self {
        self.queue_table = table.into();
        self
    }

    /// Sets the fallback failed jobs table name.
    #[must_use]
    pub fn failed_jobs_table(mut self, table: impl Into<String>) -> Self {
        self.failed_jobs_table = table.into();
        self
    }

    /// Sets the shared `neotales-migration` ledger table name.
    #[must_use]
    pub fn migration_ledger(mut self, ledger: impl Into<String>) -> Self {
        self.migration_ledger = ledger.into();
        self
    }

    /// Controls whether [`crate::DbapiServiceProvider`] runs [`MigrationRegistry::migrate_up`] on boot.
    #[must_use]
    pub const fn auto_migrate(mut self, enabled: bool) -> Self {
        self.auto_migrate = enabled;
        self
    }

    /// Registers an additional modular migration alongside Laravel's conditional modules.
    #[must_use]
    pub fn with_migration_module(mut self, module: MigrationModule) -> Self {
        self.extra_migration_modules.push(module);
        self
    }

    /// Registers additional modular migrations alongside Laravel's conditional modules.
    #[must_use]
    pub fn with_migration_modules(
        mut self,
        modules: impl IntoIterator<Item = MigrationModule>,
    ) -> Self {
        self.extra_migration_modules.extend(modules);
        self
    }

    /// Builds the combined conditional [`MigrationRegistry`] for this configuration.
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError`] if module names, ledger names, or table paths are
    /// invalid, or if any modules claim overlapping database objects.
    pub fn build_migration_registry(&self) -> Result<MigrationRegistry, MigrationRegistryError> {
        let mut registry = MigrationRegistry::new(&self.migration_ledger)?;
        registry.register_mut(laravel_sessions_module(
            &self.session_table,
            self.replace_session_driver,
        )?)?;
        registry.register_mut(laravel_cache_module(
            &self.cache_table,
            self.replace_cache_driver,
        )?)?;
        registry.register_mut(laravel_queue_module(
            &self.queue_table,
            &self.failed_jobs_table,
            self.replace_queue_driver,
        )?)?;
        for module in &self.extra_migration_modules {
            registry.register_mut(module.clone())?;
        }
        Ok(registry)
    }
}

fn connection_from_env(
    conn_name: &str,
    env: &laravel::config::Env,
) -> Option<DbapiConnectionConfig> {
    let _ = env;
    match conn_name {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            let db = env
                .get::<String>("DB_DATABASE")
                .unwrap_or_else(|| "database/database.sqlite".to_owned());
            let busy_ms = env.get::<u64>("DB_BUSY_TIMEOUT_MS").unwrap_or(5_000);
            if db == ":memory:" {
                Some(DbapiConnectionConfig::SqliteMemory {
                    busy_timeout: Duration::from_millis(busy_ms),
                })
            } else {
                let max_connections = env.get::<u32>("DB_MAX_CONNECTIONS").unwrap_or(5);
                Some(DbapiConnectionConfig::Sqlite {
                    path: PathBuf::from(db),
                    max_connections,
                    busy_timeout: Duration::from_millis(busy_ms),
                })
            }
        }
        #[cfg(feature = "postgres")]
        "postgres" | "postgresql" | "pgsql" => {
            let url = env
                .get::<String>("DB_URL")
                .or_else(|| env.get::<String>("DATABASE_URL"))
                .unwrap_or_else(|| env_connection_url("postgres", 5432, env));
            DbapiConnectionConfig::postgres_url(&url).ok()
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            let url = env
                .get::<String>("DB_URL")
                .or_else(|| env.get::<String>("DATABASE_URL"))
                .unwrap_or_else(|| env_connection_url("mysql", 3306, env));
            DbapiConnectionConfig::mysql_url(&url).ok()
        }
        #[cfg(feature = "mssql")]
        "mssql" | "sqlserver" => {
            let url = env
                .get::<String>("DB_URL")
                .or_else(|| env.get::<String>("DATABASE_URL"))
                .unwrap_or_else(|| env_connection_url("mssql", 1433, env));
            DbapiConnectionConfig::mssql_url(&url).ok()
        }
        #[cfg(feature = "libsql")]
        "libsql" | "turso" => {
            let url = env
                .get::<String>("DB_URL")
                .or_else(|| env.get::<String>("DATABASE_URL"))?;
            let mut parsed = url::Url::parse(url.trim()).ok()?;
            if !parsed.query_pairs().any(|(k, _)| {
                k.eq_ignore_ascii_case("auth_token") || k.eq_ignore_ascii_case("token")
            }) && let Some(token) = env.get::<String>("DB_AUTH_TOKEN")
                && !token.is_empty()
            {
                parsed.query_pairs_mut().append_pair("auth_token", &token);
            }
            DbapiConnectionConfig::libsql_url(parsed.as_str()).ok()
        }
        #[cfg(feature = "d1")]
        "d1" => {
            let raw = env
                .get::<String>("DB_D1_BINDING")
                .or_else(|| env.get::<String>("DB_DATABASE"))
                .or_else(|| env.get::<String>("DB_URL"))
                .or_else(|| env.get::<String>("DATABASE_URL"))?;
            if raw.trim_start().starts_with("d1://") {
                DbapiConnectionConfig::d1_url(&raw).ok()
            } else {
                DbapiConnectionConfig::d1_binding(raw.trim()).ok()
            }
        }
        _ => None,
    }
}

#[cfg(any(feature = "postgres", feature = "mysql", feature = "mssql"))]
fn env_connection_url(scheme: &str, default_port: u16, env: &laravel::config::Env) -> String {
    let host = env
        .get::<String>("DB_HOST")
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let port = env.get::<u16>("DB_PORT").unwrap_or(default_port);
    let database = env
        .get::<String>("DB_DATABASE")
        .unwrap_or_else(|| "vaelspire".to_owned());
    let user = env
        .get::<String>("DB_USERNAME")
        .unwrap_or_else(|| "vaelspire".to_owned());
    let pass = env.get::<String>("DB_PASSWORD").unwrap_or_default();
    if pass.is_empty() {
        format!("{scheme}://{user}@{host}:{port}/{database}")
    } else {
        format!("{scheme}://{user}:{pass}@{host}:{port}/{database}")
    }
}

#[cfg(any(feature = "mysql", feature = "mssql"))]
struct ParsedSqlUrl {
    host: String,
    port: u16,
    user: String,
    password: Option<String>,
    database: String,
    params: Vec<(String, String)>,
}

#[cfg(any(feature = "mysql", feature = "mssql"))]
fn parse_sql_url(
    raw: &str,
    expected_schemes: &[&str],
    default_port: u16,
) -> Result<ParsedSqlUrl, DbError> {
    let url = url::Url::parse(raw.trim()).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    if !expected_schemes.contains(&url.scheme()) {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?
        .to_owned();
    let port = url.port().unwrap_or(default_port);
    let user = percent_decode(url.username())?;
    if user.is_empty() {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let password = match url.password() {
        Some(raw_pass) => Some(percent_decode(raw_pass)?),
        None => None,
    };
    let database = percent_decode(url.path().trim_start_matches('/'))?;
    if database.is_empty() || database.contains('/') {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let params = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned().to_ascii_lowercase(), v.into_owned()))
        .collect();
    Ok(ParsedSqlUrl {
        host,
        port,
        user,
        password,
        database,
        params,
    })
}

#[cfg(any(feature = "mysql", feature = "mssql"))]
fn percent_decode(input: &str) -> Result<String, DbError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = *bytes
                .get(i + 1)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            let lo = *bytes
                .get(i + 2)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            let hex = |b: u8| -> Result<u8, DbError> {
                match b {
                    b'0'..=b'9' => Ok(b - b'0'),
                    b'a'..=b'f' => Ok(b - b'a' + 10),
                    b'A'..=b'F' => Ok(b - b'A' + 10),
                    _ => Err(DbError::new(ErrorKind::InvalidArgument)),
                }
            };
            out.push((hex(hi)? << 4) | hex(lo)?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| DbError::new(ErrorKind::InvalidArgument))
}

#[cfg(test)]
mod url_tests {
    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_url_parses_valid_and_rejects_invalid() {
        use super::DbapiConfig;
        assert!(
            DbapiConfig::postgres_url("postgres://app:secret@db.internal:5432/vaelspire").is_ok()
        );
        assert!(DbapiConfig::postgres_url("postgresql://app@localhost/vaelspire").is_ok());
        assert!(DbapiConfig::postgres_url("mysql://app@localhost/vaelspire").is_err());
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_url_parses_ports_tls_and_percent_encoding() {
        use super::DbapiConfig;
        assert!(DbapiConfig::mysql_url("mysql://app:p%40ss@db.internal/vaelspire").is_ok());
        assert!(
            DbapiConfig::mysql_url(
                "mysql://root:pw@127.0.0.1:3307/auth?ssl-mode=plaintext_loopback&max_connections=8"
            )
            .is_ok()
        );
        assert!(
            DbapiConfig::mysql_url("mysql://root:pw@db.internal/auth?ssl-mode=disabled").is_ok()
        );
        assert!(DbapiConfig::mysql_url("mysql://root@db.internal/").is_err());
        assert!(DbapiConfig::mysql_url("mysql://@db.internal/auth").is_err());
        assert!(DbapiConfig::mysql_url("mysql://root@db.internal/auth?max_connections=0").is_err());
        assert!(DbapiConfig::mysql_url("mysql://root@db.internal/auth?ssl-mode=bogus").is_err());
    }

    #[cfg(feature = "mssql")]
    #[test]
    fn mssql_url_parses_schemes_and_tls_modes() {
        use super::DbapiConfig;
        assert!(DbapiConfig::mssql_url("mssql://sa:Strong!Pass@sql.internal/vaelspire").is_ok());
        assert!(
            DbapiConfig::mssql_url(
                "sqlserver://sa:Strong%21Pass@127.0.0.1:14330/vaelspire?tls=plaintext_loopback&max_connections=10"
            )
            .is_ok()
        );
        assert!(
            DbapiConfig::mssql_url(
                "mssql://sa:pw@sql.internal/vaelspire?trustServerCertificate=true"
            )
            .is_ok()
        );
        assert!(DbapiConfig::mssql_url("mssql://sa:pw@sql.internal/").is_err());
        assert!(DbapiConfig::mssql_url("mssql://sa:pw@sql.internal/db?tls=unknown").is_err());
    }

    #[cfg(feature = "libsql")]
    #[test]
    fn libsql_url_parses_remote_loopback_and_rejects_invalid() {
        use super::DbapiConfig;
        assert!(
            DbapiConfig::libsql_url(
                "libsql://vaelspire-org.turso.io?auth_token=tok123&max_connections=8"
            )
            .is_ok()
        );
        assert!(DbapiConfig::libsql_url("https://vaelspire-org.turso.io?token=tok123").is_ok());
        assert!(DbapiConfig::libsql_url("http://127.0.0.1:8080").is_ok());
        assert!(DbapiConfig::libsql_url("http://remote.turso.io").is_err());
        assert!(DbapiConfig::libsql_url("libsql://db.turso.io/extra").is_err());
        assert!(DbapiConfig::libsql_url("libsql://db.turso.io?max_connections=0").is_err());
        assert!(DbapiConfig::libsql_url("libsql://db.turso.io?unknown=1").is_err());
    }

    #[cfg(feature = "d1")]
    #[test]
    fn d1_url_parses_binding_and_rejects_invalid() {
        use super::DbapiConfig;
        assert!(DbapiConfig::d1_url("d1://VAELSPIRE_DB").is_ok());
        assert!(DbapiConfig::d1_url("d1://auth-db").is_ok());
        assert!(DbapiConfig::d1_url("d1://").is_err());
        assert!(DbapiConfig::d1_url("d1://VAELSPIRE_DB/path").is_err());
        assert!(DbapiConfig::d1_url("sqlite://VAELSPIRE_DB").is_err());
    }
}
