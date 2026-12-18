//! Laravel service provider and `ApplicationBuilder` extension for `neotales-dbapi`.

use std::collections::BTreeSet;
use std::sync::Arc;

use laravel::config::cache::StoreConfig;
use laravel::config::queue::{ConnectionConfig, FailedJobs};
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::{ApplicationBuilder, ServiceProvider};

use crate::cache::DbapiCacheStore;
use crate::config::DbapiConfig;
use crate::manager::{DbapiManager, DbapiManagerError};
use crate::migrations::MigrationRegistry;
use crate::queue::{DbapiFailedJobs, DbapiQueueDriver};
use crate::session::DbapiSessionStore;

#[derive(Clone)]
struct OriginalFailedJobs(FailedJobs);

#[derive(Clone)]
struct EnvConfigFailure(neotales_dbapi::DbError);

#[derive(Clone)]
struct EffectiveWiring {
    dbapi: DbapiConfig,
    session_connection: Option<String>,
    session_table: String,
    cache_connection: Option<String>,
    cache_table: String,
    cache_lock_connection: Option<String>,
    cache_lock_table: Option<String>,
    queue_connection: Option<String>,
    queue_table: String,
    failed_policy: FailedJobs,
    failed_jobs_table: String,
}

fn pick_name(laravel_val: &str, dbapi_val: &str, default_val: &str) -> String {
    if !laravel_val.is_empty() && laravel_val != default_val {
        laravel_val.to_owned()
    } else if !dbapi_val.is_empty() {
        dbapi_val.to_owned()
    } else {
        default_val.to_owned()
    }
}

fn norm_conn<'a>(conn: Option<&'a str>, default_conn: &'a str) -> &'a str {
    conn.filter(|s| !s.is_empty()).unwrap_or(default_conn)
}

fn active_cache_database(config: &Config) -> Option<&laravel::config::cache::DatabaseStore> {
    if let Some(StoreConfig::Database(db)) = config.cache.stores.get(&config.cache.default) {
        return Some(db);
    }
    if let Some(StoreConfig::Database(db)) = config.cache.stores.get("database") {
        return Some(db);
    }
    None
}

fn active_queue_database(config: &Config) -> Option<&laravel::config::queue::DatabaseQueue> {
    if let Some(ConnectionConfig::Database(db)) =
        config.queue.connections.get(&config.queue.default)
    {
        return Some(db);
    }
    if let Some(ConnectionConfig::Database(db)) = config.queue.connections.get("database") {
        return Some(db);
    }
    None
}

fn resolve_effective_wiring(config: &Config) -> EffectiveWiring {
    let dbapi = config.section::<DbapiConfig>().clone();
    let session_connection = config.session.connection.clone();
    let session_table = pick_name(&config.session.table, &dbapi.session_table, "sessions");

    let (cache_connection, cache_table, cache_lock_connection, cache_lock_table) =
        match active_cache_database(config) {
            Some(db) => (
                db.connection.clone(),
                pick_name(&db.table, &dbapi.cache_table, "cache"),
                db.lock_connection.clone(),
                Some(db.lock_table.clone()),
            ),
            None => (None, pick_name("", &dbapi.cache_table, "cache"), None, None),
        };

    let (queue_connection, queue_table) = match active_queue_database(config) {
        Some(db) => (
            db.connection.clone(),
            pick_name(&db.table, &dbapi.queue_table, "jobs"),
        ),
        None => (None, pick_name("", &dbapi.queue_table, "jobs")),
    };

    let failed_policy = if dbapi.replace_queue_driver {
        match &config.queue.failed {
            FailedJobs::Database(_) => config.queue.failed.clone(),
            FailedJobs::Discard => config
                .get::<OriginalFailedJobs>()
                .map_or(FailedJobs::Discard, |orig| orig.0.clone()),
            _ => FailedJobs::Discard,
        }
    } else {
        config.queue.failed.clone()
    };
    let failed_jobs_table = match &failed_policy {
        FailedJobs::Database(db) => pick_name(&db.table, &dbapi.failed_jobs_table, "failed_jobs"),
        _ => pick_name("", &dbapi.failed_jobs_table, "failed_jobs"),
    };

    EffectiveWiring {
        dbapi,
        session_connection,
        session_table,
        cache_connection,
        cache_table,
        cache_lock_connection,
        cache_lock_table,
        queue_connection,
        queue_table,
        failed_policy,
        failed_jobs_table,
    }
}

fn effective_migration_config(wiring: &EffectiveWiring) -> DbapiConfig {
    let mut cfg = wiring.dbapi.clone();
    cfg.session_table.clone_from(&wiring.session_table);
    cfg.cache_table.clone_from(&wiring.cache_table);
    cfg.queue_table.clone_from(&wiring.queue_table);
    cfg.failed_jobs_table.clone_from(&wiring.failed_jobs_table);
    cfg
}

fn validate_cache_split(
    default_conn: &str,
    entries_conn: Option<&str>,
    entries_table: &str,
    lock_conn: Option<&str>,
    lock_table: Option<&str>,
) -> laravel::Result<()> {
    if let Some(lc) = lock_conn
        && norm_conn(Some(lc), default_conn) != norm_conn(entries_conn, default_conn)
    {
        return Err(laravel::Error::msg(format!(
            "DbapiCacheStore does not support splitting cache connection (`{}`) and lock_connection (`{lc}`)",
            norm_conn(entries_conn, default_conn)
        )));
    }
    if let Some(lt) = lock_table
        && !lt.is_empty()
        && lt != "cache_locks"
        && lt != format!("{entries_table}_locks")
    {
        return Err(laravel::Error::msg(format!(
            "DbapiCacheStore stores locks in `{entries_table}_locks` and does not support independent lock_table `{lt}`"
        )));
    }
    Ok(())
}

fn validate_queue_failed_split(
    default_conn: &str,
    queue_conn: Option<&str>,
    failed_policy: &FailedJobs,
) -> laravel::Result<()> {
    if let FailedJobs::Database(db) = failed_policy {
        let q_name = norm_conn(queue_conn, default_conn);
        let f_name = norm_conn(db.connection.as_deref(), default_conn);
        if q_name != f_name {
            return Err(laravel::Error::msg(format!(
                "DbapiQueueDriver requires failed_jobs (`{f_name}`) to share the same connection as jobs (`{q_name}`) for atomic settlement; align connections or use FailedJobs::Discard"
            )));
        }
    }
    Ok(())
}

fn resolve_auto_migrate_connection(wiring: &EffectiveWiring) -> laravel::Result<Option<String>> {
    let default_conn = wiring.dbapi.default_connection.as_str();
    let mut targets = BTreeSet::new();
    if wiring.dbapi.replace_session_driver {
        targets.insert(norm_conn(wiring.session_connection.as_deref(), default_conn).to_owned());
    }
    if wiring.dbapi.replace_cache_driver {
        targets.insert(norm_conn(wiring.cache_connection.as_deref(), default_conn).to_owned());
    }
    if wiring.dbapi.replace_queue_driver {
        targets.insert(norm_conn(wiring.queue_connection.as_deref(), default_conn).to_owned());
    }
    if wiring
        .dbapi
        .extra_migration_modules
        .iter()
        .any(crate::migrations::MigrationModule::is_enabled)
    {
        targets.insert(default_conn.to_owned());
    }
    if targets.len() > 1 {
        let list: Vec<String> = targets.into_iter().collect();
        return Err(laravel::Error::msg(format!(
            "auto_migrate cannot span multiple database connections ({}); set auto_migrate(false) and run MigrationRegistry::migrate_up per connection",
            list.join(", ")
        )));
    }
    Ok(targets.into_iter().next())
}

/// Registers [`DbapiManager`] and replaces Laravel's `database` session, cache, and queue drivers
/// with [`neotales_dbapi`]-backed stores.
#[derive(Debug, Clone)]
pub struct DbapiServiceProvider {
    config: Option<DbapiConfig>,
}

impl DbapiServiceProvider {
    /// Creates a provider configured with an explicit [`DbapiConfig`].
    #[must_use]
    pub const fn new(config: DbapiConfig) -> Self {
        Self {
            config: Some(config),
        }
    }

    /// Creates a provider that builds [`DbapiConfig::from_env`] from Laravel's [`Env`].
    #[must_use]
    pub const fn from_env() -> Self {
        Self { config: None }
    }
}

impl Default for DbapiServiceProvider {
    fn default() -> Self {
        Self::from_env()
    }
}

impl ServiceProvider for DbapiServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let section = match &self.config {
            Some(explicit) => explicit.clone(),
            None => match DbapiConfig::try_from_env(env) {
                Ok(parsed) => parsed,
                Err(err) => {
                    config.set(EnvConfigFailure(err));
                    DbapiConfig::from_env(env)
                }
            },
        };
        if section.replace_queue_driver {
            config.set(OriginalFailedJobs(config.queue.failed.clone()));
            // Without a Laravel `database` driver feature, Laravel's built-in
            // `FailedJobs::Database` handling fails at worker startup. Setting `Discard`
            // avoids that failure while `DbapiQueueDriver` persists failures directly via
            // `DbapiFailedJobs` (`Failed::Kept`) when the original policy is `Database`.
            config.queue.failed = FailedJobs::Discard;
        }
        config.set(section);
    }

    fn register(&self, app: &mut Registrar) {
        let wiring = resolve_effective_wiring(app.config());

        app.singleton(move |container| {
            let effective = resolve_effective_wiring(container.config());
            async move {
                effective_migration_config(&effective)
                    .build_migration_registry()
                    .map_err(laravel::Error::from)
            }
        });

        app.singleton(move |container| {
            let effective = resolve_effective_wiring(container.config());
            let env_err = container
                .config()
                .get::<EnvConfigFailure>()
                .map(|failure| failure.0);
            async move {
                let cfg = &effective.dbapi;
                if let Some(err) = env_err
                    && !cfg.connections.contains_key(&cfg.default_connection)
                {
                    return Err(laravel::Error::from(DbapiManagerError::Db(err)));
                }
                if !cfg.connections.is_empty() {
                    if cfg.replace_cache_driver {
                        validate_cache_split(
                            &cfg.default_connection,
                            effective.cache_connection.as_deref(),
                            &effective.cache_table,
                            effective.cache_lock_connection.as_deref(),
                            effective.cache_lock_table.as_deref(),
                        )?;
                    }
                    if cfg.replace_queue_driver {
                        validate_queue_failed_split(
                            &cfg.default_connection,
                            effective.queue_connection.as_deref(),
                            &effective.failed_policy,
                        )?;
                    }
                }
                let manager = DbapiManager::connect(cfg)
                    .await
                    .map_err(laravel::Error::from)?;
                if cfg.auto_migrate
                    && !cfg.connections.is_empty()
                    && let Some(target_conn) = resolve_auto_migrate_connection(&effective)?
                {
                    let registry = container.resolve::<MigrationRegistry>().await?;
                    registry
                        .migrate_up(&manager, Some(&target_conn))
                        .await
                        .map_err(laravel::Error::from)?;
                }
                Ok(manager)
            }
        });

        register_session_driver(app, "dbapi", &wiring.session_table);
        if wiring.dbapi.replace_session_driver {
            register_session_driver(app, "database", &wiring.session_table);
        }

        register_cache_driver(
            app,
            "dbapi",
            wiring.cache_connection.clone(),
            &wiring.cache_table,
        );
        if wiring.dbapi.replace_cache_driver {
            register_cache_driver(
                app,
                "database",
                wiring.cache_connection.clone(),
                &wiring.cache_table,
            );
        }

        register_queue_driver(
            app,
            "dbapi",
            wiring.queue_connection.clone(),
            &wiring.queue_table,
            &wiring.failed_jobs_table,
            wiring.failed_policy.clone(),
        );
        if wiring.dbapi.replace_queue_driver {
            register_queue_driver(
                app,
                "database",
                wiring.queue_connection,
                &wiring.queue_table,
                &wiring.failed_jobs_table,
                wiring.failed_policy,
            );
        }
    }
}

fn register_session_driver(app: &mut Registrar, driver_name: &str, fallback_table: &str) {
    let fallback_table = fallback_table.to_owned();
    app.sessions().extend(driver_name, move |container| {
        let fallback = fallback_table.clone();
        async move {
            let manager = container.resolve::<DbapiManager>().await?;
            let session_cfg = &container.config().session;
            let table = pick_name(&session_cfg.table, &fallback, "sessions");
            let pool = manager
                .pool(session_cfg.connection.as_deref())
                .map_err(laravel::Error::from)?;
            DbapiSessionStore::new(pool, table)
        }
    });
}

fn register_cache_driver(
    app: &mut Registrar,
    driver_name: &str,
    fallback_connection: Option<String>,
    fallback_table: &str,
) {
    let fallback_table = fallback_table.to_owned();
    app.cache()
        .extend(driver_name, move |container, definition| {
            let fallback_conn = fallback_connection.clone();
            let fallback = fallback_table.clone();
            async move {
                let manager = container.resolve::<DbapiManager>().await?;
                let (conn, table, lock_conn, lock_table) = match definition.config() {
                    StoreConfig::Database(db) => (
                        db.connection.clone(),
                        pick_name(&db.table, &fallback, "cache"),
                        db.lock_connection.clone(),
                        Some(db.lock_table.clone()),
                    ),
                    _ => (fallback_conn, fallback, None, None),
                };
                validate_cache_split(
                    manager.default_connection_name(),
                    conn.as_deref(),
                    &table,
                    lock_conn.as_deref(),
                    lock_table.as_deref(),
                )?;
                let pool = manager
                    .pool(conn.as_deref())
                    .map_err(laravel::Error::from)?;
                DbapiCacheStore::new(pool, table)
            }
        });
}

fn register_queue_driver(
    app: &mut Registrar,
    driver_name: &str,
    fallback_connection: Option<String>,
    fallback_queue_table: &str,
    fallback_failed_table: &str,
    failed_policy: FailedJobs,
) {
    let fallback_queue = fallback_queue_table.to_owned();
    let fallback_failed = fallback_failed_table.to_owned();
    app.queue()
        .extend(driver_name, move |container, definition| {
            let fallback_conn = fallback_connection.clone();
            let fallback = fallback_queue.clone();
            let failed_fallback = fallback_failed.clone();
            let policy = failed_policy.clone();
            async move {
                let manager = container.resolve::<DbapiManager>().await?;
                let (conn, table) = match definition.config() {
                    ConnectionConfig::Database(db) => (
                        db.connection.clone(),
                        pick_name(&db.table, &fallback, "jobs"),
                    ),
                    _ => (fallback_conn, fallback),
                };
                let pool = manager
                    .pool(conn.as_deref())
                    .map_err(laravel::Error::from)?;
                let mut driver = DbapiQueueDriver::new(pool.clone(), definition.name(), table)?;
                let effective_policy = match &container.config().queue.failed {
                    FailedJobs::Database(_) => container.config().queue.failed.clone(),
                    FailedJobs::Discard => policy,
                    _ => FailedJobs::Discard,
                };
                if let FailedJobs::Database(db) = effective_policy {
                    validate_queue_failed_split(
                        manager.default_connection_name(),
                        conn.as_deref(),
                        &FailedJobs::Database(db.clone()),
                    )?;
                    let failed_pool = manager
                        .pool(db.connection.as_deref())
                        .map_err(laravel::Error::from)?;
                    if !Arc::ptr_eq(&pool, &failed_pool) {
                        return Err(laravel::Error::msg(
                            "DbapiQueueDriver requires failed_jobs to share the same pool as jobs",
                        ));
                    }
                    let failed_table = pick_name(&db.table, &failed_fallback, "failed_jobs");
                    let failed = DbapiFailedJobs::new(failed_pool, failed_table)?;
                    driver = driver.with_failed_jobs(failed);
                }
                Ok(driver)
            }
        });
}

/// Extension trait adding ergonomic `.with_dbapi(...)` configuration to [`ApplicationBuilder`].
pub trait DbapiExt {
    /// Registers [`DbapiServiceProvider`] with an explicit [`DbapiConfig`].
    #[must_use]
    fn with_dbapi(self, config: DbapiConfig) -> Self;

    /// Registers [`DbapiServiceProvider`] configured from environment variables.
    #[must_use]
    fn with_dbapi_from_env(self) -> Self;
}

impl DbapiExt for ApplicationBuilder {
    fn with_dbapi(self, config: DbapiConfig) -> Self {
        self.with_providers(move |providers| {
            providers.add(DbapiServiceProvider::new(config));
        })
    }

    fn with_dbapi_from_env(self) -> Self {
        self.with_providers(|providers| {
            providers.add(DbapiServiceProvider::from_env());
        })
    }
}
