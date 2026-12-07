//! Laravel service provider and `ApplicationBuilder` extension for `neotales-dbapi`.

use laravel::config::cache::StoreConfig;
use laravel::config::queue::{ConnectionConfig, FailedJobs};
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::{ApplicationBuilder, ServiceProvider};

use crate::cache::DbapiCacheStore;
use crate::config::DbapiConfig;
use crate::manager::DbapiManager;
use crate::migrations::MigrationRegistry;
use crate::queue::{DbapiFailedJobs, DbapiQueueDriver};
use crate::session::DbapiSessionStore;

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
        let mut section = match &self.config {
            Some(explicit) => explicit.clone(),
            None => DbapiConfig::from_env(env),
        };
        if section.replace_queue_driver {
            if let FailedJobs::Database(db) = &config.queue.failed
                && !db.table.is_empty()
                && section.failed_jobs_table == "failed_jobs"
            {
                section.failed_jobs_table.clone_from(&db.table);
            }
            // Laravel's built-in FailedJobs::Database requires `laravel-rust/database` (sqlx).
            // Setting Discard avoids Worker startup failure while DbapiQueueDriver persists failures
            // directly via `DbapiFailedJobs` (`Failed::Kept`).
            config.queue.failed = FailedJobs::Discard;
        }
        config.set(section);
    }

    fn register(&self, app: &mut Registrar) {
        let dbapi_cfg = app.config().section::<DbapiConfig>().clone();

        app.singleton(move |container| {
            let cfg = container.config().section::<DbapiConfig>().clone();
            async move { cfg.build_migration_registry().map_err(laravel::Error::from) }
        });

        app.singleton(move |container| {
            let cfg = container.config().section::<DbapiConfig>().clone();
            async move {
                let manager = DbapiManager::connect(&cfg)
                    .await
                    .map_err(laravel::Error::from)?;
                if cfg.auto_migrate && !cfg.connections.is_empty() {
                    let registry = container.resolve::<MigrationRegistry>().await?;
                    registry
                        .migrate_up(&manager, None)
                        .await
                        .map_err(laravel::Error::from)?;
                }
                Ok(manager)
            }
        });

        register_session_driver(app, "dbapi", &dbapi_cfg.session_table);
        if dbapi_cfg.replace_session_driver {
            register_session_driver(app, "database", &dbapi_cfg.session_table);
        }

        register_cache_driver(app, "dbapi", &dbapi_cfg.cache_table);
        if dbapi_cfg.replace_cache_driver {
            register_cache_driver(app, "database", &dbapi_cfg.cache_table);
        }

        register_queue_driver(
            app,
            "dbapi",
            &dbapi_cfg.queue_table,
            &dbapi_cfg.failed_jobs_table,
        );
        if dbapi_cfg.replace_queue_driver {
            register_queue_driver(
                app,
                "database",
                &dbapi_cfg.queue_table,
                &dbapi_cfg.failed_jobs_table,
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
            let table = if session_cfg.table.is_empty() {
                fallback
            } else {
                session_cfg.table.clone()
            };
            let pool = manager
                .pool(session_cfg.connection.as_deref())
                .map_err(laravel::Error::from)?;
            DbapiSessionStore::new(pool, table)
        }
    });
}

fn register_cache_driver(app: &mut Registrar, driver_name: &str, fallback_table: &str) {
    let fallback_table = fallback_table.to_owned();
    app.cache()
        .extend(driver_name, move |container, definition| {
            let fallback = fallback_table.clone();
            async move {
                let manager = container.resolve::<DbapiManager>().await?;
                let (conn, table) = match definition.config() {
                    StoreConfig::Database(db) => (db.connection.clone(), db.table.clone()),
                    _ => (None, fallback),
                };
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
    fallback_queue_table: &str,
    fallback_failed_table: &str,
) {
    let fallback_queue = fallback_queue_table.to_owned();
    let fallback_failed = fallback_failed_table.to_owned();
    app.queue()
        .extend(driver_name, move |container, definition| {
            let fallback = fallback_queue.clone();
            let failed_fallback = fallback_failed.clone();
            async move {
                let manager = container.resolve::<DbapiManager>().await?;
                let (conn, table) = match definition.config() {
                    ConnectionConfig::Database(db) => (db.connection.clone(), db.table.clone()),
                    _ => (None, fallback),
                };
                let pool = manager
                    .pool(conn.as_deref())
                    .map_err(laravel::Error::from)?;
                let mut driver = DbapiQueueDriver::new(pool, definition.name(), table)?;
                let failed = match &container.config().queue.failed {
                    FailedJobs::Database(db) => {
                        let failed_pool = manager
                            .pool(db.connection.as_deref())
                            .map_err(laravel::Error::from)?;
                        DbapiFailedJobs::new(failed_pool, &db.table)?
                    }
                    _ => DbapiFailedJobs::new(
                        manager
                            .pool(conn.as_deref())
                            .map_err(laravel::Error::from)?,
                        failed_fallback,
                    )?,
                };
                driver = driver.with_failed_jobs(failed);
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
