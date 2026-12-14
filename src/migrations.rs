//! Modular, conditional database migration registry over `neotales-dbapi` and `neotales-migration-*`.
//!
//! Optional subsystems (sessions, cache/locks, queues/failed jobs, auth RBAC, groups, API keys,
//! MFA, passkeys, social sign-in) register their schema as an independent [`MigrationModule`] with
//! explicit `depends_on` edges and an `enabled` toggle, all tracked in a single shared
//! `neotales-migration` ledger table.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::time::Duration;

use neotales_dbapi::Dialect;
#[cfg(any(feature = "mysql", feature = "mariadb"))]
use neotales_dbapi::QueryOptions;
#[cfg(any(
    feature = "sqlite",
    feature = "postgres",
    feature = "mysql",
    feature = "mariadb",
    feature = "mssql",
    feature = "libsql"
))]
use neotales_migration::PersistedHistory;
use neotales_migration::{Migration, Migrations};

use crate::cache::ddl_cache_tables;
use crate::manager::{DbapiManager, DbapiManagerError};
use crate::queue::{ddl_failed_jobs, ddl_jobs};
use crate::session::ddl_session;
use crate::sql::validate_identifier_path;

/// Default shared ledger table used by [`MigrationRegistry`].
pub const DEFAULT_MIGRATION_LEDGER: &str = "neotales_migrations";

const ALL_SQL_DIALECTS: [Dialect; 6] = [
    Dialect::Sqlite,
    Dialect::Postgres,
    Dialect::MySql,
    Dialect::MariaDb,
    Dialect::Mssql,
    Dialect::LibSql,
];

/// Errors produced when building, planning, or executing a [`MigrationRegistry`].
#[derive(Debug)]
pub enum MigrationRegistryError {
    /// A module name is empty or contains unsupported characters.
    InvalidModule(String),
    /// Two modules registered under the same module name.
    DuplicateModule(String),
    /// An enabled module declares a dependency that is not registered.
    MissingDependency {
        /// Module declaring the dependency.
        module: String,
        /// Missing dependency name.
        dependency: String,
    },
    /// An enabled module depends on a module that is currently disabled.
    DisabledDependency {
        /// Enabled module.
        module: String,
        /// Disabled dependency name.
        dependency: String,
    },
    /// Rolling back `module` is blocked while `dependent` remains enabled.
    DependentModuleActive {
        /// Target module to roll back.
        module: String,
        /// Enabled module that still depends on `module`.
        dependent: String,
    },
    /// Enabled module dependencies contain a cycle.
    CyclicDependency(Vec<String>),
    /// Two registered modules claim ownership of the same database object name.
    OverlappingManagedObject {
        /// Shared database object identifier.
        object: String,
        /// First module claiming `object`.
        first_module: String,
        /// Second module claiming `object`.
        second_module: String,
    },
    /// The target connection dialect is not supported by compiled migration features.
    UnsupportedDialect(Dialect),
    /// Module has no migration definition registered for the connection's SQL dialect.
    MissingDialectMigrations {
        /// Module lacking migrations for `dialect`.
        module: String,
        /// Connection SQL dialect.
        dialect: Dialect,
    },
    /// Failure acquiring a connection or resolving a named pool from [`DbapiManager`].
    Manager(DbapiManagerError),
    /// Underlying `neotales-migration-*` backend failure (sanitized).
    Backend(String),
}

impl fmt::Display for MigrationRegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidModule(name) => write!(f, "invalid migration module name `{name}`"),
            Self::DuplicateModule(name) => write!(f, "duplicate migration module `{name}`"),
            Self::MissingDependency { module, dependency } => {
                write!(
                    f,
                    "migration module `{module}` depends on unregistered `{dependency}`"
                )
            }
            Self::DisabledDependency { module, dependency } => {
                write!(
                    f,
                    "enabled migration module `{module}` depends on disabled `{dependency}`"
                )
            }
            Self::DependentModuleActive { module, dependent } => {
                write!(
                    f,
                    "cannot roll back module `{module}` while dependent `{dependent}` is enabled"
                )
            }
            Self::CyclicDependency(nodes) => {
                write!(
                    f,
                    "cyclic migration module dependency: {}",
                    nodes.join(", ")
                )
            }
            Self::OverlappingManagedObject {
                object,
                first_module,
                second_module,
            } => write!(
                f,
                "managed object `{object}` claimed by both `{first_module}` and `{second_module}`"
            ),
            Self::UnsupportedDialect(dialect) => {
                write!(f, "no migration backend enabled for dialect {dialect:?}")
            }
            Self::MissingDialectMigrations { module, dialect } => {
                write!(
                    f,
                    "module `{module}` has no migrations registered for dialect {dialect:?}"
                )
            }
            Self::Manager(err) => write!(f, "migration manager error: {err}"),
            Self::Backend(msg) => write!(f, "migration backend error: {msg}"),
        }
    }
}

impl std::error::Error for MigrationRegistryError {}

impl From<DbapiManagerError> for MigrationRegistryError {
    fn from(value: DbapiManagerError) -> Self {
        Self::Manager(value)
    }
}

/// Declarative, toggleable migration unit registered in [`MigrationRegistry`].
#[derive(Clone, Debug)]
pub struct MigrationModule {
    name: String,
    depends_on: Vec<String>,
    enabled: bool,
    fingerprint: String,
    migrations_by_dialect: BTreeMap<Dialect, Migrations>,
    managed_objects: Vec<String>,
}

impl MigrationModule {
    /// Creates a new enabled module descriptor.
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError::InvalidModule`] if `name` is empty, does not start with
    /// an ASCII lowercase letter, or contains characters outside `[a-z0-9_-]`.
    pub fn new(
        name: impl Into<String>,
        fingerprint: impl Into<String>,
    ) -> Result<Self, MigrationRegistryError> {
        let name = name.into();
        if !valid_module_name(&name) {
            return Err(MigrationRegistryError::InvalidModule(name));
        }
        let fingerprint = fingerprint.into();
        if fingerprint.trim().is_empty() {
            return Err(MigrationRegistryError::InvalidModule(name));
        }
        Ok(Self {
            name,
            depends_on: Vec::new(),
            enabled: true,
            fingerprint,
            migrations_by_dialect: BTreeMap::new(),
            managed_objects: Vec::new(),
        })
    }

    /// Toggles whether this module should be migrated during [`MigrationRegistry::migrate_up`].
    #[must_use]
    pub const fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Declares an upstream module name that must be enabled and migrated first.
    #[must_use]
    pub fn depends_on(mut self, dependency: impl Into<String>) -> Self {
        self.depends_on.push(dependency.into());
        self
    }

    /// Attaches dialect-specific [`Migrations`] for `dialect`.
    #[must_use]
    pub fn dialect(mut self, dialect: Dialect, migrations: Migrations) -> Self {
        self.migrations_by_dialect.insert(dialect, migrations);
        self
    }

    /// Records the database objects (tables, views, triggers, indexes) owned by this module.
    #[must_use]
    pub fn managed_objects<S: Into<String>>(
        mut self,
        objects: impl IntoIterator<Item = S>,
    ) -> Self {
        self.managed_objects
            .extend(objects.into_iter().map(Into::into));
        self
    }

    /// Returns the module identifier.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns whether this module is currently enabled.
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns whether this module has migration definitions registered for `dialect`.
    #[must_use]
    pub fn supports_dialect(&self, dialect: Dialect) -> bool {
        self.migrations_by_dialect.contains_key(&dialect)
    }

    /// Returns declared upstream module names.
    #[must_use]
    pub fn depends_on_modules(&self) -> &[String] {
        &self.depends_on
    }

    /// Returns the module binding fingerprint.
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// Returns the database objects owned by this module.
    #[must_use]
    pub fn managed_object_names(&self) -> &[String] {
        &self.managed_objects
    }
}

/// Read-only inspection status of a single module inside a [`MigrationPlan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModulePlanStatus {
    /// Enabled module has unapplied migrations waiting to run.
    Pending,
    /// Enabled module matches its applied ledger entries.
    UpToDate,
    /// Disabled module has never been applied and will remain skipped.
    DisabledNotApplied,
    /// Disabled module was previously applied; objects are preserved untouched.
    DisabledPreviouslyApplied,
    /// Backend does not support non-mutating ledger inspection (`MySQL` / `MariaDB`).
    UnknownBackend,
}

/// Result of [`MigrationRegistry::plan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationPlan {
    /// Ordered list of `(module_name, status)`.
    pub modules: Vec<(String, ModulePlanStatus)>,
}

/// Result of [`MigrationRegistry::migrate_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    /// Enabled modules verified or applied in dependency order.
    pub applied_modules: Vec<String>,
    /// Disabled modules skipped without dropping or modifying objects.
    pub skipped_disabled: Vec<String>,
}

/// Coordinates modular, conditionally enabled migrations over a shared `neotales-migration` ledger.
#[derive(Clone, Debug)]
pub struct MigrationRegistry {
    ledger_table: String,
    postgres_schema: String,
    mssql_schema: String,
    mysql_database: Option<String>,
    lock_timeout: Duration,
    sqlite_busy_timeout_ms: u64,
    modules: BTreeMap<String, MigrationModule>,
}

impl Default for MigrationRegistry {
    fn default() -> Self {
        Self::new(DEFAULT_MIGRATION_LEDGER)
            .unwrap_or_else(|_| unreachable!("DEFAULT_MIGRATION_LEDGER is valid"))
    }
}

impl MigrationRegistry {
    /// Creates an empty registry targeting `ledger_table`.
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError::InvalidModule`] if `ledger_table` is not a valid simple
    /// SQL identifier.
    pub fn new(ledger_table: impl Into<String>) -> Result<Self, MigrationRegistryError> {
        let ledger_table = ledger_table.into();
        if !valid_identifier(&ledger_table) {
            return Err(MigrationRegistryError::InvalidModule(ledger_table));
        }
        Ok(Self {
            ledger_table,
            postgres_schema: "public".to_owned(),
            mssql_schema: "dbo".to_owned(),
            mysql_database: None,
            lock_timeout: Duration::from_secs(5),
            sqlite_busy_timeout_ms: 5_000,
            modules: BTreeMap::new(),
        })
    }

    /// Sets the `PostgreSQL` schema owning the ledger and unqualified objects (default `"public"`).
    #[must_use]
    pub fn postgres_schema(mut self, schema: impl Into<String>) -> Self {
        self.postgres_schema = schema.into();
        self
    }

    /// Sets the SQL Server schema owning the ledger and unqualified objects (default `"dbo"`).
    #[must_use]
    pub fn mssql_schema(mut self, schema: impl Into<String>) -> Self {
        self.mssql_schema = schema.into();
        self
    }

    /// Explicitly sets the `MySQL` / `MariaDB` database name (otherwise queried via `DATABASE()`).
    #[must_use]
    pub fn mysql_database(mut self, database: impl Into<String>) -> Self {
        self.mysql_database = Some(database.into());
        self
    }

    /// Sets lock acquisition timeout for migration transactions (default 5 seconds).
    #[must_use]
    pub fn lock_timeout(mut self, timeout: Duration) -> Self {
        self.lock_timeout = timeout;
        let millis = timeout.as_millis();
        self.sqlite_busy_timeout_ms = u64::try_from(millis).unwrap_or(u64::MAX);
        self
    }

    /// Returns the shared ledger table name.
    #[must_use]
    pub fn ledger_table(&self) -> &str {
        &self.ledger_table
    }

    /// Registers a module fluently.
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError::DuplicateModule`] or
    /// [`MigrationRegistryError::OverlappingManagedObject`].
    pub fn register(mut self, module: MigrationModule) -> Result<Self, MigrationRegistryError> {
        self.register_mut(module)?;
        Ok(self)
    }

    /// Registers a module into `self`.
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError::DuplicateModule`] or
    /// [`MigrationRegistryError::OverlappingManagedObject`].
    pub fn register_mut(&mut self, module: MigrationModule) -> Result<(), MigrationRegistryError> {
        if self.modules.contains_key(&module.name) {
            return Err(MigrationRegistryError::DuplicateModule(module.name));
        }
        for existing in self.modules.values() {
            for obj in &module.managed_objects {
                if existing
                    .managed_objects
                    .iter()
                    .any(|candidate| candidate == obj)
                {
                    return Err(MigrationRegistryError::OverlappingManagedObject {
                        object: obj.clone(),
                        first_module: existing.name.clone(),
                        second_module: module.name.clone(),
                    });
                }
            }
        }
        self.modules.insert(module.name.clone(), module);
        Ok(())
    }

    /// Returns enabled modules topologically ordered (`dependencies` before `dependents`).
    ///
    /// # Errors
    /// Returns [`MigrationRegistryError::MissingDependency`],
    /// [`MigrationRegistryError::DisabledDependency`], or
    /// [`MigrationRegistryError::CyclicDependency`].
    pub fn resolve_order(&self) -> Result<Vec<&MigrationModule>, MigrationRegistryError> {
        let enabled: BTreeMap<&str, &MigrationModule> = self
            .modules
            .values()
            .filter(|module| module.enabled)
            .map(|module| (module.name.as_str(), module))
            .collect();

        let mut indegree: BTreeMap<&str, usize> =
            enabled.keys().map(|name| (*name, 0_usize)).collect();
        let mut dependents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();

        for (&name, &module) in &enabled {
            let mut seen_deps = BTreeSet::new();
            for dep in &module.depends_on {
                if !seen_deps.insert(dep.as_str()) {
                    continue;
                }
                let Some(dep_mod) = self.modules.get(dep) else {
                    return Err(MigrationRegistryError::MissingDependency {
                        module: name.to_owned(),
                        dependency: dep.clone(),
                    });
                };
                if !dep_mod.enabled {
                    return Err(MigrationRegistryError::DisabledDependency {
                        module: name.to_owned(),
                        dependency: dep.clone(),
                    });
                }
                dependents.entry(dep.as_str()).or_default().push(name);
                if let Some(count) = indegree.get_mut(name) {
                    *count += 1;
                }
            }
        }

        let mut ready: VecDeque<&str> = indegree
            .iter()
            .filter(|&(_, deg)| *deg == 0)
            .map(|(&name, _)| name)
            .collect();
        let mut ordered = Vec::with_capacity(enabled.len());

        while let Some(current) = ready.pop_front() {
            if let Some(&module) = enabled.get(current) {
                ordered.push(module);
            }
            if let Some(children) = dependents.get(current) {
                let mut newly_ready = Vec::new();
                for &child in children {
                    if let Some(deg) = indegree.get_mut(child) {
                        *deg -= 1;
                        if *deg == 0 {
                            newly_ready.push(child);
                        }
                    }
                }
                newly_ready.sort_unstable();
                for child in newly_ready {
                    ready.push_back(child);
                }
            }
        }

        if ordered.len() != enabled.len() {
            let remaining: Vec<String> = indegree
                .into_iter()
                .filter(|(_, deg)| *deg > 0)
                .map(|(name, _)| name.to_owned())
                .collect();
            return Err(MigrationRegistryError::CyclicDependency(remaining));
        }

        Ok(ordered)
    }

    /// Inspects ledger status for all registered modules without mutating schema state.
    ///
    /// # Errors
    /// Fails if dependency resolution fails, the target connection is missing, its dialect is
    /// unsupported, or ledger inspection fails.
    pub async fn plan(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
    ) -> Result<MigrationPlan, MigrationRegistryError> {
        let ordered_enabled = self.resolve_order()?;
        let dialect = resolve_dialect(manager, connection)?;
        ensure_dialect_compiled(dialect)?;

        let mut planned_enabled = Vec::with_capacity(ordered_enabled.len());
        for module in ordered_enabled {
            let migrations = module.migrations_by_dialect.get(&dialect).ok_or_else(|| {
                MigrationRegistryError::MissingDialectMigrations {
                    module: module.name.clone(),
                    dialect,
                }
            })?;
            planned_enabled.push((module, migrations));
        }

        let mut modules = Vec::with_capacity(self.modules.len());
        for (module, migrations) in planned_enabled {
            let status = self
                .inspect_module(manager, connection, dialect, module, Some(migrations))
                .await?;
            modules.push((module.name.clone(), status));
        }

        for module in self.modules.values().filter(|m| !m.enabled) {
            let status = self
                .inspect_module(manager, connection, dialect, module, None)
                .await?;
            modules.push((module.name.clone(), status));
        }

        Ok(MigrationPlan { modules })
    }

    /// Runs migrations for every enabled module in dependency order on the shared ledger.
    ///
    /// Disabled modules are skipped without altering or dropping previously applied tables.
    ///
    /// # Errors
    /// Fails on dependency graph errors, missing dialect scripts, connection lookup errors, or
    /// backend migration errors.
    pub async fn migrate_up(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
    ) -> Result<MigrationReport, MigrationRegistryError> {
        let ordered = self.resolve_order()?;
        let dialect = resolve_dialect(manager, connection)?;
        ensure_dialect_compiled(dialect)?;

        let mut planned = Vec::with_capacity(ordered.len());
        for module in ordered {
            let migrations = module.migrations_by_dialect.get(&dialect).ok_or_else(|| {
                MigrationRegistryError::MissingDialectMigrations {
                    module: module.name.clone(),
                    dialect,
                }
            })?;
            planned.push((module, migrations));
        }

        let mut applied_modules = Vec::with_capacity(planned.len());
        for (module, migrations) in planned {
            self.up_module(manager, connection, dialect, module, migrations)
                .await?;
            applied_modules.push(module.name.clone());
        }

        let skipped_disabled = self
            .modules
            .values()
            .filter(|module| !module.enabled)
            .map(|module| module.name.clone())
            .collect();

        Ok(MigrationReport {
            applied_modules,
            skipped_disabled,
        })
    }

    /// Rolls back `count` migrations on `module_name` unless an enabled module depends on it.
    ///
    /// # Errors
    /// Fails if `module_name` is unknown, another enabled module depends on it, dialect scripts are
    /// absent, or the backend rollback rejects the request.
    pub async fn migrate_down(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module_name: &str,
        count: usize,
    ) -> Result<(), MigrationRegistryError> {
        let Some(module) = self.modules.get(module_name) else {
            return Err(MigrationRegistryError::InvalidModule(
                module_name.to_owned(),
            ));
        };

        for candidate in self
            .modules
            .values()
            .filter(|m| m.enabled && m.name != module_name)
        {
            if candidate.depends_on.iter().any(|dep| dep == module_name) {
                return Err(MigrationRegistryError::DependentModuleActive {
                    module: module_name.to_owned(),
                    dependent: candidate.name.clone(),
                });
            }
        }

        let dialect = resolve_dialect(manager, connection)?;
        ensure_dialect_compiled(dialect)?;
        let migrations = module.migrations_by_dialect.get(&dialect).ok_or_else(|| {
            MigrationRegistryError::MissingDialectMigrations {
                module: module.name.clone(),
                dialect,
            }
        })?;
        self.down_module(manager, connection, dialect, module, migrations, count)
            .await
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "postgres",
        feature = "mysql",
        feature = "mariadb",
        feature = "mssql",
        feature = "libsql"
    ))]
    #[allow(clippy::too_many_lines)]
    async fn inspect_module(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        dialect: Dialect,
        module: &MigrationModule,
        migrations: Option<&Migrations>,
    ) -> Result<ModulePlanStatus, MigrationRegistryError> {
        let history = match dialect {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => {
                let pool = manager.sqlite_pool(connection).ok_or_else(|| {
                    MigrationRegistryError::Backend("missing SQLite pool handle".to_owned())
                })?;
                let backend = neotales_migration_sqlite::SqliteBackend::new(
                    &self.ledger_table,
                    self.sqlite_busy_timeout_ms,
                )
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
                backend
                    .inspect_with_pool(pool.as_ref(), &module.name)
                    .await
                    .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?
            }
            #[cfg(feature = "postgres")]
            Dialect::Postgres => {
                let pool = manager.pool(connection)?;
                let backend = neotales_migration_postgres::PostgresBackend::new(
                    &self.postgres_schema,
                    &self.ledger_table,
                    self.lock_timeout,
                )
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
                match migrations {
                    Some(expected) => backend
                        .inspect_for_definitions(pool.as_ref(), &module.name, expected)
                        .await
                        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?,
                    None => backend
                        .inspect(pool.as_ref(), &module.name)
                        .await
                        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?,
                }
            }
            #[cfg(feature = "mssql")]
            Dialect::Mssql => {
                let provider = manager.mssql_pool(connection).ok_or_else(|| {
                    MigrationRegistryError::Backend("missing MSSQL provider handle".to_owned())
                })?;
                let backend = neotales_migration_mssql::SqlServerBackend::new(
                    &self.mssql_schema,
                    &self.ledger_table,
                    self.lock_timeout,
                )
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
                match migrations {
                    Some(expected) => backend
                        .inspect_for_definitions(provider.as_ref(), &module.name, expected)
                        .await
                        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?,
                    None => backend
                        .inspect(provider.as_ref(), &module.name)
                        .await
                        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?,
                }
            }
            #[cfg(feature = "mysql")]
            Dialect::MySql => {
                let provider = manager.mysql_pool(connection).ok_or_else(|| {
                    MigrationRegistryError::Backend("missing MySQL provider handle".to_owned())
                })?;
                let db = self.resolve_mysql_database(manager, connection).await?;
                let backend = neotales_migration_mysql::MySqlBackend::new(
                    db,
                    &self.ledger_table,
                    self.lock_timeout,
                )
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
                backend
                    .inspect(provider.as_ref(), &module.name)
                    .await
                    .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?
            }
            #[cfg(feature = "mariadb")]
            Dialect::MariaDb => {
                let provider = manager.mariadb_pool(connection).ok_or_else(|| {
                    MigrationRegistryError::Backend("missing MariaDB provider handle".to_owned())
                })?;
                let db = self.resolve_mysql_database(manager, connection).await?;
                let backend = neotales_migration_mariadb::MariaDbBackend::new(
                    db,
                    &self.ledger_table,
                    self.lock_timeout,
                )
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
                backend
                    .inspect(provider.as_ref(), &module.name)
                    .await
                    .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?
            }
            #[cfg(feature = "libsql")]
            Dialect::LibSql => {
                self.inspect_libsql_module(manager, connection, module, migrations)
                    .await?
            }
            other => return Err(MigrationRegistryError::UnsupportedDialect(other)),
        };

        classify_history(
            module.enabled,
            &module.fingerprint,
            history.as_ref(),
            migrations,
        )
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "postgres",
        feature = "mysql",
        feature = "mariadb",
        feature = "mssql",
        feature = "libsql"
    )))]
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn inspect_module(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        dialect: Dialect,
        module: &MigrationModule,
        migrations: Option<&Migrations>,
    ) -> Result<ModulePlanStatus, MigrationRegistryError> {
        let _ = (self, manager, connection, module, migrations);
        Err(MigrationRegistryError::UnsupportedDialect(dialect))
    }

    async fn up_module(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        dialect: Dialect,
        module: &MigrationModule,
        migrations: &Migrations,
    ) -> Result<(), MigrationRegistryError> {
        self.run_module_action(manager, connection, dialect, module, migrations, None)
            .await
    }

    async fn down_module(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        dialect: Dialect,
        module: &MigrationModule,
        migrations: &Migrations,
        count: usize,
    ) -> Result<(), MigrationRegistryError> {
        self.run_module_action(
            manager,
            connection,
            dialect,
            module,
            migrations,
            Some(count),
        )
        .await
    }

    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn run_module_action(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        dialect: Dialect,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let _ = (manager, connection, module, migrations, down_count);
        match dialect {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => {
                self.run_sqlite(manager, connection, module, migrations, down_count)
                    .await
            }
            #[cfg(feature = "postgres")]
            Dialect::Postgres => {
                self.run_postgres(manager, connection, module, migrations, down_count)
                    .await
            }
            #[cfg(feature = "mysql")]
            Dialect::MySql => {
                self.run_mysql(manager, connection, module, migrations, down_count)
                    .await
            }
            #[cfg(feature = "mariadb")]
            Dialect::MariaDb => {
                self.run_mariadb(manager, connection, module, migrations, down_count)
                    .await
            }
            #[cfg(feature = "mssql")]
            Dialect::Mssql => {
                self.run_mssql(manager, connection, module, migrations, down_count)
                    .await
            }
            #[cfg(feature = "libsql")]
            Dialect::LibSql => {
                self.run_libsql(manager, connection, module, migrations, down_count)
                    .await
            }
            other => Err(MigrationRegistryError::UnsupportedDialect(other)),
        }
    }

    #[cfg(feature = "sqlite")]
    async fn run_sqlite(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let pool = manager.sqlite_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing SQLite pool handle".to_owned())
        })?;
        let backend = neotales_migration_sqlite::SqliteBackend::new(
            &self.ledger_table,
            self.sqlite_busy_timeout_ms,
        )
        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = unqualified_objects(&module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up_with_pool(
                        pool.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down_with_pool(
                        pool.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "postgres")]
    async fn run_postgres(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let pool = manager.pool(connection)?;
        let backend = neotales_migration_postgres::PostgresBackend::new(
            &self.postgres_schema,
            &self.ledger_table,
            self.lock_timeout,
        )
        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = schema_qualified_objects(&self.postgres_schema, &module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up(
                        pool.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down(
                        pool.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map(|_| ())
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "mysql")]
    async fn run_mysql(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let provider = manager.mysql_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing MySQL provider handle".to_owned())
        })?;
        let db = self.resolve_mysql_database(manager, connection).await?;
        let backend =
            neotales_migration_mysql::MySqlBackend::new(db, &self.ledger_table, self.lock_timeout)
                .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = unqualified_objects(&module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map(|_| ())
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "mariadb")]
    async fn run_mariadb(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let provider = manager.mariadb_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing MariaDB provider handle".to_owned())
        })?;
        let db = self.resolve_mysql_database(manager, connection).await?;
        let backend = neotales_migration_mariadb::MariaDbBackend::new(
            db,
            &self.ledger_table,
            self.lock_timeout,
        )
        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = unqualified_objects(&module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map(|_| ())
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "mssql")]
    async fn run_mssql(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let provider = manager.mssql_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing MSSQL provider handle".to_owned())
        })?;
        let backend = neotales_migration_mssql::SqlServerBackend::new(
            &self.mssql_schema,
            &self.ledger_table,
            self.lock_timeout,
        )
        .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = schema_qualified_objects(&self.mssql_schema, &module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map(|_| ())
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "libsql")]
    async fn run_libsql(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: &Migrations,
        down_count: Option<usize>,
    ) -> Result<(), MigrationRegistryError> {
        let provider = manager.libsql_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing libSQL provider handle".to_owned())
        })?;
        let backend = neotales_migration_libsql::LibsqlBackend::new(&self.ledger_table)
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        let objects = unqualified_objects(&module.managed_objects);
        let res = match down_count {
            None => {
                backend
                    .up(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        &objects,
                    )
                    .await
            }
            Some(count) => {
                backend
                    .down(
                        provider.as_ref(),
                        &module.name,
                        migrations,
                        &module.fingerprint,
                        count,
                        &objects,
                    )
                    .await
            }
        };
        res.map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(feature = "libsql")]
    async fn inspect_libsql_module(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
        module: &MigrationModule,
        migrations: Option<&Migrations>,
    ) -> Result<Option<PersistedHistory>, MigrationRegistryError> {
        let Some(expected) =
            migrations.or_else(|| module.migrations_by_dialect.get(&Dialect::LibSql))
        else {
            return Ok(None);
        };
        let provider = manager.libsql_pool(connection).ok_or_else(|| {
            MigrationRegistryError::Backend("missing libSQL provider handle".to_owned())
        })?;
        let backend = neotales_migration_libsql::LibsqlBackend::new(&self.ledger_table)
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))?;
        backend
            .inspect(
                provider.as_ref(),
                &module.name,
                expected,
                &module.fingerprint,
            )
            .await
            .map_err(|err| MigrationRegistryError::Backend(err.to_string()))
    }

    #[cfg(any(feature = "mysql", feature = "mariadb"))]
    async fn resolve_mysql_database(
        &self,
        manager: &DbapiManager,
        connection: Option<&str>,
    ) -> Result<String, MigrationRegistryError> {
        if let Some(db) = &self.mysql_database {
            return Ok(db.clone());
        }
        let pool = manager.pool(connection)?;
        let row = pool
            .fetch_one_async("SELECT DATABASE() AS db", QueryOptions::new())
            .await
            .map_err(|_| {
                MigrationRegistryError::Backend("could not determine active MySQL database".into())
            })?;
        row.read::<String>("db").map_err(|_| {
            MigrationRegistryError::Backend("active MySQL database name missing".into())
        })
    }
}

fn resolve_dialect(
    manager: &DbapiManager,
    connection: Option<&str>,
) -> Result<Dialect, MigrationRegistryError> {
    let pool = manager.pool(connection)?;
    let Some(dialect) = pool.dialect() else {
        return Err(MigrationRegistryError::Backend(
            "target pool does not report a SQL dialect".to_owned(),
        ));
    };
    if !ALL_SQL_DIALECTS.contains(&dialect) {
        return Err(MigrationRegistryError::UnsupportedDialect(dialect));
    }
    Ok(dialect)
}

#[allow(clippy::match_like_matches_macro)]
const fn ensure_dialect_compiled(dialect: Dialect) -> Result<(), MigrationRegistryError> {
    let supported = match dialect {
        Dialect::Sqlite => cfg!(feature = "sqlite"),
        Dialect::Postgres => cfg!(feature = "postgres"),
        Dialect::MySql => cfg!(feature = "mysql"),
        Dialect::MariaDb => cfg!(feature = "mariadb"),
        Dialect::Mssql => cfg!(feature = "mssql"),
        Dialect::LibSql => cfg!(feature = "libsql"),
        _ => false,
    };
    if supported {
        Ok(())
    } else {
        Err(MigrationRegistryError::UnsupportedDialect(dialect))
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "postgres",
    feature = "mysql",
    feature = "mariadb",
    feature = "mssql",
    feature = "libsql"
))]
fn map_migration_core_error(err: neotales_migration::Error) -> MigrationRegistryError {
    let msg = match err {
        neotales_migration::Error::BindingDrift => {
            "migration module fingerprint differs from applied ledger"
        }
        neotales_migration::Error::InvalidBaseline => {
            "applied migration baseline barrier differs from definition"
        }
        neotales_migration::Error::UnknownApplied => {
            "ledger has more applied migrations than definitions"
        }
        neotales_migration::Error::Modified => "applied migration checksum differs from definition",
        neotales_migration::Error::HistoryDrift => {
            "applied migration history differs from definition"
        }
        _ => return MigrationRegistryError::Backend(err.to_string()),
    };
    MigrationRegistryError::Backend(msg.to_owned())
}

#[cfg(any(
    feature = "sqlite",
    feature = "postgres",
    feature = "mysql",
    feature = "mariadb",
    feature = "mssql",
    feature = "libsql"
))]
fn classify_history(
    enabled: bool,
    fingerprint: &str,
    history: Option<&PersistedHistory>,
    migrations: Option<&Migrations>,
) -> Result<ModulePlanStatus, MigrationRegistryError> {
    if !enabled {
        return Ok(match history {
            Some(hist) if !hist.applied.is_empty() => ModulePlanStatus::DisabledPreviouslyApplied,
            _ => ModulePlanStatus::DisabledNotApplied,
        });
    }
    let Some(expected) = migrations else {
        return Ok(ModulePlanStatus::Pending);
    };
    let status = expected
        .status(history, fingerprint)
        .map_err(map_migration_core_error)?;
    if status.pending().is_empty() {
        Ok(ModulePlanStatus::UpToDate)
    } else {
        Ok(ModulePlanStatus::Pending)
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "mysql",
    feature = "mariadb",
    feature = "libsql"
))]
fn unqualified_objects(objects: &[String]) -> Vec<&str> {
    objects
        .iter()
        .map(|obj| obj.split('.').next_back().unwrap_or(obj.as_str()))
        .collect()
}

#[cfg(any(feature = "postgres", feature = "mssql"))]
fn schema_qualified_objects<'a>(
    default_schema: &'a str,
    objects: &'a [String],
) -> Vec<(&'a str, &'a str)> {
    objects
        .iter()
        .map(|obj| match obj.split_once('.') {
            Some((schema, name)) => (schema, name),
            None => (default_schema, obj.as_str()),
        })
        .collect()
}

fn valid_module_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

fn valid_identifier(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && (bytes[0].is_ascii_lowercase() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

fn migrations_from_up(
    version: u64,
    name: &str,
    up_sql: String,
    down_sql: Option<String>,
) -> Result<Migrations, MigrationRegistryError> {
    let migration = Migration::new(version, name, up_sql, down_sql)
        .map_err(|_| MigrationRegistryError::InvalidModule(name.to_owned()))?;
    Migrations::new(vec![migration])
        .map_err(|_| MigrationRegistryError::InvalidModule(name.to_owned()))
}

fn register_all_dialects(
    mut module: MigrationModule,
    name: &str,
    mut build_up_down: impl FnMut(Dialect) -> (String, Option<String>),
) -> Result<MigrationModule, MigrationRegistryError> {
    for dialect in ALL_SQL_DIALECTS {
        let (up, down) = build_up_down(dialect);
        let migrations = migrations_from_up(1, name, up, down)?;
        module = module.dialect(dialect, migrations);
    }
    Ok(module)
}

/// Builds the conditional migration module for Laravel DB sessions (`{table}`).
///
/// # Errors
/// Returns [`MigrationRegistryError`] if `table` is not a valid SQL identifier path.
pub fn laravel_sessions_module(
    table: &str,
    enabled: bool,
) -> Result<MigrationModule, MigrationRegistryError> {
    let table = validate_identifier_path(table)
        .map_err(|_| MigrationRegistryError::InvalidModule(table.to_owned()))?;
    let module = MigrationModule::new("laravel_sessions", "neotales-laravel/sessions/v1")?
        .enabled(enabled)
        .managed_objects([table.as_str()]);
    register_all_dialects(module, "create_sessions_table", |dialect| {
        (
            ddl_session(dialect, &table),
            Some(drop_table_sql(dialect, &table)),
        )
    })
}

/// Builds the conditional migration module for Laravel DB cache and distributed locks (`{table}` + `{table}_locks`).
///
/// # Errors
/// Returns [`MigrationRegistryError`] if `table` is not a valid SQL identifier path.
pub fn laravel_cache_module(
    table: &str,
    enabled: bool,
) -> Result<MigrationModule, MigrationRegistryError> {
    let table = validate_identifier_path(table)
        .map_err(|_| MigrationRegistryError::InvalidModule(table.to_owned()))?;
    let locks_table = format!("{table}_locks");
    let module = MigrationModule::new("laravel_cache", "neotales-laravel/cache/v1")?
        .enabled(enabled)
        .managed_objects([table.as_str(), locks_table.as_str()]);
    register_all_dialects(module, "create_cache_and_locks_tables", |dialect| {
        let (entries, locks) = ddl_cache_tables(dialect, &table, &locks_table);
        (
            format!("{entries};\n{locks}"),
            Some(format!(
                "{};\n{}",
                drop_table_sql(dialect, &locks_table),
                drop_table_sql(dialect, &table)
            )),
        )
    })
}

/// Builds the conditional migration module for Laravel DB queues and failed jobs (`{jobs_table}` + `{failed_table}`).
///
/// # Errors
/// Returns [`MigrationRegistryError`] if either table name is not a valid SQL identifier path.
pub fn laravel_queue_module(
    jobs_table: &str,
    failed_table: &str,
    enabled: bool,
) -> Result<MigrationModule, MigrationRegistryError> {
    let jobs_table = validate_identifier_path(jobs_table)
        .map_err(|_| MigrationRegistryError::InvalidModule(jobs_table.to_owned()))?;
    let failed_table = validate_identifier_path(failed_table)
        .map_err(|_| MigrationRegistryError::InvalidModule(failed_table.to_owned()))?;
    let module = MigrationModule::new("laravel_queue", "neotales-laravel/queue/v1")?
        .enabled(enabled)
        .managed_objects([jobs_table.as_str(), failed_table.as_str()]);
    register_all_dialects(module, "create_queue_tables", |dialect| {
        (
            format!(
                "{};\n{}",
                ddl_jobs(dialect, &jobs_table),
                ddl_failed_jobs(dialect, &failed_table)
            ),
            Some(format!(
                "{};\n{}",
                drop_table_sql(dialect, &failed_table),
                drop_table_sql(dialect, &jobs_table)
            )),
        )
    })
}

fn drop_table_sql(dialect: Dialect, table: &str) -> String {
    match dialect {
        Dialect::Mssql => format!("IF OBJECT_ID('{table}', 'U') IS NOT NULL DROP TABLE {table}"),
        Dialect::Postgres => {
            let table = if table.contains('.') {
                table.to_owned()
            } else {
                format!("public.{table}")
            };
            format!("DROP TABLE IF EXISTS {table}")
        }
        _ => format!("DROP TABLE IF EXISTS {table}"),
    }
}
