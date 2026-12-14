#![forbid(unsafe_code)]
//! `neotales-dbapi` integration for `laravel-rust`.
//!
//! This crate replaces Laravel Rust's `database` session and cache drivers with
//! [`neotales_dbapi`]-backed stores and registers a [`DbapiManager`] singleton in Laravel's
//! container, without compiling `sqlx`.
//!
//! # Quick start
//!
//! ```no_run
//! # #[cfg(feature = "sqlite")]
//! # {
//! use laravel::Application;
//! use vaelx_laravel_dbapi::{DbapiConfig, DbapiExt};
//!
//! let app = Application::configure()
//!     .with_dbapi(DbapiConfig::sqlite("storage/app.sqlite"))
//!     .create();
//! # }
//! ```

mod cache;
mod config;
#[cfg(feature = "d1")]
pub mod d1;
mod manager;
mod migrations;
pub mod model;
mod provider;
mod queue;
mod session;
mod sql;

pub use cache::DbapiCacheStore;
pub use config::{DbapiConfig, DbapiConnectionConfig};
pub use manager::{DbapiManager, DbapiManagerError, ManagedPool};
pub use migrations::{
    DEFAULT_MIGRATION_LEDGER, MigrationModule, MigrationPlan, MigrationRegistry,
    MigrationRegistryError, MigrationReport, ModulePlanStatus, laravel_cache_module,
    laravel_queue_module, laravel_sessions_module,
};
pub use model::{
    AfterCommitHooks, CursorPage, DbBound, DbModel, Executor, FromRow, ModelError, ModelQuery,
    Paginator, SoftDeleteScope, Table, ToRow, TxModelQuery, load_belongs_to, load_has_many, sql,
    supports_returning, transaction_with_after_commit,
};
pub use neotales_dbapi;
pub use provider::{DbapiExt, DbapiServiceProvider};
pub use queue::{DbapiFailedJobs, DbapiQueueDriver, DbapiReservedJob, FailedJobRecord};
pub use session::DbapiSessionStore;
