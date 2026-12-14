//! Cloudflare D1 query-builder bridge and Workers runtime helpers.
//!
//! Cloudflare D1 runs exclusively inside a JavaScript Workers isolate via `!Send` local futures
//! (`D1Pool` under `target_arch = "wasm32"`). On non-`wasm32` hosts this module provides
//! [`D1ModelBridge`] to render [`Dialect::D1`] SQL, validate JavaScript safe-integer bounds
//! (`-9_007_199_254_740_991..=9_007_199_254_740_991`), and surface [`paging`] and
//! [`numeric_to_f64`] utilities.

use neotales_dbapi::query::{BuiltQuery, Insert, NamedRow, Query, ToRow};
use neotales_dbapi::{DbError, Dialect, Parameter, Value};
pub use neotales_dbapi_d1::{numeric_to_f64, paging};

#[cfg(target_arch = "wasm32")]
pub use neotales_dbapi_d1::{D1BatchStatement, D1Pager, D1Pool};

use crate::model::{DbModel, apply_insert_timestamps};

/// Minimum signed integer representable without precision loss in JavaScript numbers (`-(2^53 - 1)`).
pub const D1_MIN_SAFE_INT: i64 = -9_007_199_254_740_991;

/// Maximum signed integer representable without precision loss in JavaScript numbers (`2^53 - 1`).
pub const D1_MAX_SAFE_INT: i64 = 9_007_199_254_740_991;

/// Dialect renderer and JS safe-integer validator for Cloudflare D1 queries and [`DbModel`] rows.
#[derive(Debug, Clone, Copy, Default)]
pub struct D1ModelBridge;

impl D1ModelBridge {
    /// Validates that every numeric parameter respects JavaScript/D1 safe-integer bounds.
    ///
    /// # Errors
    /// Returns [`neotales_dbapi::ErrorKind::Unsupported`] if any `i64` falls outside
    /// `[D1_MIN_SAFE_INT, D1_MAX_SAFE_INT]` or if an `f64` is non-finite or an unsafe integral value.
    pub fn validate_parameters(params: &[Parameter]) -> Result<(), DbError> {
        for param in params {
            match param.value() {
                Value::I64(_) | Value::F64(_) => {
                    numeric_to_f64(param.value())?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Renders `query` for [`Dialect::D1`] and verifies D1 parameter safety.
    ///
    /// # Errors
    /// Returns [`DbError`] if query rendering fails or any parameter violates D1 numeric limits.
    pub fn render_query(query: &dyn Query) -> Result<BuiltQuery, DbError> {
        let built = query.render(Dialect::D1)?;
        Self::validate_parameters(built.parameters())?;
        Ok(built)
    }

    /// Builds and renders an `INSERT` statement for `M::TABLE` with reserved model timestamps
    /// populated automatically.
    ///
    /// Callers must omit configured `DbModel::CREATED_AT` / `DbModel::UPDATED_AT` fields from
    /// `row`; supplying an explicit duplicate assignment surfaces `ErrorKind::InvalidArgument`
    /// during rendering.
    ///
    /// # Errors
    /// Returns [`DbError`] if rendering (including duplicate reserved timestamps) or D1 numeric
    /// validation fails.
    pub fn render_insert<M: DbModel>(row: NamedRow) -> Result<BuiltQuery, DbError> {
        let row = apply_insert_timestamps::<M>(row);
        let stmt = Insert::into(M::TABLE).row(row);
        Self::render_query(&stmt)
    }

    /// Serializes `model` via [`ToRow`] and renders a D1-validated `INSERT` statement with reserved
    /// model timestamps populated automatically.
    ///
    /// Write DTOs must omit configured `DbModel::CREATED_AT` / `DbModel::UPDATED_AT` fields (or
    /// annotate them `#[db(skip_if_none)]` with `None`); supplying an explicit duplicate surfaces
    /// `ErrorKind::InvalidArgument` during rendering.
    ///
    /// # Errors
    /// Returns [`DbError`] if rendering (including duplicate reserved timestamps) or D1 numeric
    /// validation fails.
    pub fn render_insert_model<M: DbModel, T: ToRow>(model: &T) -> Result<BuiltQuery, DbError> {
        Self::render_insert::<M>(model.to_named_row())
    }

    /// Executes a single rendered [`Query`] via [`D1Pool::execute_uncertain_async`] inside a
    /// Cloudflare Worker isolate.
    ///
    /// # Errors
    /// Returns [`DbError`] on pre-dispatch validation failure or `WriteOutcomeUnknown` on Workers
    /// promise rejection.
    #[cfg(target_arch = "wasm32")]
    pub async fn execute_uncertain(pool: &D1Pool, query: &dyn Query) -> Result<u64, DbError> {
        let built = Self::render_query(query)?;
        pool.execute_uncertain_async(built.sql(), built.parameters())
            .await
    }

    /// Executes an atomic slice of [`Query`] statements via [`D1Pool::batch_uncertain_async`]
    /// inside a Cloudflare Worker isolate.
    ///
    /// # Errors
    /// Returns [`DbError`] on pre-dispatch validation failure or `WriteOutcomeUnknown` on Workers
    /// promise rejection.
    #[cfg(target_arch = "wasm32")]
    pub async fn batch_uncertain(
        pool: &D1Pool,
        queries: &[&dyn Query],
    ) -> Result<Vec<u64>, DbError> {
        let mut statements = Vec::with_capacity(queries.len());
        for query in queries {
            let built = Self::render_query(*query)?;
            statements.push(D1BatchStatement::new(
                built.sql(),
                built.parameters().to_vec(),
            )?);
        }
        pool.batch_uncertain_async(statements).await
    }
}
