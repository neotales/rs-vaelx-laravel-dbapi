//! Laravel-ergonomic `Model` and query-builder parity over `neotales-dbapi`.
//!
//! Provides [`DbModel`], [`ModelQuery`], [`Paginator`], [`CursorPage`], safe N+1-free relation
//! batch loaders ([`load_belongs_to`], [`load_has_many`]), [`transaction_with_after_commit`],
//! and [`DbBound`] route model binding without `sqlx` or any `unsafe` code.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::hash::Hash;
use std::marker::PhantomData;
use std::pin::Pin;
use std::str::FromStr;

use laravel::axum::extract::FromRequestParts;
use laravel::axum::http::request::Parts;
use laravel::routing::Params;
use neotales_dbapi::query::{
    ColumnRef, ColumnValue, Delete, Expr, Ident, Insert, IntoColumnExpr, IntoExpr, IntoExprList,
    IntoQueryValue, NamedRow, OrderBy, Select, TypedCol, Update,
};
use neotales_dbapi::{DbError, Dialect, Pool, Row, RowLimit, Session, Transaction, TxOptions};
use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;

use crate::manager::DbapiManager;

/// Error returned by [`DbModel`] convenience operations such as `find_or_fail` and `first_or_fail`.
#[derive(Debug)]
pub enum ModelError {
    /// No matching record existed (or it was soft-deleted under the active scope).
    NotFound {
        /// Table name of the requested model.
        table: &'static str,
    },
    /// Underlying `neotales-dbapi` query or decode failure.
    Db(DbError),
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { table } => write!(f, "no matching record found in `{table}`"),
            Self::Db(err) => write!(f, "database model error: {err}"),
        }
    }
}

impl std::error::Error for ModelError {}

impl From<DbError> for ModelError {
    fn from(value: DbError) -> Self {
        Self::Db(value)
    }
}

impl ModelError {
    /// Converts this model error into a [`laravel::Error`] (mapping `NotFound` to HTTP 404).
    pub fn into_laravel_error(self) -> laravel::Error {
        match self {
            Self::NotFound { .. } => laravel::abort(404),
            Self::Db(err) => laravel::Error::msg(err.to_string()),
        }
    }
}

/// Soft-delete query scope matching Laravel's `SoftDeletes` behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SoftDeleteScope {
    /// Exclude rows where `DELETED_AT` is non-null (default when `DELETED_AT` is `Some`).
    #[default]
    ActiveOnly,
    /// Include both active and soft-deleted rows.
    WithTrashed,
    /// Return only soft-deleted rows where `DELETED_AT IS NOT NULL`.
    OnlyTrashed,
}

/// Laravel-style database model backed by `neotales-dbapi` [`FromRow`] and [`neotales_dbapi::query`].
///
/// Combine with `#[derive(neotales_dbapi::FromRow, neotales_dbapi::Table)]` for compile-time
/// column descriptors ([`TypedCol`]) and zero-boilerplate row decoding.
pub trait DbModel: FromRow + Clone + Send + Sync + Sized + 'static {
    /// Primary key type (must convert into a `neotales-dbapi` query value).
    type Key: IntoQueryValue + Clone + Eq + Hash + Send + Sync + 'static;

    /// SQL table name.
    const TABLE: &'static str;

    /// Primary key column name (defaults to `"id"`).
    const PRIMARY_KEY: &'static str = "id";

    /// Column name used for route model binding (`DbBound<Self>`). Defaults to [`Self::PRIMARY_KEY`].
    const ROUTE_KEY: &'static str = Self::PRIMARY_KEY;

    /// Optional creation timestamp column name.
    const CREATED_AT: Option<&'static str> = None;

    /// Optional update timestamp column name.
    const UPDATED_AT: Option<&'static str> = None;

    /// Optional soft-delete timestamp column name.
    const DELETED_AT: Option<&'static str> = None;

    /// Returns this instance's primary key value.
    fn primary_key(&self) -> &Self::Key;

    /// Starts a fluent [`ModelQuery`] scoped to active (non-deleted) rows.
    fn query(pool: &dyn Pool) -> ModelQuery<'_, Self> {
        ModelQuery::new(pool)
    }

    /// Starts a fluent [`ModelQuery`] including soft-deleted rows.
    fn query_with_trashed(pool: &dyn Pool) -> ModelQuery<'_, Self> {
        ModelQuery::new(pool).with_trashed()
    }

    /// Starts a fluent [`ModelQuery`] returning only soft-deleted rows.
    fn query_only_trashed(pool: &dyn Pool) -> ModelQuery<'_, Self> {
        ModelQuery::new(pool).only_trashed()
    }

    /// Finds a single active record by primary key.
    ///
    /// # Errors
    /// Returns [`DbError`] if query rendering, execution, or row decoding fails.
    fn find(
        pool: &dyn Pool,
        key: Self::Key,
    ) -> impl Future<Output = Result<Option<Self>, DbError>> + Send {
        async move {
            Self::query(pool)
                .where_eq(Self::PRIMARY_KEY, key)
                .first()
                .await
        }
    }

    /// Finds a single active record by primary key, returning [`ModelError::NotFound`] if absent.
    ///
    /// # Errors
    /// Returns [`ModelError::NotFound`] or [`ModelError::Db`].
    fn find_or_fail(
        pool: &dyn Pool,
        key: Self::Key,
    ) -> impl Future<Output = Result<Self, ModelError>> + Send {
        async move {
            Self::query(pool)
                .where_eq(Self::PRIMARY_KEY, key)
                .first_or_fail()
                .await
        }
    }

    /// Fetches all active records from [`Self::TABLE`].
    ///
    /// # Errors
    /// Returns [`DbError`] if query execution or decoding fails.
    fn all(pool: &dyn Pool) -> impl Future<Output = Result<Vec<Self>, DbError>> + Send {
        async move { Self::query(pool).get().await }
    }

    /// Inserts `row` into [`Self::TABLE`] (automatically populating `CREATED_AT`/`UPDATED_AT`
    /// if configured and not already set) and returns affected row count.
    ///
    /// # Errors
    /// Returns [`DbError`] on constraint, rendering, or provider failure.
    fn create(pool: &dyn Pool, row: NamedRow) -> impl Future<Output = Result<u64, DbError>> + Send {
        async move {
            let mut exec = pool;
            Self::create_in(&mut exec, row).await
        }
    }

    /// Inserts `row` into [`Self::TABLE`] and returns the newly inserted model via `RETURNING *`
    /// (or `OUTPUT INSERTED.*` on MSSQL; see [`supports_returning`]).
    ///
    /// # Errors
    /// Returns [`DbError`] on unsupported dialect, constraint violation, or decode failure.
    fn create_returning(
        pool: &dyn Pool,
        row: NamedRow,
    ) -> impl Future<Output = Result<Self, DbError>> + Send {
        async move {
            let mut exec = pool;
            Self::create_returning_in(&mut exec, row).await
        }
    }

    /// Serializes `model` via [`ToRow`] and inserts it into [`Self::TABLE`].
    ///
    /// # Errors
    /// Returns [`DbError`] on constraint, rendering, or provider failure.
    fn create_model<T: ToRow + Sync>(
        pool: &dyn Pool,
        model: &T,
    ) -> impl Future<Output = Result<u64, DbError>> + Send {
        async move { Self::create(pool, model.to_named_row()).await }
    }

    /// Serializes `model` via [`ToRow`], inserts it into [`Self::TABLE`], and decodes the
    /// inserted record.
    ///
    /// # Errors
    /// Returns [`DbError`] on unsupported dialect, constraint violation, or decode failure.
    fn create_model_returning<T: ToRow + Sync>(
        pool: &dyn Pool,
        model: &T,
    ) -> impl Future<Output = Result<Self, DbError>> + Send {
        async move { Self::create_returning(pool, model.to_named_row()).await }
    }

    /// Starts a fluent [`TxModelQuery`] bound to an active [`Executor`] (`Session`,
    /// `Transaction`, or `Pool`) scoped to active rows.
    fn query_in(exec: &mut dyn Executor) -> TxModelQuery<'_, Self> {
        TxModelQuery::new(exec)
    }

    /// Starts a fluent [`TxModelQuery`] bound to `exec` including soft-deleted rows.
    fn query_with_trashed_in(exec: &mut dyn Executor) -> TxModelQuery<'_, Self> {
        TxModelQuery::new(exec).with_trashed()
    }

    /// Starts a fluent [`TxModelQuery`] bound to `exec` returning only soft-deleted rows.
    fn query_only_trashed_in(exec: &mut dyn Executor) -> TxModelQuery<'_, Self> {
        TxModelQuery::new(exec).only_trashed()
    }

    /// Finds a single active record by primary key inside an active [`Executor`].
    ///
    /// # Errors
    /// Returns [`DbError`] if query rendering, execution, or row decoding fails.
    fn find_in(
        exec: &mut dyn Executor,
        key: Self::Key,
    ) -> impl Future<Output = Result<Option<Self>, DbError>> + Send {
        async move {
            Self::query_in(exec)
                .where_eq(Self::PRIMARY_KEY, key)
                .first()
                .await
        }
    }

    /// Finds a single active record by primary key inside `exec`, returning
    /// [`ModelError::NotFound`] if absent.
    ///
    /// # Errors
    /// Returns [`ModelError::NotFound`] or [`ModelError::Db`].
    fn find_or_fail_in(
        exec: &mut dyn Executor,
        key: Self::Key,
    ) -> impl Future<Output = Result<Self, ModelError>> + Send {
        async move {
            Self::query_in(exec)
                .where_eq(Self::PRIMARY_KEY, key)
                .first_or_fail()
                .await
        }
    }

    /// Inserts `row` inside an active [`Executor`] (`Session` or `Transaction`) and returns the
    /// affected row count.
    ///
    /// # Errors
    /// Returns [`DbError`] on constraint, rendering, or provider failure.
    fn create_in(
        exec: &mut dyn Executor,
        row: NamedRow,
    ) -> impl Future<Output = Result<u64, DbError>> + Send {
        async move {
            let row = apply_insert_timestamps::<Self>(row);
            let stmt = Insert::into(Self::TABLE).row(row);
            exec.execute_query_async(&stmt).await
        }
    }

    /// Inserts `row` inside an active [`Executor`] and returns the newly inserted model.
    ///
    /// # Errors
    /// Returns [`DbError`] on unsupported dialect, constraint violation, or decode failure.
    fn create_returning_in(
        exec: &mut dyn Executor,
        row: NamedRow,
    ) -> impl Future<Output = Result<Self, DbError>> + Send {
        async move {
            let row = apply_insert_timestamps::<Self>(row);
            let stmt = Insert::into(Self::TABLE).row(row).returning_all();
            let row = exec
                .fetch_one_query_async(&stmt, RowLimit::new(4, 1024 * 1024)?)
                .await?;
            row.decode::<Self>()
        }
    }

    /// Serializes `model` via [`ToRow`] and inserts it inside an active [`Executor`].
    ///
    /// # Errors
    /// Returns [`DbError`] on constraint, rendering, or provider failure.
    fn create_model_in<T: ToRow + Sync>(
        exec: &mut dyn Executor,
        model: &T,
    ) -> impl Future<Output = Result<u64, DbError>> + Send {
        async move { Self::create_in(exec, model.to_named_row()).await }
    }

    /// Serializes `model` via [`ToRow`], inserts it inside an active [`Executor`], and decodes
    /// the inserted record.
    ///
    /// # Errors
    /// Returns [`DbError`] on unsupported dialect, constraint violation, or decode failure.
    fn create_model_returning_in<T: ToRow + Sync>(
        exec: &mut dyn Executor,
        model: &T,
    ) -> impl Future<Output = Result<Self, DbError>> + Send {
        async move { Self::create_returning_in(exec, model.to_named_row()).await }
    }
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

pub(crate) fn apply_insert_timestamps<M: DbModel>(mut row: NamedRow) -> NamedRow {
    let now = now_rfc3339();
    if let Some(created_at) = M::CREATED_AT {
        row = row.set(created_at, now.clone());
    }
    if let Some(updated_at) = M::UPDATED_AT {
        row = row.set(updated_at, now);
    }
    row
}

/// Offset pagination result mirroring Laravel's paginator metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paginator<M> {
    /// Items on the current page.
    pub items: Vec<M>,
    /// Total matching rows across all pages.
    pub total: u64,
    /// Items requested per page.
    pub per_page: u64,
    /// 1-based current page number.
    pub current_page: u64,
    /// 1-based last available page (`>= 1`).
    pub last_page: u64,
}

impl<M> Paginator<M> {
    /// Returns `true` when there is another page after [`Self::current_page`].
    #[must_use]
    pub const fn has_more(&self) -> bool {
        self.current_page < self.last_page
    }
}

/// Keyset cursor pagination result for stable infinite-scroll / high-volume feeds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorPage<M, K> {
    /// Items on this page (at most `per_page`).
    pub items: Vec<M>,
    /// Cursor value to pass as `after` for the next page, if more rows remain.
    pub next_cursor: Option<K>,
    /// Whether another page exists beyond this slice.
    pub has_more: bool,
}

struct ModelQuerySpec<M> {
    predicates: Vec<Expr>,
    orders: Vec<OrderBy>,
    limit: Option<u64>,
    offset: Option<u64>,
    row_limit: RowLimit,
    soft_delete_scope: SoftDeleteScope,
    marker: PhantomData<fn() -> M>,
}

impl<M: DbModel> ModelQuerySpec<M> {
    fn new() -> Self {
        Self {
            predicates: Vec::new(),
            orders: Vec::new(),
            limit: None,
            offset: None,
            row_limit: RowLimit::default(),
            soft_delete_scope: SoftDeleteScope::ActiveOnly,
            marker: PhantomData,
        }
    }

    fn filter(mut self, expr: impl IntoExpr) -> Self {
        self.predicates.push(expr.into_expr());
        self
    }

    fn where_eq(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().eq(value.into_expr()));
        self
    }

    fn where_ne(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().ne(value.into_expr()));
        self
    }

    fn where_gt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().gt(value.into_expr()));
        self
    }

    fn where_ge(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().ge(value.into_expr()));
        self
    }

    fn where_lt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().lt(value.into_expr()));
        self
    }

    fn where_le(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().le(value.into_expr()));
        self
    }

    fn where_like(mut self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().like(pattern.into_expr()));
        self
    }

    fn where_in(mut self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
        self.predicates
            .push(column.into_column_expr().in_list(values.into_expr_list()));
        self
    }

    fn where_not_in(mut self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
        self.predicates.push(
            column
                .into_column_expr()
                .not_in_list(values.into_expr_list()),
        );
        self
    }

    fn where_null(mut self, column: impl IntoColumnExpr) -> Self {
        self.predicates.push(column.into_column_expr().is_null());
        self
    }

    fn where_not_null(mut self, column: impl IntoColumnExpr) -> Self {
        self.predicates
            .push(column.into_column_expr().is_not_null());
        self
    }

    fn where_col_eq<C, V>(mut self, col: TypedCol<C>, value: V) -> Self
    where
        V: ColumnValue<C>,
    {
        self.predicates.push(col.eq(value));
        self
    }

    fn order_asc(mut self, column: impl IntoColumnExpr) -> Self {
        self.orders.push(OrderBy::asc(column.into_column_expr()));
        self
    }

    fn order_desc(mut self, column: impl IntoColumnExpr) -> Self {
        self.orders.push(OrderBy::desc(column.into_column_expr()));
        self
    }

    fn effective_predicates(&self) -> Result<Vec<Expr>, DbError> {
        let mut preds = self.predicates.clone();
        if let Some(deleted_col) = M::DELETED_AT {
            let ident = Ident::new(deleted_col)?;
            let expr = Expr::col(ColumnRef::from_ident(ident));
            match self.soft_delete_scope {
                SoftDeleteScope::ActiveOnly => preds.push(expr.is_null()),
                SoftDeleteScope::OnlyTrashed => preds.push(expr.is_not_null()),
                SoftDeleteScope::WithTrashed => {}
            }
        }
        Ok(preds)
    }

    fn build_select(&self, include_order_and_window: bool) -> Result<Select, DbError> {
        let mut stmt = Select::from_table(M::TABLE);
        for pred in self.effective_predicates()? {
            stmt = stmt.where_expr(pred);
        }
        if include_order_and_window {
            stmt = stmt.select_all();
            for order in &self.orders {
                stmt = stmt.order_by(order.clone());
            }
            if let Some(limit) = self.limit {
                stmt = stmt.limit(limit);
            }
            if let Some(offset) = self.offset {
                stmt = stmt.offset(offset);
            }
        }
        Ok(stmt)
    }

    fn apply_predicates_to_update(&self, mut stmt: Update) -> Result<Update, DbError> {
        let preds = self.effective_predicates()?;
        if preds.is_empty() {
            stmt = stmt.unfiltered();
        } else {
            for pred in preds {
                stmt = stmt.where_expr(pred);
            }
        }
        Ok(stmt)
    }

    async fn exec_get(&self, exec: &mut dyn Executor) -> Result<Vec<M>, DbError> {
        let stmt = self.build_select(true)?;
        let rows = exec.fetch_all_query_async(&stmt, self.row_limit).await?;
        Row::decode_all(&rows)
    }

    async fn exec_first(&self, exec: &mut dyn Executor) -> Result<Option<M>, DbError> {
        let mut stmt = self.build_select(true)?;
        stmt = stmt.limit(1);
        let rows = exec
            .fetch_all_query_async(&stmt, RowLimit::new(1, self.row_limit.bytes())?)
            .await?;
        match rows.into_iter().next() {
            Some(row) => row.decode::<M>().map(Some),
            None => Ok(None),
        }
    }

    async fn exec_count(&self, exec: &mut dyn Executor) -> Result<u64, DbError> {
        let stmt = self.build_select(false)?.select_expr(Expr::count_all());
        let row = exec
            .fetch_one_query_async(&stmt, RowLimit::new(1, 4096)?)
            .await?;
        let count = row.read_at::<i64>(0)?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    async fn exec_exists(&self, exec: &mut dyn Executor) -> Result<bool, DbError> {
        let stmt = self
            .build_select(false)?
            .select_expr(Expr::val(1_i64))
            .limit(1);
        let rows = exec
            .fetch_all_query_async(&stmt, RowLimit::new(1, 4096)?)
            .await?;
        Ok(!rows.is_empty())
    }

    async fn exec_paginate(
        &self,
        exec: &mut dyn Executor,
        page: u64,
        per_page: u64,
    ) -> Result<Paginator<M>, DbError> {
        let current_page = page.max(1);
        let per_page = per_page.max(1);
        let total = self.exec_count(exec).await?;
        let last_page = if total == 0 {
            1
        } else {
            total.div_ceil(per_page)
        };
        let offset = (current_page - 1).saturating_mul(per_page);

        let mut stmt = self.build_select(true)?;
        if self.orders.is_empty() && exec.dialect() == Some(Dialect::Mssql) {
            let pk_ident = Ident::new(M::PRIMARY_KEY)?;
            stmt = stmt.order_by(OrderBy::asc(Expr::col(ColumnRef::from_ident(pk_ident))));
        }
        stmt = stmt.limit(per_page).offset(offset);
        let limit_budget = RowLimit::new(
            usize::try_from(per_page).unwrap_or(4096).max(1),
            self.row_limit.bytes(),
        )?;
        let rows = exec.fetch_all_query_async(&stmt, limit_budget).await?;
        let items = Row::decode_all(&rows)?;

        Ok(Paginator {
            items,
            total,
            per_page,
            current_page,
            last_page,
        })
    }

    async fn exec_cursor_paginate<K, F>(
        &self,
        exec: &mut dyn Executor,
        key_col: &str,
        after: Option<K>,
        per_page: u64,
        extract_key: F,
    ) -> Result<CursorPage<M, K>, DbError>
    where
        K: IntoQueryValue + Clone,
        F: Fn(&M) -> K,
    {
        let per_page = per_page.max(1);
        let mut stmt = self.build_select(false)?.select_all();
        let col_ident = Ident::new(key_col)?;
        let col_ref = Expr::col(ColumnRef::from_ident(col_ident));
        if let Some(cursor) = after {
            stmt = stmt.where_expr(col_ref.clone().gt(Expr::val(cursor)));
        }
        stmt = stmt.order_by(OrderBy::asc(col_ref)).limit(per_page + 1);
        let fetch_cap = usize::try_from(per_page + 1).unwrap_or(4096).max(2);
        let rows = exec
            .fetch_all_query_async(&stmt, RowLimit::new(fetch_cap, self.row_limit.bytes())?)
            .await?;
        let mut items: Vec<M> = Row::decode_all(&rows)?;
        let has_more = u64::try_from(items.len()).unwrap_or(0) > per_page;
        if has_more {
            items.truncate(usize::try_from(per_page).unwrap_or(items.len()));
        }
        let next_cursor = if has_more {
            items.last().map(extract_key)
        } else {
            None
        };
        Ok(CursorPage {
            items,
            next_cursor,
            has_more,
        })
    }

    async fn exec_update<I, K, V>(
        &self,
        exec: &mut dyn Executor,
        assignments: I,
    ) -> Result<u64, DbError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: neotales_dbapi::query::IntoIdent,
        V: IntoExpr,
    {
        let mut stmt = Update::table(M::TABLE).set_all(assignments);
        if let Some(updated_col) = M::UPDATED_AT {
            stmt = stmt.set(updated_col, now_rfc3339());
        }
        let stmt = self.apply_predicates_to_update(stmt)?;
        exec.execute_query_async(&stmt).await
    }

    async fn exec_delta(
        &self,
        exec: &mut dyn Executor,
        column: &str,
        amount: i64,
        add: bool,
    ) -> Result<u64, DbError> {
        let col_ident = Ident::new(column)?;
        let col_expr = Expr::col(ColumnRef::from_ident(col_ident));
        let delta = Expr::val(amount);
        let rhs = if add {
            col_expr.plus(delta)
        } else {
            col_expr.minus(delta)
        };
        let mut stmt = Update::table(M::TABLE).set(column, rhs);
        if let Some(updated_col) = M::UPDATED_AT {
            stmt = stmt.set(updated_col, now_rfc3339());
        }
        let stmt = self.apply_predicates_to_update(stmt)?;
        exec.execute_query_async(&stmt).await
    }

    async fn exec_delete(&self, exec: &mut dyn Executor) -> Result<u64, DbError> {
        if let Some(deleted_col) = M::DELETED_AT {
            let now = now_rfc3339();
            return self.exec_update(exec, [(deleted_col, now)]).await;
        }
        self.exec_force_delete(exec).await
    }

    async fn exec_force_delete(&self, exec: &mut dyn Executor) -> Result<u64, DbError> {
        let mut stmt = Delete::from(M::TABLE);
        let preds = self.effective_predicates()?;
        if preds.is_empty() {
            stmt = stmt.unfiltered();
        } else {
            for pred in preds {
                stmt = stmt.where_expr(pred);
            }
        }
        exec.execute_query_async(&stmt).await
    }

    async fn exec_restore(&self, exec: &mut dyn Executor) -> Result<u64, DbError> {
        let Some(deleted_col) = M::DELETED_AT else {
            return Ok(0);
        };
        let mut stmt = Update::table(M::TABLE).set_null(deleted_col);
        if let Some(updated_col) = M::UPDATED_AT {
            stmt = stmt.set(updated_col, now_rfc3339());
        }
        if self.predicates.is_empty() {
            stmt = stmt.unfiltered();
        } else {
            for pred in &self.predicates {
                stmt = stmt.where_expr(pred.clone());
            }
        }
        exec.execute_query_async(&stmt).await
    }
}

macro_rules! delegate_query_builders {
    () => {
        /// Overrides the `neotales-dbapi` [`RowLimit`] applied to fetches (default allows 4096 rows).
        pub const fn row_limit(mut self, limit: RowLimit) -> Self {
            self.spec.row_limit = limit;
            self
        }

        /// Includes soft-deleted rows when [`DbModel::DELETED_AT`] is set.
        pub const fn with_trashed(mut self) -> Self {
            self.spec.soft_delete_scope = SoftDeleteScope::WithTrashed;
            self
        }

        /// Restricts results to soft-deleted rows when [`DbModel::DELETED_AT`] is set.
        pub const fn only_trashed(mut self) -> Self {
            self.spec.soft_delete_scope = SoftDeleteScope::OnlyTrashed;
            self
        }

        /// Appends a custom `WHERE` [`Expr`] predicate (combined with `AND`).
        pub fn filter(mut self, expr: impl IntoExpr) -> Self {
            self.spec = self.spec.filter(expr);
            self
        }

        /// Appends `column = value`.
        pub fn where_eq(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_eq(column, value);
            self
        }

        /// Appends `column <> value`.
        pub fn where_ne(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_ne(column, value);
            self
        }

        /// Appends `column > value`.
        pub fn where_gt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_gt(column, value);
            self
        }

        /// Appends `column >= value`.
        pub fn where_ge(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_ge(column, value);
            self
        }

        /// Appends `column < value`.
        pub fn where_lt(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_lt(column, value);
            self
        }

        /// Appends `column <= value`.
        pub fn where_le(mut self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.spec = self.spec.where_le(column, value);
            self
        }

        /// Appends `column LIKE pattern`.
        pub fn where_like(mut self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
            self.spec = self.spec.where_like(column, pattern);
            self
        }

        /// Appends `column IN (values...)`.
        pub fn where_in(mut self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
            self.spec = self.spec.where_in(column, values);
            self
        }

        /// Appends `column NOT IN (values...)`.
        pub fn where_not_in(
            mut self,
            column: impl IntoColumnExpr,
            values: impl IntoExprList,
        ) -> Self {
            self.spec = self.spec.where_not_in(column, values);
            self
        }

        /// Appends `column IS NULL`.
        pub fn where_null(mut self, column: impl IntoColumnExpr) -> Self {
            self.spec = self.spec.where_null(column);
            self
        }

        /// Appends `column IS NOT NULL`.
        pub fn where_not_null(mut self, column: impl IntoColumnExpr) -> Self {
            self.spec = self.spec.where_not_null(column);
            self
        }

        /// Type-checked equality predicate using a [`TypedCol`] generated by `#[derive(Table)]`.
        pub fn where_col_eq<C, V>(mut self, col: TypedCol<C>, value: V) -> Self
        where
            V: ColumnValue<C>,
        {
            self.spec = self.spec.where_col_eq(col, value);
            self
        }

        /// Appends `ORDER BY column ASC`.
        pub fn order_asc(mut self, column: impl IntoColumnExpr) -> Self {
            self.spec = self.spec.order_asc(column);
            self
        }

        /// Appends `ORDER BY column DESC`.
        pub fn order_desc(mut self, column: impl IntoColumnExpr) -> Self {
            self.spec = self.spec.order_desc(column);
            self
        }

        /// Sets SQL `LIMIT`.
        pub const fn limit(mut self, limit: u64) -> Self {
            self.spec.limit = Some(limit);
            self
        }

        /// Sets SQL `OFFSET`.
        pub const fn offset(mut self, offset: u64) -> Self {
            self.spec.offset = Some(offset);
            self
        }
    };
}

/// Fluent, dialect-aware query builder for any [`DbModel`].
#[must_use = "a ModelQuery does nothing unless a terminal method like .get(), .first(), .count(), or .paginate() is awaited"]
pub struct ModelQuery<'a, M> {
    pool: &'a dyn Pool,
    spec: ModelQuerySpec<M>,
}

impl<M> fmt::Debug for ModelQuery<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelQuery")
            .field("predicate_count", &self.spec.predicates.len())
            .field("order_count", &self.spec.orders.len())
            .field("limit", &self.spec.limit)
            .field("offset", &self.spec.offset)
            .field("soft_delete_scope", &self.spec.soft_delete_scope)
            .finish_non_exhaustive()
    }
}

impl<'a, M: DbModel> ModelQuery<'a, M> {
    /// Creates a new [`ModelQuery`] bound to `pool`.
    pub fn new(pool: &'a dyn Pool) -> Self {
        Self {
            pool,
            spec: ModelQuerySpec::new(),
        }
    }

    delegate_query_builders!();

    /// Executes the query and decodes all matching rows as `Vec<M>`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or row decode failure.
    pub async fn get(&self) -> Result<Vec<M>, DbError> {
        let mut exec = self.pool;
        self.spec.exec_get(&mut exec).await
    }

    /// Executes the query with `LIMIT 1` and returns the first matching row, if any.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or row decode failure.
    pub async fn first(&self) -> Result<Option<M>, DbError> {
        let mut exec = self.pool;
        self.spec.exec_first(&mut exec).await
    }

    /// Executes the query with `LIMIT 1`, returning [`ModelError::NotFound`] if empty.
    ///
    /// # Errors
    /// Returns [`ModelError::NotFound`] or [`ModelError::Db`].
    pub async fn first_or_fail(&self) -> Result<M, ModelError> {
        self.first()
            .await?
            .ok_or(ModelError::NotFound { table: M::TABLE })
    }

    /// Returns the total count of matching rows (`SELECT COUNT(*)`).
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn count(&self) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_count(&mut exec).await
    }

    /// Returns `true` if at least one matching row exists.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn exists(&self) -> Result<bool, DbError> {
        let mut exec = self.pool;
        self.spec.exec_exists(&mut exec).await
    }

    /// Fetches a 1-based offset page (`LIMIT per_page OFFSET (page - 1) * per_page`) along with
    /// total row count.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn paginate(&self, page: u64, per_page: u64) -> Result<Paginator<M>, DbError> {
        let mut exec = self.pool;
        self.spec.exec_paginate(&mut exec, page, per_page).await
    }

    /// Fetches a keyset-paginated slice ordered ascending by `key_col`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn cursor_paginate<K, F>(
        &self,
        key_col: &str,
        after: Option<K>,
        per_page: u64,
        extract_key: F,
    ) -> Result<CursorPage<M, K>, DbError>
    where
        K: IntoQueryValue + Clone,
        F: Fn(&M) -> K,
    {
        let mut exec = self.pool;
        self.spec
            .exec_cursor_paginate(&mut exec, key_col, after, per_page, extract_key)
            .await
    }

    /// Updates all matching rows with `assignments` (bumping [`DbModel::UPDATED_AT`] if configured).
    ///
    /// # Errors
    /// Returns [`DbError`] on empty predicate (unless explicit predicates exist), rendering, or
    /// execution failure.
    pub async fn update<I, K, V>(&self, assignments: I) -> Result<u64, DbError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: neotales_dbapi::query::IntoIdent,
        V: IntoExpr,
    {
        let mut exec = self.pool;
        self.spec.exec_update(&mut exec, assignments).await
    }

    /// Atomically increments `column` by `amount` (`SET column = column + amount`) on matching rows.
    ///
    /// # Errors
    /// Returns [`DbError`] on invalid column name, rendering, or execution failure.
    pub async fn increment(&self, column: &str, amount: i64) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_delta(&mut exec, column, amount, true).await
    }

    /// Atomically decrements `column` by `amount` (`SET column = column - amount`) on matching rows.
    ///
    /// # Errors
    /// Returns [`DbError`] on invalid column name, rendering, or execution failure.
    pub async fn decrement(&self, column: &str, amount: i64) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_delta(&mut exec, column, amount, false).await
    }

    /// Soft-deletes matching rows when [`DbModel::DELETED_AT`] is configured; otherwise hard-deletes.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn delete(&self) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_delete(&mut exec).await
    }

    /// Permanently deletes all matching rows via `DELETE FROM`, bypassing soft deletes.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn force_delete(&self) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_force_delete(&mut exec).await
    }

    /// Restores soft-deleted rows by clearing [`DbModel::DELETED_AT`] to `NULL`.
    ///
    /// Returns `0` when the model does not define [`DbModel::DELETED_AT`].
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn restore(&self) -> Result<u64, DbError> {
        let mut exec = self.pool;
        self.spec.exec_restore(&mut exec).await
    }
}

/// Fluent, dialect-aware query builder bound to an active [`Executor`] (`Session` or
/// `Transaction`), returned by [`DbModel::query_in`].
#[must_use = "a TxModelQuery does nothing unless a terminal method like .get(), .first(), .count(), or .paginate() is awaited"]
pub struct TxModelQuery<'a, M> {
    exec: &'a mut dyn Executor,
    spec: ModelQuerySpec<M>,
}

impl<M> fmt::Debug for TxModelQuery<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxModelQuery")
            .field("predicate_count", &self.spec.predicates.len())
            .field("order_count", &self.spec.orders.len())
            .field("limit", &self.spec.limit)
            .field("offset", &self.spec.offset)
            .field("soft_delete_scope", &self.spec.soft_delete_scope)
            .finish_non_exhaustive()
    }
}

impl<'a, M: DbModel> TxModelQuery<'a, M> {
    /// Creates a new [`TxModelQuery`] bound to `exec`.
    pub fn new(exec: &'a mut dyn Executor) -> Self {
        Self {
            exec,
            spec: ModelQuerySpec::new(),
        }
    }

    delegate_query_builders!();

    /// Executes the query inside the bound [`Executor`] and decodes matching rows as `Vec<M>`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or row decode failure.
    pub async fn get(&mut self) -> Result<Vec<M>, DbError> {
        self.spec.exec_get(self.exec).await
    }

    /// Executes the query with `LIMIT 1` inside `self.exec` and returns the first row, if any.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or row decode failure.
    pub async fn first(&mut self) -> Result<Option<M>, DbError> {
        self.spec.exec_first(self.exec).await
    }

    /// Executes the query with `LIMIT 1` inside `self.exec`, returning [`ModelError::NotFound`] if empty.
    ///
    /// # Errors
    /// Returns [`ModelError::NotFound`] or [`ModelError::Db`].
    pub async fn first_or_fail(&mut self) -> Result<M, ModelError> {
        self.first()
            .await?
            .ok_or(ModelError::NotFound { table: M::TABLE })
    }

    /// Returns the total count of matching rows inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn count(&mut self) -> Result<u64, DbError> {
        self.spec.exec_count(self.exec).await
    }

    /// Returns `true` if at least one matching row exists inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn exists(&mut self) -> Result<bool, DbError> {
        self.spec.exec_exists(self.exec).await
    }

    /// Fetches a 1-based offset page inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn paginate(&mut self, page: u64, per_page: u64) -> Result<Paginator<M>, DbError> {
        self.spec.exec_paginate(self.exec, page, per_page).await
    }

    /// Fetches a keyset-paginated slice inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering, execution, or decode failure.
    pub async fn cursor_paginate<K, F>(
        &mut self,
        key_col: &str,
        after: Option<K>,
        per_page: u64,
        extract_key: F,
    ) -> Result<CursorPage<M, K>, DbError>
    where
        K: IntoQueryValue + Clone,
        F: Fn(&M) -> K,
    {
        self.spec
            .exec_cursor_paginate(self.exec, key_col, after, per_page, extract_key)
            .await
    }

    /// Updates matching rows inside `self.exec` (bumping [`DbModel::UPDATED_AT`] if configured).
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn update<I, K, V>(&mut self, assignments: I) -> Result<u64, DbError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: neotales_dbapi::query::IntoIdent,
        V: IntoExpr,
    {
        self.spec.exec_update(self.exec, assignments).await
    }

    /// Atomically increments `column` by `amount` inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on invalid column name, rendering, or execution failure.
    pub async fn increment(&mut self, column: &str, amount: i64) -> Result<u64, DbError> {
        self.spec.exec_delta(self.exec, column, amount, true).await
    }

    /// Atomically decrements `column` by `amount` inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on invalid column name, rendering, or execution failure.
    pub async fn decrement(&mut self, column: &str, amount: i64) -> Result<u64, DbError> {
        self.spec.exec_delta(self.exec, column, amount, false).await
    }

    /// Soft-deletes (or hard-deletes) matching rows inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn delete(&mut self) -> Result<u64, DbError> {
        self.spec.exec_delete(self.exec).await
    }

    /// Permanently deletes matching rows inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn force_delete(&mut self) -> Result<u64, DbError> {
        self.spec.exec_force_delete(self.exec).await
    }

    /// Restores soft-deleted rows inside `self.exec`.
    ///
    /// # Errors
    /// Returns [`DbError`] on rendering or execution failure.
    pub async fn restore(&mut self) -> Result<u64, DbError> {
        self.spec.exec_restore(self.exec).await
    }
}

/// Batch-loads parent records (`belongs_to`) for a slice of child models in a single `WHERE IN`
/// query, avoiding N+1 round-trips and using 100% safe Rust.
///
/// # Errors
/// Returns [`DbError`] if fetching parent models fails.
pub async fn load_belongs_to<Child, Parent, F>(
    pool: &dyn Pool,
    children: &[Child],
    foreign_key: F,
) -> Result<HashMap<Parent::Key, Parent>, DbError>
where
    Parent: DbModel,
    F: Fn(&Child) -> Option<Parent::Key>,
{
    let mut keys: Vec<Parent::Key> = Vec::new();
    for child in children {
        if let Some(fk) = foreign_key(child)
            && !keys.contains(&fk)
        {
            keys.push(fk);
        }
    }
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let exprs: Vec<Expr> = keys.into_iter().map(Expr::val).collect();
    let parents = Parent::query(pool)
        .where_in(Parent::PRIMARY_KEY, exprs)
        .get()
        .await?;
    Ok(parents
        .into_iter()
        .map(|parent| (parent.primary_key().clone(), parent))
        .collect())
}

/// Batch-loads child records (`has_many`) for a slice of parent models in a single `WHERE IN`
/// query, grouped by parent primary key.
///
/// # Errors
/// Returns [`DbError`] if fetching child models fails.
pub async fn load_has_many<Parent, Child, F>(
    pool: &dyn Pool,
    parents: &[Parent],
    child_fk_col: &str,
    child_fk: F,
) -> Result<HashMap<Parent::Key, Vec<Child>>, DbError>
where
    Parent: DbModel,
    Child: DbModel,
    F: Fn(&Child) -> Parent::Key,
{
    if parents.is_empty() {
        return Ok(HashMap::new());
    }
    let parent_keys: Vec<Expr> = parents
        .iter()
        .map(|p| Expr::val(p.primary_key().clone()))
        .collect();
    let children = Child::query(pool)
        .where_in(child_fk_col, parent_keys)
        .get()
        .await?;
    let mut grouped: HashMap<Parent::Key, Vec<Child>> = HashMap::new();
    for child in children {
        grouped.entry(child_fk(&child)).or_default().push(child);
    }
    Ok(grouped)
}

type AfterCommitCallback = Box<dyn FnOnce() + Send + 'static>;

/// Queue of callbacks invoked only if the surrounding database transaction commits cleanly.
#[derive(Default)]
pub struct AfterCommitHooks {
    callbacks: Vec<AfterCommitCallback>,
}

impl fmt::Debug for AfterCommitHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AfterCommitHooks")
            .field("queued", &self.callbacks.len())
            .finish()
    }
}

impl AfterCommitHooks {
    /// Creates an empty hook queue.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a closure to execute after the transaction commits.
    pub fn push(&mut self, callback: impl FnOnce() + Send + 'static) {
        self.callbacks.push(Box::new(callback));
    }
}

/// Runs `work` inside a `neotales-dbapi` transaction, executing queued [`AfterCommitHooks`]
/// only after `commit_async()` succeeds.
///
/// # Errors
/// Returns [`DbError`] if starting, running, or committing the transaction fails (rolling back
/// explicitly before returning an error).
pub async fn transaction_with_after_commit<'a, F, T>(
    session: &'a mut dyn Session,
    options: TxOptions,
    work: F,
) -> Result<T, DbError>
where
    F: for<'tx> FnOnce(
        &'tx mut (dyn Transaction<'a> + 'a),
        &'tx mut AfterCommitHooks,
    ) -> Pin<Box<dyn Future<Output = Result<T, DbError>> + Send + 'tx>>,
{
    let mut tx = session.begin_async(options).await?;
    let mut hooks = AfterCommitHooks::new();
    match work(&mut *tx, &mut hooks).await {
        Ok(value) => {
            tx.commit_async().await?;
            for hook in hooks.callbacks {
                hook();
            }
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback_async().await;
            Err(err)
        }
    }
}

/// Laravel/Axum route-model binding extractor resolving `M` from [`DbapiManager`] using
/// [`DbModel::ROUTE_KEY`].
///
/// Responds with `404 Not Found` if the parameter fails to parse or no active record exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbBound<M>(pub M);

impl<M, S> FromRequestParts<S> for DbBound<M>
where
    M: DbModel,
    M::Key: FromStr,
    S: Send + Sync,
{
    type Rejection = laravel::Error;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Params(params_map) =
            Params::<BTreeMap<String, String>>::from_request_parts(parts, state)
                .await
                .map_err(|_| laravel::abort(404))?;

        let raw = params_map
            .get(M::ROUTE_KEY)
            .or_else(|| {
                if params_map.len() == 1 {
                    params_map.values().next()
                } else {
                    None
                }
            })
            .ok_or_else(|| laravel::abort(404))?;

        let key = raw.parse::<M::Key>().map_err(|_| laravel::abort(404))?;
        let manager = laravel::container::resolve::<DbapiManager>().await?;
        let pool = manager.default_pool().map_err(laravel::Error::from)?;

        let model = M::query(&*pool)
            .where_eq(M::ROUTE_KEY, key)
            .first_or_fail()
            .await
            .map_err(ModelError::into_laravel_error)?;
        Ok(Self(model))
    }
}

/// Helper verifying [`Dialect`] support for `RETURNING` / `OUTPUT INSERTED.*` projections.
#[must_use]
pub const fn supports_returning(dialect: Dialect) -> bool {
    matches!(
        dialect,
        Dialect::Sqlite
            | Dialect::Postgres
            | Dialect::MariaDb
            | Dialect::Mssql
            | Dialect::LibSql
            | Dialect::D1
    )
}

/// Re-exported `neotales-dbapi` derive traits and query helpers for ergonomic model usage.
pub use neotales_dbapi::{
    Executor, FromRow, QueryOptions as DbQueryOptions, Table, ToRow, Value as DbValue, sql,
};
