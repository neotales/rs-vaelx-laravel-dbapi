//! Dialect-aware SQL helpers and identifier validation.

use std::time::Duration;

use neotales_dbapi::query::TableRef;
use neotales_dbapi::{DbError, DbType, Dialect, ErrorKind, Parameter, Pool, QueryOptions, Value};

/// Validates an optionally schema-qualified SQL identifier path (`table` or `schema.table`).
pub(crate) fn validate_identifier_path(path: &str) -> Result<String, laravel::Error> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(laravel::Error::msg("database table name must not be empty"));
    }

    let segments: Vec<&str> = trimmed.split('.').collect();
    if segments.len() > 2 {
        return Err(laravel::Error::msg(format!(
            "invalid database identifier path `{path}`: expected `table` or `schema.table`"
        )));
    }

    for segment in &segments {
        let mut chars = segment.chars();
        let Some(first) = chars.next() else {
            return Err(laravel::Error::msg(format!(
                "invalid database identifier path `{path}`: empty segment"
            )));
        };
        if !(first.is_ascii_alphabetic() || first == '_')
            || !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Err(laravel::Error::msg(format!(
                "invalid database identifier `{segment}`: only ASCII letters, digits, and `_` are allowed"
            )));
        }
    }

    Ok(trimmed.to_owned())
}

/// Returns the parameter placeholder syntax for `index` (1-based).
pub(crate) fn placeholder(dialect: Dialect, index: usize) -> String {
    match dialect {
        Dialect::Postgres => format!("${index}"),
        Dialect::Mssql => format!("@P{index}"),
        _ => "?".to_owned(),
    }
}

pub(crate) fn text_param(value: impl Into<String>) -> Result<Parameter, laravel::Error> {
    Parameter::new(DbType::Text, Value::Text(value.into()))
        .map_err(|err| laravel::Error::msg(format!("invalid text parameter: {err}")))
}

pub(crate) fn opt_text_param(value: Option<String>) -> Result<Parameter, laravel::Error> {
    match value {
        Some(v) => text_param(v),
        None => Parameter::new(DbType::Text, Value::Null(DbType::Text))
            .map_err(|err| laravel::Error::msg(format!("invalid null text parameter: {err}"))),
    }
}

pub(crate) fn i64_param(value: i64) -> Result<Parameter, laravel::Error> {
    Parameter::new(DbType::I64, Value::I64(value))
        .map_err(|err| laravel::Error::msg(format!("invalid i64 parameter: {err}")))
}

pub(crate) fn now_unix_secs() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// Converts `duration` into whole seconds using saturating ceiling rounding (e.g. `1.5s -> 2s`).
pub(crate) fn secs_i64(duration: Duration) -> i64 {
    let base = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    if duration.subsec_nanos() > 0 {
        base.saturating_add(1)
    } else {
        base
    }
}

/// Validates that `pool` reports one of the six SQL store dialects supported by session/cache/queue drivers.
pub(crate) fn require_sql_store_dialect(
    pool: &dyn Pool,
    label: &str,
) -> Result<Dialect, laravel::Error> {
    match pool.dialect() {
        Some(
            dialect @ (Dialect::Sqlite
            | Dialect::Postgres
            | Dialect::MySql
            | Dialect::MariaDb
            | Dialect::Mssql
            | Dialect::LibSql),
        ) => Ok(dialect),
        Some(other) => Err(laravel::Error::msg(format!(
            "neotales-dbapi {label} does not support dialect `{other}`"
        ))),
        None => Err(laravel::Error::msg(format!(
            "neotales-dbapi {label} requires a known SQL dialect"
        ))),
    }
}

/// Builds a [`TableRef`] from a validated `table` or `schema.table` identifier path.
pub(crate) fn table_ref(path: &str) -> Result<TableRef, DbError> {
    match path.split_once('.') {
        Some((schema, table)) => TableRef::with_schema(schema, table),
        None => TableRef::new(path),
    }
}

/// Checks whether `schema.name` exists in `INFORMATION_SCHEMA.TABLES` on MSSQL.
async fn mssql_table_exists(
    pool: &dyn Pool,
    schema: &str,
    name: &str,
    label: &str,
) -> laravel::Result<bool> {
    let check_sql = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES \
                     WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2";
    let params = [text_param(schema)?, text_param(name)?];
    match pool
        .fetch_one_async(check_sql, QueryOptions::new().bind_all(&params))
        .await
    {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NoRows => Ok(false),
        Err(err) => Err(laravel::Error::msg(format!(
            "{label} schema inspect failed: {err}"
        ))),
    }
}

/// Ensures a store table exists at runtime across all SQL dialects, obeying
/// `neotales-dbapi-mssql`'s single-statement DDL restriction on `execute_async`.
pub(crate) async fn ensure_ddl_table(
    pool: &dyn Pool,
    dialect: Dialect,
    table: &str,
    ddl_sql: &str,
    label: &str,
) -> laravel::Result<()> {
    if dialect == Dialect::Mssql {
        let (schema, name) = table.split_once('.').unwrap_or(("dbo", table));
        if mssql_table_exists(pool, schema, name, label).await? {
            return Ok(());
        }
        let create_sql = ddl_sql
            .find("CREATE TABLE")
            .map_or(ddl_sql, |idx| &ddl_sql[idx..]);
        if let Err(err) = pool.execute_async(create_sql, QueryOptions::new()).await {
            if mssql_table_exists(pool, schema, name, label)
                .await
                .unwrap_or(false)
            {
                return Ok(());
            }
            return Err(laravel::Error::msg(format!(
                "{label} schema init failed: {err}"
            )));
        }
        return Ok(());
    }

    pool.execute_async(ddl_sql, QueryOptions::new())
        .await
        .map_err(|err| laravel::Error::msg(format!("{label} schema init failed: {err}")))?;
    Ok(())
}
