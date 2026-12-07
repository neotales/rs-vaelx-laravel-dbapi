//! Dialect-aware SQL helpers and identifier validation.

use neotales_dbapi::{DbType, Dialect, ErrorKind, Parameter, Pool, QueryOptions, Value};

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
