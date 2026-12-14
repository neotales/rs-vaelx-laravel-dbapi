//! `laravel::cache::Store` backed by `neotales-dbapi`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use laravel::cache::Store;
use neotales_dbapi::{Dialect, ErrorKind, Pool, QueryOptions, Transaction, TxOptions};
use tokio::sync::{Mutex, OnceCell};

use crate::sql::{
    i64_param, now_unix_secs, placeholder, require_sql_store_dialect, secs_i64, text_param,
    validate_identifier_path,
};

/// Laravel `cache::Store` storing JSON/integer entries and atomic updates in a `neotales_dbapi::Pool`.
pub struct DbapiCacheStore {
    pool: Arc<dyn Pool>,
    dialect: Dialect,
    table: String,
    locks_table: String,
    schema_ready: OnceCell<()>,
    // Serializes multi-statement read-modify-write transactions inside a single process
    // to prevent SQLite DEFERRED read-to-write upgrade contention under concurrent tasks.
    tx_lock: Mutex<()>,
}

impl fmt::Debug for DbapiCacheStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbapiCacheStore")
            .field("dialect", &self.dialect)
            .field("table", &self.table)
            .field("locks_table", &self.locks_table)
            .finish_non_exhaustive()
    }
}

pub(crate) fn ddl_cache_tables(
    dialect: Dialect,
    table: &str,
    locks_table: &str,
) -> (String, String) {
    let pg_table = if table.contains('.') {
        table.to_owned()
    } else {
        format!("public.{table}")
    };
    let pg_locks = if locks_table.contains('.') {
        locks_table.to_owned()
    } else {
        format!("public.{locks_table}")
    };
    let entries_sql = match dialect {
        Dialect::Mssql => format!(
            "IF OBJECT_ID('{table}', 'U') IS NULL CREATE TABLE {table} (\
             k NVARCHAR(255) NOT NULL PRIMARY KEY, \
             v NVARCHAR(MAX) NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
        Dialect::Postgres => format!(
            "CREATE TABLE IF NOT EXISTS {pg_table} (\
             k VARCHAR(255) PRIMARY KEY, \
             v TEXT NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
        _ => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             k VARCHAR(255) PRIMARY KEY, \
             v TEXT NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
    };
    let locks_sql = match dialect {
        Dialect::Mssql => format!(
            "IF OBJECT_ID('{locks_table}', 'U') IS NULL CREATE TABLE {locks_table} (\
             k NVARCHAR(255) NOT NULL PRIMARY KEY, \
             owner NVARCHAR(255) NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
        Dialect::Postgres => format!(
            "CREATE TABLE IF NOT EXISTS {pg_locks} (\
             k VARCHAR(255) PRIMARY KEY, \
             owner VARCHAR(255) NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
        _ => format!(
            "CREATE TABLE IF NOT EXISTS {locks_table} (\
             k VARCHAR(255) PRIMARY KEY, \
             owner VARCHAR(255) NOT NULL, \
             expiration BIGINT NOT NULL)"
        ),
    };
    (entries_sql, locks_sql)
}

impl DbapiCacheStore {
    /// Creates a cache store against `pool` using `table`.
    ///
    /// # Errors
    /// Fails when `table` is not a valid SQL identifier path (`table` or `schema.table`) or
    /// when `pool` reports an unknown or unsupported dialect.
    pub fn new(pool: Arc<dyn Pool>, table: impl AsRef<str>) -> laravel::Result<Self> {
        let dialect = require_sql_store_dialect(pool.as_ref(), "cache store")?;
        let table = validate_identifier_path(table.as_ref())?;
        let locks_table = format!("{table}_locks");
        Ok(Self {
            pool,
            dialect,
            table,
            locks_table,
            schema_ready: OnceCell::new(),
            tx_lock: Mutex::new(()),
        })
    }

    async fn ensure_table(&self) -> laravel::Result<()> {
        self.schema_ready
            .get_or_try_init(|| async {
                let (sql, locks_sql) =
                    ddl_cache_tables(self.dialect, &self.table, &self.locks_table);
                crate::sql::ensure_ddl_table(
                    self.pool.as_ref(),
                    self.dialect,
                    &self.table,
                    &sql,
                    "cache",
                )
                .await?;
                crate::sql::ensure_ddl_table(
                    self.pool.as_ref(),
                    self.dialect,
                    &self.locks_table,
                    &locks_sql,
                    "cache locks",
                )
                .await?;
                Ok(())
            })
            .await
            .copied()
    }

    fn p(&self, idx: usize) -> String {
        placeholder(self.dialect, idx)
    }

    fn expiry_from_ttl_at(now: i64, ttl: Duration) -> i64 {
        now.saturating_add(secs_i64(ttl))
    }

    fn expiry_from_ttl(ttl: Duration) -> i64 {
        Self::expiry_from_ttl_at(now_unix_secs(), ttl)
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_if_absent_or_expired(
        &self,
        table: &str,
        val_col: &str,
        key: &str,
        value: &str,
        now: i64,
        expiration: i64,
        label: &str,
    ) -> laravel::Result<bool> {
        match self.dialect {
            Dialect::Postgres | Dialect::Sqlite | Dialect::LibSql => {
                let table_qualifier = table.split('.').next_back().unwrap_or(table);
                let sql = format!(
                    "INSERT INTO {table} (k, {val_col}, expiration) VALUES ({p1}, {p2}, {p3}) \
                     ON CONFLICT (k) DO UPDATE \
                     SET {val_col} = excluded.{val_col}, expiration = excluded.expiration \
                     WHERE {table_qualifier}.expiration <= {p4}",
                    p1 = self.p(1),
                    p2 = self.p(2),
                    p3 = self.p(3),
                    p4 = self.p(4),
                );
                let params = [
                    text_param(key)?,
                    text_param(value)?,
                    i64_param(expiration)?,
                    i64_param(now)?,
                ];
                let affected = self
                    .pool
                    .execute_async(&sql, QueryOptions::new().bind_all(&params))
                    .await
                    .map_err(|err| laravel::Error::msg(format!("{label} failed: {err}")))?;
                Ok(affected > 0)
            }
            Dialect::MySql | Dialect::MariaDb => {
                let del_sql = format!(
                    "DELETE FROM {table} WHERE k = {p1} AND expiration <= {p2}",
                    p1 = self.p(1),
                    p2 = self.p(2),
                );
                let del_params = [text_param(key)?, i64_param(now)?];
                self.pool
                    .execute_async(&del_sql, QueryOptions::new().bind_all(&del_params))
                    .await
                    .map_err(|err| {
                        laravel::Error::msg(format!("{label} expired cleanup failed: {err}"))
                    })?;

                let ins_sql = format!(
                    "INSERT IGNORE INTO {table} (k, {val_col}, expiration) VALUES ({p1}, {p2}, {p3})",
                    p1 = self.p(1),
                    p2 = self.p(2),
                    p3 = self.p(3),
                );
                let ins_params = [text_param(key)?, text_param(value)?, i64_param(expiration)?];
                let affected = self
                    .pool
                    .execute_async(&ins_sql, QueryOptions::new().bind_all(&ins_params))
                    .await
                    .map_err(|err| laravel::Error::msg(format!("{label} insert failed: {err}")))?;
                Ok(affected > 0)
            }
            Dialect::Mssql => {
                self.insert_if_absent_or_expired_mssql(
                    table, val_col, key, value, now, expiration, label,
                )
                .await
            }
            other => Err(laravel::Error::msg(format!(
                "neotales-dbapi cache store does not support dialect `{other}`"
            ))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_if_absent_or_expired_mssql(
        &self,
        table: &str,
        val_col: &str,
        key: &str,
        value: &str,
        now: i64,
        expiration: i64,
        label: &str,
    ) -> laravel::Result<bool> {
        let _guard = self.tx_lock.lock().await;
        let mut session =
            self.pool.acquire_async().await.map_err(|err| {
                laravel::Error::msg(format!("{label} pool acquire failed: {err}"))
            })?;
        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("{label} tx begin failed: {err}")))?;
        let read_sql =
            format!("SELECT expiration FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE k = @P1");
        let key_param = [text_param(key)?];
        match tx
            .fetch_one_async(&read_sql, QueryOptions::new().bind_all(&key_param))
            .await
        {
            Ok(row) => {
                let exp: i64 = row.read("expiration").map_err(|err| {
                    laravel::Error::msg(format!("{label} expiration decode failed: {err}"))
                })?;
                if exp > now {
                    tx.rollback_async().await.ok();
                    return Ok(false);
                }
                let upd_sql = format!(
                    "UPDATE {table} SET {val_col} = @P1, expiration = @P2 \
                     WHERE k = @P3 AND expiration <= @P4"
                );
                let upd_params = [
                    text_param(value)?,
                    i64_param(expiration)?,
                    text_param(key)?,
                    i64_param(now)?,
                ];
                let updated = tx
                    .execute_async(&upd_sql, QueryOptions::new().bind_all(&upd_params))
                    .await
                    .map_err(|err| laravel::Error::msg(format!("{label} update failed: {err}")))?;
                if updated == 0 {
                    tx.rollback_async().await.ok();
                    return Ok(false);
                }
            }
            Err(err) if err.kind() == ErrorKind::NoRows => {
                let ins_sql = format!(
                    "INSERT INTO {table} (k, {val_col}, expiration) VALUES (@P1, @P2, @P3)"
                );
                let ins_params = [text_param(key)?, text_param(value)?, i64_param(expiration)?];
                if let Err(err) = tx
                    .execute_async(&ins_sql, QueryOptions::new().bind_all(&ins_params))
                    .await
                {
                    tx.rollback_async().await.ok();
                    return Err(laravel::Error::msg(format!("{label} insert failed: {err}")));
                }
            }
            Err(err) => {
                tx.rollback_async().await.ok();
                return Err(laravel::Error::msg(format!("{label} read failed: {err}")));
            }
        }
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("{label} commit failed: {err}")))?;
        Ok(true)
    }

    async fn upsert_in_tx(
        &self,
        tx: &mut dyn Transaction<'_>,
        key: &str,
        value: &str,
        expiration: i64,
    ) -> laravel::Result<()> {
        let params = [text_param(key)?, text_param(value)?, i64_param(expiration)?];
        let sql = match self.dialect {
            Dialect::MySql | Dialect::MariaDb => format!(
                "INSERT INTO {table} (k, v, expiration) VALUES ({p1}, {p2}, {p3}) \
                 ON DUPLICATE KEY UPDATE v = VALUES(v), expiration = VALUES(expiration)",
                table = self.table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
            ),
            Dialect::Mssql => {
                let update_sql = format!(
                    "UPDATE {table} SET v = {p1}, expiration = {p2} WHERE k = {p3}",
                    table = self.table,
                    p1 = self.p(1),
                    p2 = self.p(2),
                    p3 = self.p(3),
                );
                let upd_params = [text_param(value)?, i64_param(expiration)?, text_param(key)?];
                let updated = tx
                    .execute_async(&update_sql, QueryOptions::new().bind_all(&upd_params))
                    .await
                    .map_err(|err| {
                        laravel::Error::msg(format!("cache upsert update failed: {err}"))
                    })?;
                if updated > 0 {
                    return Ok(());
                }
                format!(
                    "INSERT INTO {table} (k, v, expiration) VALUES ({p1}, {p2}, {p3})",
                    table = self.table,
                    p1 = self.p(1),
                    p2 = self.p(2),
                    p3 = self.p(3),
                )
            }
            _ => format!(
                "INSERT INTO {table} (k, v, expiration) VALUES ({p1}, {p2}, {p3}) \
                 ON CONFLICT (k) DO UPDATE SET v = excluded.v, expiration = excluded.expiration",
                table = self.table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
            ),
        };
        tx.execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache write failed: {err}")))?;
        Ok(())
    }

    async fn read_in_tx(
        &self,
        tx: &mut dyn Transaction<'_>,
        key: &str,
    ) -> laravel::Result<Option<(String, i64)>> {
        let (table_hint, suffix) = match self.dialect {
            Dialect::Postgres | Dialect::MySql | Dialect::MariaDb => ("", " FOR UPDATE"),
            Dialect::Mssql => (" WITH (UPDLOCK, ROWLOCK)", ""),
            _ => ("", ""),
        };
        let sql = format!(
            "SELECT v, expiration FROM {}{table_hint} WHERE k = {}{suffix}",
            self.table,
            self.p(1)
        );
        let params = [text_param(key)?];
        let row = match tx
            .fetch_one_async(&sql, QueryOptions::new().bind_all(&params))
            .await
        {
            Ok(row) => row,
            Err(err) if err.kind() == ErrorKind::NoRows => return Ok(None),
            Err(err) => return Err(laravel::Error::msg(format!("cache read failed: {err}"))),
        };

        let val: String = row
            .read("v")
            .map_err(|err| laravel::Error::msg(format!("cache value decode failed: {err}")))?;
        let exp: i64 = row
            .read("expiration")
            .map_err(|err| laravel::Error::msg(format!("cache expiration decode failed: {err}")))?;
        Ok(Some((val, exp)))
    }
}

impl Store for DbapiCacheStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        self.ensure_table().await?;
        let sql = format!(
            "SELECT v, expiration FROM {} WHERE k = {}",
            self.table,
            self.p(1)
        );
        let params = [text_param(key)?];
        let row = match self
            .pool
            .fetch_one_async(&sql, QueryOptions::new().bind_all(&params))
            .await
        {
            Ok(row) => row,
            Err(err) if err.kind() == ErrorKind::NoRows => return Ok(None),
            Err(err) => return Err(laravel::Error::msg(format!("cache get failed: {err}"))),
        };
        let value: String = row
            .read("v")
            .map_err(|err| laravel::Error::msg(format!("cache value decode failed: {err}")))?;
        let expiration: i64 = row
            .read("expiration")
            .map_err(|err| laravel::Error::msg(format!("cache expiration decode failed: {err}")))?;
        if expiration <= now_unix_secs() {
            return Ok(None);
        }
        Ok(Some(value))
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        self.ensure_table().await?;
        let _guard = self.tx_lock.lock().await;
        let expiration = Self::expiry_from_ttl(ttl);
        let mut session = self
            .pool
            .acquire_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache pool acquire failed: {err}")))?;
        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("cache begin tx failed: {err}")))?;
        self.upsert_in_tx(&mut *tx, key, &value, expiration).await?;
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache put commit failed: {err}")))?;
        Ok(())
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let expiration = Self::expiry_from_ttl_at(now, ttl);
        self.insert_if_absent_or_expired(
            &self.table,
            "v",
            key,
            &value,
            now,
            expiration,
            "cache add",
        )
        .await
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        self.ensure_table().await?;
        let _guard = self.tx_lock.lock().await;
        let now = now_unix_secs();
        let mut session = self
            .pool
            .acquire_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache pool acquire failed: {err}")))?;
        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("cache begin tx failed: {err}")))?;
        let Some((raw, exp)) = self.read_in_tx(&mut *tx, key).await? else {
            tx.rollback_async().await.ok();
            return Ok(None);
        };
        if exp <= now {
            tx.rollback_async().await.ok();
            return Ok(None);
        }

        let current: i64 = raw.trim().parse().map_err(|_| {
            laravel::Error::msg(format!("cached value for `{key}` is not an integer"))
        })?;
        let next = current.checked_add(by).ok_or_else(|| {
            laravel::Error::msg(format!("incrementing cached key `{key}` overflowed i64"))
        })?;

        let sql = format!(
            "UPDATE {} SET v = {} WHERE k = {}",
            self.table,
            self.p(1),
            self.p(2)
        );
        let params = [text_param(next.to_string())?, text_param(key)?];
        tx.execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache increment failed: {err}")))?;
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache increment commit failed: {err}")))?;
        Ok(Some(next))
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let _guard = self.tx_lock.lock().await;
        let now = now_unix_secs();
        let mut session = self
            .pool
            .acquire_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache pool acquire failed: {err}")))?;
        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("cache begin tx failed: {err}")))?;
        let active = self
            .read_in_tx(&mut *tx, key)
            .await?
            .is_some_and(|(_, exp)| exp > now);
        let sql = format!("DELETE FROM {} WHERE k = {}", self.table, self.p(1));
        let params = [text_param(key)?];
        tx.execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache forget failed: {err}")))?;
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache forget commit failed: {err}")))?;
        Ok(active)
    }

    async fn flush(&self) -> laravel::Result<()> {
        self.ensure_table().await?;
        let sql = format!("DELETE FROM {}", self.table);
        self.pool
            .execute_async(&sql, QueryOptions::new())
            .await
            .map_err(|err| laravel::Error::msg(format!("cache flush failed: {err}")))?;
        Ok(())
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> laravel::Result<bool> {
        let Some(expected) = current else {
            return self.add(key, new, ttl).await;
        };
        self.ensure_table().await?;
        let now = now_unix_secs();
        let expiration = Self::expiry_from_ttl_at(now, ttl);
        let sql = format!(
            "UPDATE {table} SET v = {p1}, expiration = {p2} \
             WHERE k = {p3} AND v = {p4} AND expiration > {p5}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
            p4 = self.p(4),
            p5 = self.p(5),
        );
        let params = [
            text_param(&new)?,
            i64_param(expiration)?,
            text_param(key)?,
            text_param(expected)?,
            i64_param(now)?,
        ];
        let affected = self
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache cas update failed: {err}")))?;
        if affected > 0 {
            return Ok(true);
        }
        if matches!(self.dialect, Dialect::MySql | Dialect::MariaDb) && new == expected {
            let check_sql = format!(
                "SELECT v, expiration FROM {table} WHERE k = {p1}",
                table = self.table,
                p1 = self.p(1),
            );
            let check_params = [text_param(key)?];
            if let Some(row) = self
                .pool
                .fetch_all_async(&check_sql, QueryOptions::new().bind_all(&check_params))
                .await
                .map_err(|err| laravel::Error::msg(format!("cache cas confirm failed: {err}")))?
                .into_iter()
                .next()
            {
                let val: String = row.read("v").map_err(|err| {
                    laravel::Error::msg(format!("cache value decode failed: {err}"))
                })?;
                let exp: i64 = row.read("expiration").map_err(|err| {
                    laravel::Error::msg(format!("cache expiration decode failed: {err}"))
                })?;
                if val == new && exp == expiration && exp > now {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn prune(&self) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let cutoff = now_unix_secs();
        let params = [i64_param(cutoff)?];
        let entries_sql = format!(
            "DELETE FROM {} WHERE expiration <= {}",
            self.table,
            self.p(1)
        );
        self.pool
            .execute_async(&entries_sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache prune failed: {err}")))?;
        let locks_sql = format!(
            "DELETE FROM {} WHERE expiration <= {}",
            self.locks_table,
            self.p(1)
        );
        self.pool
            .execute_async(&locks_sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache locks prune failed: {err}")))?;
        Ok(true)
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let expiration = Self::expiry_from_ttl_at(now, ttl);
        self.insert_if_absent_or_expired(
            &self.locks_table,
            "owner",
            name,
            owner,
            now,
            expiration,
            "cache lock acquire",
        )
        .await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let sql = format!(
            "DELETE FROM {table} WHERE k = {p1} AND owner = {p2} AND expiration > {p3}",
            table = self.locks_table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
        );
        let params = [text_param(name)?, text_param(owner)?, i64_param(now)?];
        let affected = self
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock release failed: {err}")))?;
        Ok(affected > 0)
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {table} WHERE k = {p1}",
            table = self.locks_table,
            p1 = self.p(1),
        );
        let params = [text_param(name)?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock force release: {err}")))?;
        Ok(())
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let expiration = Self::expiry_from_ttl_at(now, ttl);
        let sql = format!(
            "UPDATE {table} SET expiration = {p1} WHERE k = {p2} AND owner = {p3} AND expiration > {p4}",
            table = self.locks_table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
            p4 = self.p(4),
        );
        let params = [
            i64_param(expiration)?,
            text_param(name)?,
            text_param(owner)?,
            i64_param(now)?,
        ];
        let affected = self
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock refresh failed: {err}")))?;
        if affected > 0 {
            return Ok(true);
        }
        if matches!(self.dialect, Dialect::MySql | Dialect::MariaDb) && expiration > now {
            let check_sql = format!(
                "SELECT owner, expiration FROM {table} WHERE k = {p1}",
                table = self.locks_table,
                p1 = self.p(1),
            );
            let check_params = [text_param(name)?];
            if let Some(row) = self
                .pool
                .fetch_all_async(&check_sql, QueryOptions::new().bind_all(&check_params))
                .await
                .map_err(|err| {
                    laravel::Error::msg(format!("cache lock refresh confirm failed: {err}"))
                })?
                .into_iter()
                .next()
            {
                let row_owner: String = row.read("owner").map_err(|err| {
                    laravel::Error::msg(format!("cache lock owner decode: {err}"))
                })?;
                let row_exp: i64 = row
                    .read("expiration")
                    .map_err(|err| laravel::Error::msg(format!("cache lock exp decode: {err}")))?;
                if row_owner == owner && row_exp == expiration && row_exp > now {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let sql = format!(
            "SELECT owner, expiration FROM {table} WHERE k = {p1}",
            table = self.locks_table,
            p1 = self.p(1),
        );
        let params = [text_param(name)?];
        let Some(row) = self
            .pool
            .fetch_all_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock owner query: {err}")))?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let exp: i64 = row
            .read("expiration")
            .map_err(|err| laravel::Error::msg(format!("cache lock exp decode: {err}")))?;
        if exp <= now {
            return Ok(None);
        }
        let owner: String = row
            .read("owner")
            .map_err(|err| laravel::Error::msg(format!("cache lock owner decode: {err}")))?;
        Ok(Some(owner))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use laravel::cache::Store as _;
    use neotales_dbapi::{
        Capabilities, DbError, DbFuture, Dialect, ErrorKind, Pool, QueryOptions, Row, Session,
        Value,
    };

    use super::DbapiCacheStore;

    #[derive(Clone, Copy)]
    enum ConfirmMode {
        MatchSameSecond,
        DifferentOwner,
        AlreadyExpired,
    }

    struct MockMysqlRefreshPool {
        mode: Mutex<ConfirmMode>,
        last_update: Mutex<Option<(i64, i64)>>,
    }

    impl Pool for MockMysqlRefreshPool {
        fn capabilities(&self) -> Capabilities {
            Capabilities::new()
        }

        fn dialect(&self) -> Option<Dialect> {
            Some(Dialect::MySql)
        }

        fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
            Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
        }

        fn execute_async<'a>(&'a self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
            Box::pin(async move {
                if sql.starts_with("UPDATE ")
                    && let (Some(Value::I64(exp)), Some(Value::I64(now))) = (
                        options
                            .parameters
                            .first()
                            .map(neotales_dbapi::Parameter::value),
                        options
                            .parameters
                            .get(3)
                            .map(neotales_dbapi::Parameter::value),
                    )
                {
                    *self.last_update.lock().expect("lock") = Some((*exp, *now));
                }
                Ok(0)
            })
        }

        fn fetch_all_async<'a>(
            &'a self,
            _sql: &'a str,
            _options: QueryOptions,
        ) -> DbFuture<'a, Vec<Row>> {
            Box::pin(async move {
                let (exp, now) = self
                    .last_update
                    .lock()
                    .expect("lock")
                    .expect("update captured before confirm select");
                let mode = *self.mode.lock().expect("mode");
                let (owner, row_exp) = match mode {
                    ConfirmMode::MatchSameSecond => ("worker-a", exp),
                    ConfirmMode::DifferentOwner => ("worker-b", exp),
                    ConfirmMode::AlreadyExpired => ("worker-a", now - 1),
                };
                let row = Row::new(vec![
                    ("owner".to_owned(), Value::Text(owner.to_owned())),
                    ("expiration".to_owned(), Value::I64(row_exp)),
                ])?;
                Ok(vec![row])
            })
        }
    }

    #[test]
    fn expiry_from_ttl_at_rounds_fractional_seconds_up_and_saturates() {
        assert_eq!(
            DbapiCacheStore::expiry_from_ttl_at(1_000, Duration::ZERO),
            1_000
        );
        assert_eq!(
            DbapiCacheStore::expiry_from_ttl_at(1_000, Duration::from_millis(1)),
            1_001
        );
        assert_eq!(
            DbapiCacheStore::expiry_from_ttl_at(1_000, Duration::from_millis(1_500)),
            1_002
        );
        assert_eq!(
            DbapiCacheStore::expiry_from_ttl_at(1_000, Duration::MAX),
            i64::MAX
        );
    }

    #[tokio::test]
    async fn mysql_refresh_lock_confirms_same_second_noop_and_rejects_mismatch_or_expired() {
        let pool = Arc::new(MockMysqlRefreshPool {
            mode: Mutex::new(ConfirmMode::MatchSameSecond),
            last_update: Mutex::new(None),
        });
        let store = DbapiCacheStore::new(pool.clone(), "cache").expect("mysql mock cache");

        assert!(
            store
                .refresh_lock("job-lock", "worker-a", Duration::from_secs(5))
                .await
                .expect("same owner + matching exp confirms true")
        );

        *pool.mode.lock().expect("mode") = ConfirmMode::DifferentOwner;
        assert!(
            !store
                .refresh_lock("job-lock", "worker-a", Duration::from_secs(5))
                .await
                .expect("different owner returns false")
        );

        *pool.mode.lock().expect("mode") = ConfirmMode::AlreadyExpired;
        assert!(
            !store
                .refresh_lock("job-lock", "worker-a", Duration::from_secs(5))
                .await
                .expect("already expired lock returns false")
        );
    }
}
