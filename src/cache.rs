//! `laravel::cache::Store` backed by `neotales-dbapi`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use laravel::cache::Store;
use neotales_dbapi::{Dialect, ErrorKind, Pool, QueryOptions, Transaction, TxOptions};
use tokio::sync::{Mutex, OnceCell};

use crate::sql::{i64_param, now_unix_secs, placeholder, text_param, validate_identifier_path};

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
    /// Fails when `table` is not a valid SQL identifier path (`table` or `schema.table`).
    pub fn new(pool: Arc<dyn Pool>, table: impl AsRef<str>) -> laravel::Result<Self> {
        let table = validate_identifier_path(table.as_ref())?;
        let locks_table = format!("{table}_locks");
        let dialect = pool.dialect().unwrap_or(Dialect::Sqlite);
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

    fn expiry_from_ttl(ttl: Duration) -> i64 {
        let secs = i64::try_from(ttl.as_secs())
            .unwrap_or(i64::MAX)
            .max(i64::from(ttl.subsec_nanos() > 0));
        now_unix_secs().saturating_add(secs)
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
        let _guard = self.tx_lock.lock().await;
        let now = now_unix_secs();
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
        if let Some((_, exp)) = self.read_in_tx(&mut *tx, key).await?
            && exp > now
        {
            tx.rollback_async().await.ok();
            return Ok(false);
        }
        self.upsert_in_tx(&mut *tx, key, &value, expiration).await?;
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache add commit failed: {err}")))?;
        Ok(true)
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
        self.ensure_table().await?;
        let _guard = self.tx_lock.lock().await;
        let now = now_unix_secs();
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

        let existing = self
            .read_in_tx(&mut *tx, key)
            .await?
            .filter(|(_, exp)| *exp > now)
            .map(|(v, _)| v);
        if existing.as_deref() != current {
            tx.rollback_async().await.ok();
            return Ok(false);
        }

        self.upsert_in_tx(&mut *tx, key, &new, expiration).await?;
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache cas commit failed: {err}")))?;
        Ok(true)
    }

    async fn prune(&self) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {} WHERE expiration <= {}",
            self.table,
            self.p(1)
        );
        let params = [i64_param(now_unix_secs())?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache prune failed: {err}")))?;
        Ok(true)
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let _guard = self.tx_lock.lock().await;
        let now = now_unix_secs();
        let expiration = Self::expiry_from_ttl(ttl);
        let mut session = self
            .pool
            .acquire_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock pool failed: {err}")))?;
        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock tx failed: {err}")))?;

        let read_sql = format!(
            "SELECT owner, expiration FROM {} WHERE k = {}",
            self.locks_table,
            self.p(1)
        );
        let key_param = [text_param(name)?];
        let row = tx
            .fetch_all_async(&read_sql, QueryOptions::new().bind_all(&key_param))
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock read failed: {err}")))?
            .into_iter()
            .next();

        if let Some(existing) = row {
            let exp: i64 = existing
                .read("expiration")
                .map_err(|err| laravel::Error::msg(format!("cache lock exp decode: {err}")))?;
            if exp > now {
                tx.rollback_async().await.ok();
                return Ok(false);
            }
            let upd_sql = format!(
                "UPDATE {table} SET owner = {p1}, expiration = {p2} WHERE k = {p3}",
                table = self.locks_table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
            );
            let params = [
                text_param(owner)?,
                i64_param(expiration)?,
                text_param(name)?,
            ];
            tx.execute_async(&upd_sql, QueryOptions::new().bind_all(&params))
                .await
                .map_err(|err| laravel::Error::msg(format!("cache lock update failed: {err}")))?;
        } else {
            let ins_sql = format!(
                "INSERT INTO {table} (k, owner, expiration) VALUES ({p1}, {p2}, {p3})",
                table = self.locks_table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
            );
            let params = [
                text_param(name)?,
                text_param(owner)?,
                i64_param(expiration)?,
            ];
            tx.execute_async(&ins_sql, QueryOptions::new().bind_all(&params))
                .await
                .map_err(|err| laravel::Error::msg(format!("cache lock insert failed: {err}")))?;
        }

        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("cache lock commit failed: {err}")))?;
        Ok(true)
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {table} WHERE k = {p1} AND owner = {p2}",
            table = self.locks_table,
            p1 = self.p(1),
            p2 = self.p(2),
        );
        let params = [text_param(name)?, text_param(owner)?];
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
        let expiration = Self::expiry_from_ttl(ttl);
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
        Ok(affected > 0)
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
