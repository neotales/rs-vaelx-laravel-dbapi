//! `laravel::session::SessionStore` backed by `neotales-dbapi`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use laravel::session::{Identity, SessionStore, Write};
use neotales_dbapi::{Dialect, ErrorKind, Pool, QueryOptions};
use tokio::sync::OnceCell;

use crate::sql::{
    i64_param, now_unix_secs, opt_text_param, placeholder, require_sql_store_dialect, text_param,
    validate_identifier_path,
};

/// Laravel `SessionStore` storing encrypted/serialized sessions in a `neotales_dbapi::Pool`.
pub struct DbapiSessionStore {
    pool: Arc<dyn Pool>,
    dialect: Dialect,
    table: String,
    schema_ready: OnceCell<()>,
}

impl fmt::Debug for DbapiSessionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbapiSessionStore")
            .field("dialect", &self.dialect)
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

pub(crate) fn ddl_session(dialect: Dialect, table: &str) -> String {
    match dialect {
        Dialect::Mssql => format!(
            "IF OBJECT_ID('{table}', 'U') IS NULL CREATE TABLE {table} (\
             id NVARCHAR(255) NOT NULL PRIMARY KEY, \
             user_id NVARCHAR(255) NULL, \
             ip_address NVARCHAR(45) NULL, \
             user_agent NVARCHAR(500) NULL, \
             payload NVARCHAR(MAX) NOT NULL, \
             last_activity BIGINT NOT NULL)"
        ),
        Dialect::Postgres => {
            let table = if table.contains('.') {
                table.to_owned()
            } else {
                format!("public.{table}")
            };
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                 id VARCHAR(255) PRIMARY KEY, \
                 user_id VARCHAR(255) NULL, \
                 ip_address VARCHAR(45) NULL, \
                 user_agent TEXT NULL, \
                 payload TEXT NOT NULL, \
                 last_activity BIGINT NOT NULL)"
            )
        }
        _ => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             id VARCHAR(255) PRIMARY KEY, \
             user_id VARCHAR(255) NULL, \
             ip_address VARCHAR(45) NULL, \
             user_agent TEXT NULL, \
             payload TEXT NOT NULL, \
             last_activity BIGINT NOT NULL)"
        ),
    }
}

impl DbapiSessionStore {
    /// Creates a session store against `pool` using `table`.
    ///
    /// # Errors
    /// Fails when `table` is not a valid SQL identifier path (`table` or `schema.table`) or
    /// when `pool` reports an unknown or unsupported dialect.
    pub fn new(pool: Arc<dyn Pool>, table: impl AsRef<str>) -> laravel::Result<Self> {
        let dialect = require_sql_store_dialect(pool.as_ref(), "session store")?;
        let table = validate_identifier_path(table.as_ref())?;
        Ok(Self {
            pool,
            dialect,
            table,
            schema_ready: OnceCell::new(),
        })
    }

    async fn ensure_table(&self) -> laravel::Result<()> {
        self.schema_ready
            .get_or_try_init(|| async {
                let sql = ddl_session(self.dialect, &self.table);
                crate::sql::ensure_ddl_table(
                    self.pool.as_ref(),
                    self.dialect,
                    &self.table,
                    &sql,
                    "session",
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

    async fn write_existing(
        &self,
        id: &str,
        user_id: Option<String>,
        ip: Option<String>,
        ua: Option<String>,
        payload: String,
        now: i64,
    ) -> laravel::Result<u64> {
        let sql = format!(
            "UPDATE {table} SET user_id = {p1}, ip_address = {p2}, user_agent = {p3}, \
             payload = {p4}, last_activity = {p5} WHERE id = {p6}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
            p4 = self.p(4),
            p5 = self.p(5),
            p6 = self.p(6),
        );
        let params = [
            opt_text_param(user_id)?,
            opt_text_param(ip)?,
            opt_text_param(ua)?,
            text_param(payload)?,
            i64_param(now)?,
            text_param(id)?,
        ];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("session update failed: {err}")))
    }

    async fn write_new(
        &self,
        id: &str,
        user_id: Option<String>,
        ip: Option<String>,
        ua: Option<String>,
        payload: String,
        now: i64,
    ) -> laravel::Result<()> {
        let params = [
            text_param(id)?,
            opt_text_param(user_id)?,
            opt_text_param(ip)?,
            opt_text_param(ua)?,
            text_param(payload)?,
            i64_param(now)?,
        ];
        if self.dialect == Dialect::Mssql {
            return self.write_new_mssql(id, &params).await;
        }

        let sql = match self.dialect {
            Dialect::MySql | Dialect::MariaDb => format!(
                "INSERT INTO {table} (id, user_id, ip_address, user_agent, payload, last_activity) \
                 VALUES ({p1}, {p2}, {p3}, {p4}, {p5}, {p6}) \
                 ON DUPLICATE KEY UPDATE \
                 user_id = VALUES(user_id), ip_address = VALUES(ip_address), \
                 user_agent = VALUES(user_agent), payload = VALUES(payload), \
                 last_activity = VALUES(last_activity)",
                table = self.table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
                p4 = self.p(4),
                p5 = self.p(5),
                p6 = self.p(6),
            ),
            _ => format!(
                "INSERT INTO {table} (id, user_id, ip_address, user_agent, payload, last_activity) \
                 VALUES ({p1}, {p2}, {p3}, {p4}, {p5}, {p6}) \
                 ON CONFLICT (id) DO UPDATE SET \
                 user_id = excluded.user_id, ip_address = excluded.ip_address, \
                 user_agent = excluded.user_agent, payload = excluded.payload, \
                 last_activity = excluded.last_activity",
                table = self.table,
                p1 = self.p(1),
                p2 = self.p(2),
                p3 = self.p(3),
                p4 = self.p(4),
                p5 = self.p(5),
                p6 = self.p(6),
            ),
        };
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("session write failed: {err}")))?;
        Ok(())
    }

    async fn write_new_mssql(
        &self,
        id: &str,
        params: &[neotales_dbapi::Parameter],
    ) -> laravel::Result<()> {
        let mut conn = self
            .pool
            .acquire_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("session acquire failed: {err}")))?;
        let mut tx = conn
            .begin_async(neotales_dbapi::TxOptions::default())
            .await
            .map_err(|err| laravel::Error::msg(format!("session tx begin failed: {err}")))?;
        let id_p = text_param(id)?;
        let exists = tx
            .fetch_one_async(
                &format!(
                    "SELECT id FROM {} WITH (UPDLOCK, HOLDLOCK) WHERE id = @P1",
                    self.table
                ),
                QueryOptions::new().bind(id_p),
            )
            .await;
        match exists {
            Ok(_) => {
                let upd_params = [
                    params[1].clone(),
                    params[2].clone(),
                    params[3].clone(),
                    params[4].clone(),
                    params[5].clone(),
                    params[0].clone(),
                ];
                tx.execute_async(
                    &format!(
                        "UPDATE {} SET user_id = @P1, ip_address = @P2, user_agent = @P3, payload = @P4, last_activity = @P5 WHERE id = @P6",
                        self.table
                    ),
                    QueryOptions::new().bind_all(&upd_params),
                )
                .await
                .map_err(|err| laravel::Error::msg(format!("session update failed: {err}")))?;
            }
            Err(err) if err.kind() == ErrorKind::NoRows => {
                tx.execute_async(
                    &format!(
                        "INSERT INTO {} (id, user_id, ip_address, user_agent, payload, last_activity) VALUES (@P1, @P2, @P3, @P4, @P5, @P6)",
                        self.table
                    ),
                    QueryOptions::new().bind_all(params),
                )
                .await
                .map_err(|err| laravel::Error::msg(format!("session insert failed: {err}")))?;
            }
            Err(err) => {
                return Err(laravel::Error::msg(format!("session probe failed: {err}")));
            }
        }
        tx.commit_async()
            .await
            .map_err(|err| laravel::Error::msg(format!("session commit failed: {err}")))?;
        Ok(())
    }
}

fn user_id_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

impl SessionStore for DbapiSessionStore {
    async fn read(&self, id: &str, lifetime: Duration) -> laravel::Result<Option<String>> {
        self.ensure_table().await?;
        let sql = format!(
            "SELECT payload, last_activity FROM {} WHERE id = {}",
            self.table,
            self.p(1)
        );
        let params = [text_param(id)?];
        let row = match self
            .pool
            .fetch_one_async(&sql, QueryOptions::new().bind_all(&params))
            .await
        {
            Ok(row) => row,
            Err(err) if err.kind() == ErrorKind::NoRows => return Ok(None),
            Err(err) => return Err(laravel::Error::msg(format!("session read failed: {err}"))),
        };

        let payload: String = row
            .read("payload")
            .map_err(|err| laravel::Error::msg(format!("session payload decode failed: {err}")))?;
        let last_activity: i64 = row.read("last_activity").map_err(|err| {
            laravel::Error::msg(format!("session timestamp decode failed: {err}"))
        })?;

        let lifetime_secs = i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX);
        let cutoff = now_unix_secs().saturating_sub(lifetime_secs);
        if last_activity < cutoff {
            return Ok(None);
        }

        Ok(Some(payload))
    }

    async fn write(
        &self,
        id: &str,
        payload: String,
        _lifetime: Duration,
        identity: &Identity,
        write: Write,
    ) -> laravel::Result<()> {
        self.ensure_table().await?;
        let user_id = identity.user_id().map(user_id_string);
        let ip = identity.ip_address().map(|addr| addr.to_string());
        let ua = identity.user_agent().map(str::to_owned);
        let now = now_unix_secs();

        match write {
            Write::Existing => {
                // Only update an existing row so a destroyed session stays destroyed.
                self.write_existing(id, user_id, ip, ua, payload, now)
                    .await?;
            }
            Write::New => {
                self.write_new(id, user_id, ip, ua, payload, now).await?;
            }
        }

        Ok(())
    }

    async fn destroy(&self, id: &str) -> laravel::Result<()> {
        self.ensure_table().await?;
        let sql = format!("DELETE FROM {} WHERE id = {}", self.table, self.p(1));
        let params = [text_param(id)?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("session destroy failed: {err}")))?;
        Ok(())
    }

    async fn destroy_others(
        &self,
        user_id: &serde_json::Value,
        except: &str,
    ) -> laravel::Result<()> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {} WHERE user_id = {} AND id <> {}",
            self.table,
            self.p(1),
            self.p(2)
        );
        let params = [text_param(user_id_string(user_id))?, text_param(except)?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("session destroy_others failed: {err}")))?;
        Ok(())
    }

    async fn collect_garbage(&self, lifetime: Duration) -> laravel::Result<()> {
        self.ensure_table().await?;
        let lifetime_secs = i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX);
        let cutoff = now_unix_secs().saturating_sub(lifetime_secs);
        let sql = format!(
            "DELETE FROM {} WHERE last_activity < {}",
            self.table,
            self.p(1)
        );
        let params = [i64_param(cutoff)?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("session gc failed: {err}")))?;
        Ok(())
    }
}
