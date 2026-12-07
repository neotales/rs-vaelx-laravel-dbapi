//! `neotales-dbapi`-backed queue driver (`jobs` and `failed_jobs` tables) without `sqlx`.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use laravel::queue::{Driver, Failed, LEASE, QueueSizes, Reservation, ReservedJob};
use neotales_dbapi::{DbType, Dialect, Parameter, Pool, QueryOptions, Row, Value};
use tokio::sync::OnceCell;

use crate::sql::{i64_param, now_unix_secs, placeholder, text_param, validate_identifier_path};

const BULK_ROWS: usize = 500;
const CANDIDATES: usize = 5;

fn i64_opt_param(value: Option<i64>) -> Result<Parameter, laravel::Error> {
    match value {
        Some(v) => i64_param(v),
        None => Parameter::new(DbType::I64, Value::Null(DbType::I64))
            .map_err(|err| laravel::Error::msg(format!("invalid null i64 parameter: {err}"))),
    }
}

fn secs_i64(duration: Duration) -> i64 {
    let base = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    if duration.subsec_nanos() > 0 {
        base.saturating_add(1)
    } else {
        base
    }
}

fn read_i64(row: &Row, col: &str) -> Result<i64, laravel::Error> {
    row.read::<i64>(col)
        .map_err(|err| laravel::Error::msg(format!("queue `{col}` decode failed: {err}")))
}

pub(crate) fn ddl_jobs(dialect: Dialect, table: &str) -> String {
    match dialect {
        Dialect::Postgres => {
            let table = if table.contains('.') {
                table.to_owned()
            } else {
                format!("public.{table}")
            };
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                 id BIGSERIAL PRIMARY KEY, \
                 queue TEXT NOT NULL, \
                 payload TEXT NOT NULL, \
                 attempts INTEGER NOT NULL DEFAULT 0, \
                 reserved_at BIGINT NULL, \
                 available_at BIGINT NOT NULL, \
                 created_at BIGINT NOT NULL)"
            )
        }
        Dialect::MySql | Dialect::MariaDb => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             id BIGINT AUTO_INCREMENT PRIMARY KEY, \
             queue VARCHAR(255) NOT NULL, \
             payload LONGTEXT NOT NULL, \
             attempts INT NOT NULL DEFAULT 0, \
             reserved_at BIGINT NULL, \
             available_at BIGINT NOT NULL, \
             created_at BIGINT NOT NULL)"
        ),
        Dialect::Mssql => format!(
            "IF OBJECT_ID('{table}', 'U') IS NULL \
             CREATE TABLE {table} (\
             id BIGINT IDENTITY(1,1) PRIMARY KEY, \
             queue NVARCHAR(255) NOT NULL, \
             payload NVARCHAR(MAX) NOT NULL, \
             attempts INT NOT NULL DEFAULT 0, \
             reserved_at BIGINT NULL, \
             available_at BIGINT NOT NULL, \
             created_at BIGINT NOT NULL)"
        ),
        _ => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             id INTEGER PRIMARY KEY AUTOINCREMENT, \
             queue TEXT NOT NULL, \
             payload TEXT NOT NULL, \
             attempts INTEGER NOT NULL DEFAULT 0, \
             reserved_at INTEGER NULL, \
             available_at INTEGER NOT NULL, \
             created_at INTEGER NOT NULL)"
        ),
    }
}

pub(crate) fn ddl_failed_jobs(dialect: Dialect, table: &str) -> String {
    match dialect {
        Dialect::Postgres => {
            let table = if table.contains('.') {
                table.to_owned()
            } else {
                format!("public.{table}")
            };
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                 id BIGSERIAL PRIMARY KEY, \
                 job_id TEXT NOT NULL UNIQUE, \
                 connection TEXT NOT NULL, \
                 queue TEXT NOT NULL, \
                 payload TEXT NOT NULL, \
                 error TEXT NOT NULL, \
                 failed_at BIGINT NOT NULL)"
            )
        }
        Dialect::MySql | Dialect::MariaDb => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             id BIGINT AUTO_INCREMENT PRIMARY KEY, \
             job_id VARCHAR(255) NOT NULL UNIQUE, \
             connection VARCHAR(255) NOT NULL, \
             queue VARCHAR(255) NOT NULL, \
             payload LONGTEXT NOT NULL, \
             error LONGTEXT NOT NULL, \
             failed_at BIGINT NOT NULL)"
        ),
        Dialect::Mssql => format!(
            "IF OBJECT_ID('{table}', 'U') IS NULL \
             CREATE TABLE {table} (\
             id BIGINT IDENTITY(1,1) PRIMARY KEY, \
             job_id NVARCHAR(255) NOT NULL UNIQUE, \
             connection NVARCHAR(255) NOT NULL, \
             queue NVARCHAR(255) NOT NULL, \
             payload NVARCHAR(MAX) NOT NULL, \
             error NVARCHAR(MAX) NOT NULL, \
             failed_at BIGINT NOT NULL)"
        ),
        _ => format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             id INTEGER PRIMARY KEY AUTOINCREMENT, \
             job_id TEXT NOT NULL UNIQUE, \
             connection TEXT NOT NULL, \
             queue TEXT NOT NULL, \
             payload TEXT NOT NULL, \
             error TEXT NOT NULL, \
             failed_at INTEGER NOT NULL)"
        ),
    }
}

/// One persisted record in the `failed_jobs` table managed by [`DbapiFailedJobs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedJobRecord {
    /// Application job identifier extracted from the JSON payload (or fallback synthetic ID).
    pub job_id: String,
    /// Queue connection name.
    pub connection: String,
    /// Queue name.
    pub queue: String,
    /// Serialized Laravel job payload JSON.
    pub payload: String,
    /// Error display text recorded when the job failed permanently.
    pub error: String,
    /// Unix epoch timestamp in seconds when the failure was recorded.
    pub failed_at: i64,
}

/// Failed-job store over [`neotales_dbapi`] matching `DbapiQueueDriver`.
#[derive(Clone)]
pub struct DbapiFailedJobs {
    pool: Arc<dyn Pool>,
    dialect: Dialect,
    table: String,
    schema_ready: Arc<OnceCell<()>>,
}

impl std::fmt::Debug for DbapiFailedJobs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbapiFailedJobs")
            .field("dialect", &self.dialect)
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl DbapiFailedJobs {
    /// Creates a failed-job store backed by `pool` targeting `table`.
    ///
    /// # Errors
    ///
    /// Returns an error if `table` is not a valid SQL identifier or the pool has no fixed dialect.
    pub fn new(pool: Arc<dyn Pool>, table: impl AsRef<str>) -> laravel::Result<Self> {
        let dialect = pool.dialect().ok_or_else(|| {
            laravel::Error::msg("neotales-dbapi failed-jobs store requires a known dialect")
        })?;
        let table = validate_identifier_path(table.as_ref())?;
        Ok(Self {
            pool,
            dialect,
            table,
            schema_ready: Arc::new(OnceCell::new()),
        })
    }

    async fn ensure_table(&self) -> laravel::Result<()> {
        self.schema_ready
            .get_or_try_init(|| async {
                let sql = ddl_failed_jobs(self.dialect, &self.table);
                crate::sql::ensure_ddl_table(
                    self.pool.as_ref(),
                    self.dialect,
                    &self.table,
                    &sql,
                    "failed_jobs",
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

    /// Inserts or replaces a failed job record by `job_id`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database write fails.
    pub async fn record(&self, job: &FailedJobRecord) -> laravel::Result<()> {
        self.ensure_table().await?;
        let delete_sql = format!(
            "DELETE FROM {table} WHERE job_id = {p1}",
            table = self.table,
            p1 = self.p(1)
        );
        let del_params = [text_param(&job.job_id)?];
        self.pool
            .execute_async(&delete_sql, QueryOptions::new().bind_all(&del_params))
            .await
            .map_err(|err| laravel::Error::msg(format!("failed_jobs cleanup failed: {err}")))?;

        let insert_sql = format!(
            "INSERT INTO {table} (job_id, connection, queue, payload, error, failed_at) \
             VALUES ({p1}, {p2}, {p3}, {p4}, {p5}, {p6})",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
            p4 = self.p(4),
            p5 = self.p(5),
            p6 = self.p(6),
        );
        let params = [
            text_param(&job.job_id)?,
            text_param(&job.connection)?,
            text_param(&job.queue)?,
            text_param(&job.payload)?,
            text_param(&job.error)?,
            i64_param(job.failed_at)?,
        ];
        self.pool
            .execute_async(&insert_sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("failed_jobs insert failed: {err}")))?;
        Ok(())
    }

    /// Lists all recorded failed jobs, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the query or row decoding fails.
    pub async fn all(&self) -> laravel::Result<Vec<FailedJobRecord>> {
        self.ensure_table().await?;
        let sql = format!(
            "SELECT job_id, connection, queue, payload, error, failed_at \
             FROM {table} ORDER BY id DESC",
            table = self.table
        );
        let rows = self
            .pool
            .fetch_all_async(&sql, QueryOptions::new())
            .await
            .map_err(|err| laravel::Error::msg(format!("failed_jobs select failed: {err}")))?;

        rows.iter().map(decode_failed_row).collect()
    }

    /// Counts recorded failed jobs.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    pub async fn count(&self) -> laravel::Result<u64> {
        self.ensure_table().await?;
        let sql = format!("SELECT COUNT(*) FROM {table}", table = self.table);
        scalar_u64(&self.pool, &sql, &[]).await
    }

    /// Deletes a single failed job record by `job_id`.
    ///
    /// # Errors
    ///
    /// Returns an error if the delete fails.
    pub async fn forget(&self, job_id: &str) -> laravel::Result<bool> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {table} WHERE job_id = {p1}",
            table = self.table,
            p1 = self.p(1)
        );
        let params = [text_param(job_id)?];
        let affected = self
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("failed_jobs forget failed: {err}")))?;
        Ok(affected > 0)
    }

    /// Deletes failed job records older than `before_unix_secs`, or all records when `None`.
    ///
    /// # Errors
    ///
    /// Returns an error if the delete fails.
    pub async fn flush(&self, before_unix_secs: Option<i64>) -> laravel::Result<u64> {
        self.ensure_table().await?;
        if let Some(cutoff) = before_unix_secs {
            let sql = format!(
                "DELETE FROM {table} WHERE failed_at < {p1}",
                table = self.table,
                p1 = self.p(1)
            );
            let params = [i64_param(cutoff)?];
            self.pool
                .execute_async(&sql, QueryOptions::new().bind_all(&params))
                .await
                .map_err(|err| laravel::Error::msg(format!("failed_jobs flush failed: {err}")))
        } else {
            let sql = format!("DELETE FROM {table}", table = self.table);
            self.pool
                .execute_async(&sql, QueryOptions::new())
                .await
                .map_err(|err| laravel::Error::msg(format!("failed_jobs flush failed: {err}")))
        }
    }
}

fn decode_failed_row(row: &Row) -> laravel::Result<FailedJobRecord> {
    let map = |col: &str| {
        row.read::<String>(col)
            .map_err(|err| laravel::Error::msg(format!("failed_jobs `{col}` decode failed: {err}")))
    };
    Ok(FailedJobRecord {
        job_id: map("job_id")?,
        connection: map("connection")?,
        queue: map("queue")?,
        payload: map("payload")?,
        error: map("error")?,
        failed_at: read_i64(row, "failed_at")?,
    })
}

/// Laravel queue [`Driver`] backed by [`neotales_dbapi`].
#[derive(Clone)]
pub struct DbapiQueueDriver {
    pool: Arc<dyn Pool>,
    dialect: Dialect,
    connection_name: String,
    table: String,
    failed: Option<DbapiFailedJobs>,
    schema_ready: Arc<OnceCell<()>>,
}

impl std::fmt::Debug for DbapiQueueDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbapiQueueDriver")
            .field("dialect", &self.dialect)
            .field("connection_name", &self.connection_name)
            .field("table", &self.table)
            .field("has_failed_store", &self.failed.is_some())
            .finish_non_exhaustive()
    }
}

impl DbapiQueueDriver {
    /// Creates a queue driver backed by `pool` using `table`.
    ///
    /// # Errors
    ///
    /// Returns an error if `table` is not a valid SQL identifier or `pool` has no known dialect.
    pub fn new(
        pool: Arc<dyn Pool>,
        connection_name: impl Into<String>,
        table: impl AsRef<str>,
    ) -> laravel::Result<Self> {
        let dialect = pool.dialect().ok_or_else(|| {
            laravel::Error::msg("neotales-dbapi queue driver requires a known SQL dialect")
        })?;
        let table = validate_identifier_path(table.as_ref())?;
        Ok(Self {
            pool,
            dialect,
            connection_name: connection_name.into(),
            table,
            failed: None,
            schema_ready: Arc::new(OnceCell::new()),
        })
    }

    /// Attaches a [`DbapiFailedJobs`] store so [`ReservedJob::fail`] persists permanently failed jobs.
    #[must_use]
    pub fn with_failed_jobs(mut self, failed: DbapiFailedJobs) -> Self {
        self.failed = Some(failed);
        self
    }

    /// Returns the attached failed-job store, if configured.
    #[must_use]
    pub const fn failed_jobs(&self) -> Option<&DbapiFailedJobs> {
        self.failed.as_ref()
    }

    async fn ensure_table(&self) -> laravel::Result<()> {
        self.schema_ready
            .get_or_try_init(|| async {
                let sql = ddl_jobs(self.dialect, &self.table);
                crate::sql::ensure_ddl_table(
                    self.pool.as_ref(),
                    self.dialect,
                    &self.table,
                    &sql,
                    "queue",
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

    fn insert_sql(&self) -> String {
        format!(
            "INSERT INTO {table} (queue, payload, attempts, reserved_at, available_at, created_at) \
             VALUES ({p1}, {p2}, {p3}, {p4}, {p5}, {p6})",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
            p4 = self.p(4),
            p5 = self.p(5),
            p6 = self.p(6),
        )
    }

    fn available_sql(p_now: &str, p_lease: &str) -> String {
        format!("((reserved_at IS NULL AND available_at <= {p_now}) OR reserved_at <= {p_lease})")
    }

    async fn reserve_from_queue(&self, queue: &str) -> laravel::Result<Option<DbapiReservedJob>> {
        loop {
            let now = now_unix_secs();
            let lease_cutoff = now.saturating_sub(secs_i64(LEASE));
            let sql = self.candidates_sql();
            let params = [
                text_param(queue)?,
                i64_param(now)?,
                i64_param(lease_cutoff)?,
            ];
            let rows = self
                .pool
                .fetch_all_async(&sql, QueryOptions::new().bind_all(&params))
                .await
                .map_err(|err| laravel::Error::msg(format!("queue reserve query failed: {err}")))?;
            if rows.is_empty() {
                return Ok(None);
            }

            for row in rows {
                let id = read_i64(&row, "id")?;
                let attempts = read_i64(&row, "attempts")?;
                if let Some(job) = self.claim(id, attempts, now, lease_cutoff).await? {
                    return Ok(Some(job));
                }
            }
        }
    }

    fn candidates_sql(&self) -> String {
        let avail = Self::available_sql(&self.p(2), &self.p(3));
        if self.dialect == Dialect::Mssql {
            format!(
                "SELECT TOP {CANDIDATES} id, attempts FROM {table} \
                 WHERE queue = {p1} AND {avail} ORDER BY id ASC",
                table = self.table,
                p1 = self.p(1),
            )
        } else {
            format!(
                "SELECT id, attempts FROM {table} \
                 WHERE queue = {p1} AND {avail} ORDER BY id ASC LIMIT {CANDIDATES}",
                table = self.table,
                p1 = self.p(1),
            )
        }
    }

    async fn claim(
        &self,
        id: i64,
        attempts: i64,
        now: i64,
        lease_cutoff: i64,
    ) -> laravel::Result<Option<DbapiReservedJob>> {
        let avail = Self::available_sql(&self.p(4), &self.p(5));
        let update_sql = format!(
            "UPDATE {table} SET attempts = attempts + 1, reserved_at = {p1} \
             WHERE id = {p2} AND attempts = {p3} AND {avail}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
            p3 = self.p(3),
        );
        let update_params = [
            i64_param(now)?,
            i64_param(id)?,
            i64_param(attempts)?,
            i64_param(now)?,
            i64_param(lease_cutoff)?,
        ];
        let claimed = self
            .pool
            .execute_async(&update_sql, QueryOptions::new().bind_all(&update_params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue claim update failed: {err}")))?;
        if claimed == 0 {
            return Ok(None);
        }

        let next_attempts = attempts.saturating_add(1);
        let select_sql = format!(
            "SELECT queue, payload FROM {table} WHERE id = {p1} AND attempts = {p2}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
        );
        let select_params = [i64_param(id)?, i64_param(next_attempts)?];
        let Some(row) = self
            .pool
            .fetch_all_async(&select_sql, QueryOptions::new().bind_all(&select_params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue payload fetch failed: {err}")))?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };

        let queue: String = row
            .read("queue")
            .map_err(|err| laravel::Error::msg(format!("queue name decode failed: {err}")))?;
        let payload: String = row
            .read("payload")
            .map_err(|err| laravel::Error::msg(format!("queue payload decode failed: {err}")))?;

        Ok(Some(DbapiReservedJob {
            driver: self.clone(),
            id,
            queue,
            payload,
            attempts: u32::try_from(next_attempts).unwrap_or(u32::MAX),
        }))
    }
}

impl Driver for DbapiQueueDriver {
    type Job = DbapiReservedJob;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let available_at = now.saturating_add(secs_i64(delay));
        let sql = self.insert_sql();
        let params = [
            text_param(queue)?,
            text_param(payload)?,
            i64_param(0)?,
            i64_opt_param(None)?,
            i64_param(available_at)?,
            i64_param(now)?,
        ];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue push failed: {err}")))?;
        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<Self::Job>> {
        self.ensure_table().await?;
        for queue in queues {
            if let Some(job) = self.reserve_from_queue(queue).await? {
                return Ok(Some(job));
            }
        }
        Ok(None)
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        self.ensure_table().await?;
        let sql = format!(
            "DELETE FROM {table} WHERE queue = {p1}",
            table = self.table,
            p1 = self.p(1)
        );
        let params = [text_param(queue)?];
        self.pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue clear failed: {err}")))
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        self.ensure_table().await?;
        if payloads.is_empty() {
            return Ok(());
        }
        let now = now_unix_secs();
        for chunk in payloads.chunks(BULK_ROWS) {
            let mut sql = format!(
                "INSERT INTO {table} (queue, payload, attempts, reserved_at, available_at, created_at) VALUES ",
                table = self.table
            );
            let mut params = Vec::with_capacity(chunk.len() * 6);
            for (idx, payload) in chunk.iter().enumerate() {
                if idx > 0 {
                    sql.push_str(", ");
                }
                let base = idx * 6;
                let _ = write!(
                    sql,
                    "({p1}, {p2}, {p3}, {p4}, {p5}, {p6})",
                    p1 = self.p(base + 1),
                    p2 = self.p(base + 2),
                    p3 = self.p(base + 3),
                    p4 = self.p(base + 4),
                    p5 = self.p(base + 5),
                    p6 = self.p(base + 6),
                );
                params.push(text_param(queue)?);
                params.push(text_param(payload)?);
                params.push(i64_param(0)?);
                params.push(i64_opt_param(None)?);
                params.push(i64_param(now)?);
                params.push(i64_param(now)?);
            }
            self.pool
                .execute_async(&sql, QueryOptions::new().bind_all(&params))
                .await
                .map_err(|err| laravel::Error::msg(format!("queue bulk push failed: {err}")))?;
        }
        Ok(())
    }

    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        self.ensure_table().await?;
        let now = now_unix_secs();
        let lease_cutoff = now.saturating_sub(secs_i64(LEASE));

        let avail = Self::available_sql(&self.p(2), &self.p(3));
        let pending_sql = format!(
            "SELECT COUNT(*) FROM {table} WHERE queue = {p1} AND {avail}",
            table = self.table,
            p1 = self.p(1),
        );
        let pending = scalar_u64(
            &self.pool,
            &pending_sql,
            &[
                text_param(queue)?,
                i64_param(now)?,
                i64_param(lease_cutoff)?,
            ],
        )
        .await?;

        let delayed_sql = format!(
            "SELECT COUNT(*) FROM {table} WHERE queue = {p1} AND reserved_at IS NULL AND available_at > {p2}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
        );
        let delayed = scalar_u64(
            &self.pool,
            &delayed_sql,
            &[text_param(queue)?, i64_param(now)?],
        )
        .await?;

        let reserved_sql = format!(
            "SELECT COUNT(*) FROM {table} WHERE queue = {p1} AND reserved_at > {p2}",
            table = self.table,
            p1 = self.p(1),
            p2 = self.p(2),
        );
        let reserved = scalar_u64(
            &self.pool,
            &reserved_sql,
            &[text_param(queue)?, i64_param(lease_cutoff)?],
        )
        .await?;

        let oldest_sql = if self.dialect == Dialect::Mssql {
            format!(
                "SELECT TOP 1 created_at FROM {table} WHERE queue = {p1} AND {avail} ORDER BY id ASC",
                table = self.table,
                p1 = self.p(1),
            )
        } else {
            format!(
                "SELECT created_at FROM {table} WHERE queue = {p1} AND {avail} ORDER BY id ASC LIMIT 1",
                table = self.table,
                p1 = self.p(1),
            )
        };
        let oldest_pending = self
            .pool
            .fetch_all_async(
                &oldest_sql,
                QueryOptions::new().bind_all(&[
                    text_param(queue)?,
                    i64_param(now)?,
                    i64_param(lease_cutoff)?,
                ]),
            )
            .await
            .map_err(|err| laravel::Error::msg(format!("queue oldest query failed: {err}")))?
            .into_iter()
            .next()
            .and_then(|row| row.read::<i64>("created_at").ok())
            .and_then(|secs| laravel::time::Timestamp::from_second(secs).ok());

        Ok(Some(QueueSizes {
            pending,
            delayed,
            reserved,
            oldest_pending,
            approximate: false,
        }))
    }
}

async fn scalar_u64(pool: &Arc<dyn Pool>, sql: &str, params: &[Parameter]) -> laravel::Result<u64> {
    let val = pool
        .fetch_scalar_async(sql, QueryOptions::new().bind_all(params))
        .await
        .map_err(|err| laravel::Error::msg(format!("queue count failed: {err}")))?;
    match val {
        Value::I64(n) => Ok(u64::try_from(n).unwrap_or(0)),
        other => Err(laravel::Error::msg(format!(
            "unexpected scalar count value `{other:?}`"
        ))),
    }
}

/// Reserved queue job handle returned by [`DbapiQueueDriver`].
#[derive(Debug)]
pub struct DbapiReservedJob {
    driver: DbapiQueueDriver,
    id: i64,
    queue: String,
    payload: String,
    attempts: u32,
}

impl ReservedJob for DbapiReservedJob {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        let sql = format!(
            "UPDATE {table} SET reserved_at = {p1} \
             WHERE id = {p2} AND attempts = {p3} AND reserved_at IS NOT NULL",
            table = self.driver.table,
            p1 = self.driver.p(1),
            p2 = self.driver.p(2),
            p3 = self.driver.p(3),
        );
        let params = [
            i64_param(now_unix_secs())?,
            i64_param(self.id)?,
            i64_param(i64::from(self.attempts))?,
        ];
        let affected = self
            .driver
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue renew failed: {err}")))?;
        Ok(if affected > 0 {
            Reservation::Held
        } else {
            Reservation::Lost
        })
    }

    async fn delete(&self) -> laravel::Result<Reservation> {
        let sql = format!(
            "DELETE FROM {table} WHERE id = {p1} AND attempts = {p2}",
            table = self.driver.table,
            p1 = self.driver.p(1),
            p2 = self.driver.p(2),
        );
        let params = [i64_param(self.id)?, i64_param(i64::from(self.attempts))?];
        let affected = self
            .driver
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue delete failed: {err}")))?;
        Ok(if affected > 0 {
            Reservation::Held
        } else {
            Reservation::Lost
        })
    }

    async fn release(&self, delay: Duration) -> laravel::Result<Reservation> {
        let available_at = now_unix_secs().saturating_add(secs_i64(delay));
        let sql = format!(
            "UPDATE {table} SET reserved_at = {p1}, available_at = {p2} \
             WHERE id = {p3} AND attempts = {p4}",
            table = self.driver.table,
            p1 = self.driver.p(1),
            p2 = self.driver.p(2),
            p3 = self.driver.p(3),
            p4 = self.driver.p(4),
        );
        let params = [
            i64_opt_param(None)?,
            i64_param(available_at)?,
            i64_param(self.id)?,
            i64_param(i64::from(self.attempts))?,
        ];
        let affected = self
            .driver
            .pool
            .execute_async(&sql, QueryOptions::new().bind_all(&params))
            .await
            .map_err(|err| laravel::Error::msg(format!("queue release failed: {err}")))?;
        Ok(if affected > 0 {
            Reservation::Held
        } else {
            Reservation::Lost
        })
    }

    async fn fail(&self, error: &laravel::Error) -> laravel::Result<Failed> {
        match self.delete().await? {
            Reservation::Lost => Ok(Failed::Lost),
            Reservation::Held => {
                let Some(failed_store) = &self.driver.failed else {
                    return Ok(Failed::Removed);
                };
                let job_id = serde_json::from_str::<serde_json::Value>(&self.payload)
                    .ok()
                    .and_then(|v| v.get("id")?.as_str().map(str::to_owned))
                    .unwrap_or_else(|| format!("dbapi-job-{}", self.id));
                let record = FailedJobRecord {
                    job_id,
                    connection: self.driver.connection_name.clone(),
                    queue: self.queue.clone(),
                    payload: self.payload.clone(),
                    error: error.to_string(),
                    failed_at: now_unix_secs(),
                };
                failed_store.record(&record).await?;
                Ok(Failed::Kept)
            }
        }
    }
}
