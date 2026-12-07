# Architecture

`vaelx-laravel-dbapi` replaces Laravel Rust's `sqlx`-coupled database subsystem with [`neotales-dbapi`](https://github.com/neotales/rs-db) and [`neotales-migration`](https://github.com/neotales/rs-db) while keeping `#![forbid(unsafe_code)]` across every module.

## Integration boundaries in `laravel-rust` 0.2.0

In `laravel-rust` `0.2.0`, `laravel::db::Backend` is sealed to `sqlx::Database`. Rather than forking `laravel-rust` or enabling its `database` feature, `vaelx-laravel-dbapi` integrates at Laravel's public service-provider extension points:

1. **Container singletons:** Registers `DbapiManager` and `ManagedPool` (exposing dialect-neutral `neotales_dbapi::Pool` as well as typed backend pool handles such as `sqlite_pool`, `postgres_pool`, `mysql_pool`, `mariadb_pool`, `mssql_pool`, and `libsql_pool`).
2. **Sessions:** Registers `DbapiSessionStore` under `"database"` and `"dbapi"` via `app.sessions().extend(...)`.
3. **Cache & distributed locks:** Registers `DbapiCacheStore` under `"database"` and `"dbapi"` via `app.cache().extend(...)`, including all five lock operations (`acquire_lock`, `release_lock`, `force_release_lock`, `refresh_lock`, `lock_owner`) in `{cache_table}_locks` so `Schedule::without_overlapping()` works without Redis or `sqlx`.
4. **Queues & failed jobs:** Registers `DbapiQueueDriver` and attaches `DbapiFailedJobs` so `DbapiReservedJob::fail()` persists failed jobs into `{failed_jobs_table}` even when Laravel's `FailedJobs::Database` config is rewritten away from `sqlx`.

## Model & transaction query layer (`model.rs`)

- **`DbModel`, `FromRow`, `Table`, `ToRow`:** Combines `neotales-dbapi` row codecs and AST builders with Laravel timestamps (`CREATED_AT`, `UPDATED_AT`), soft deletes (`DELETED_AT`), offset pagination (`Paginator`), keyset cursor pagination (`CursorPage`), eager batch loaders (`load_belongs_to`, `load_has_many`), and Axum route binding (`DbBound<M>`).
- **`Executor` parity (`ModelQuery` vs `TxModelQuery`):** A shared internal `ModelQuerySpec<M>` drives both pool-bound `ModelQuery` and `Executor`-bound `TxModelQuery` (`DbModel::query_in(&mut tx)`, `DbModel::query_in(&mut sess)`), avoiding duplicated SQL generation or transaction divergence.
- **Dialect specifics:** `paginate` adds a deterministic primary-key `ORDER BY` fallback on `Dialect::Mssql` when no explicit ordering was specified so `OFFSET ... FETCH NEXT ...` succeeds cleanly, while `increment` / `decrement` emit single-assignment arithmetic updates compatible with SQL Server restricted-update guards.
