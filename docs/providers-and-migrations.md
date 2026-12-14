# Providers and conditional migrations

## Backend feature matrix

| Feature flag | Dialect | URL schemes / env support | Migration backend | Notes |
| --- | --- | --- | --- | --- |
| `sqlite` (default) | `Sqlite` | `:memory:`, plain filesystem paths (`DB_DATABASE`) | `neotales-migration-sqlite` | Single-connection isolated `:memory:` or pooled SQLite files with inherited durability (`SqliteDurability::Inherit`) |
| `postgres` | `Postgres` | `postgres://`, `postgresql://` | `neotales-migration-postgres` | Verified `WebPKI` TLS by default; explicit `sslmode=plaintext_loopback` normalized to `disable` on loopback |
| `mysql` | `MySql` | `mysql://` | `neotales-migration-mysql` | TLS modes via `ssl-mode` / `ca` |
| `mariadb` | `MariaDb` | `MariaDbConfig` | `neotales-migration-mariadb` | Native MariaDB `RETURNING` and schema inspection |
| `mssql` | `Mssql` | `mssql://`, `sqlserver://` | `neotales-migration-mssql` | `OUTPUT INSERTED.*` support and validated `tls` / `ca` / `trustServerCertificate` options |
| `libsql` | `LibSql` | `libsql://`, `https://`, loopback `http://`, `DB_CONNECTION=turso` | `neotales-migration-libsql` | Supports `auth_token` / `token` query params and `DB_AUTH_TOKEN` |
| `d1` | `D1` | `d1://<BINDING>`, `DB_CONNECTION=d1` | None (bridge only) | `D1ModelBridge` validates JS safe integers `-(2^53 - 1)..=(2^53 - 1)` and renders `Dialect::D1` SQL; host `DbapiManager::connect` fails closed (`Unsupported`) and Workers execution uses `D1Pool` directly |

Note on hosted/edge backends: `libsql` / Turso URL parsing, redaction, and migration registration are unit-tested locally, and `D1ModelBridge` is unit-tested on non-`wasm32` hosts; full end-to-end execution against remote Turso instances and Cloudflare Workers D1 isolates depends on those external runtimes.

Environment parsing and failure semantics:

- `DbapiConfig::try_from_env` returns `DbError` (`ErrorKind::Unsupported` or `ErrorKind::InvalidArgument`) on unknown/disabled backends or malformed URL/port/TLS parameters, reserving credential/reserved characters via `url::Url` setters (`env_connection_url`).
- `DbapiConfig::from_env` retains `default_connection` with empty `connections` on error so `DbapiManager::connect` and `DbapiServiceProvider` fail closed without silent SQLite fallback.
- Custom or unsupported store dialects (`None`, `ClickHouse`, `D1`) are rejected explicitly by `DbapiSessionStore`, `DbapiCacheStore`, `DbapiQueueDriver`, `DbapiFailedJobs`, and `MigrationRegistry`.

## Modular `MigrationRegistry`

Every optional subsystem registers an independent `MigrationModule` with its `enabled` flag, explicit `depends_on` edges, managed object list, and per-dialect `Migrations` on a shared ledger (`DEFAULT_MIGRATION_LEDGER = "neotales_migrations"`):

- Built-in framework modules (`laravel_sessions_module`, `laravel_cache_module`, `laravel_queue_module`) evaluate pending status through `Migrations::status(history, fingerprint)?.pending()`, surfacing baseline/fingerprint/history drift rather than masking mismatches.
- `MigrationRegistry::plan` and `migrate_up` verify enabled module dependencies, object ownership, and dialect registration across all enabled modules before executing the first DDL statement, so a missing dialect on a later module creates zero tables.
- Application crates attach extra `MigrationModule` entries via `DbapiConfig::extra_migration_modules` or `MigrationRegistry::register`.
