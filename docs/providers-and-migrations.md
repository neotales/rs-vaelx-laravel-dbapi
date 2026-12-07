# Providers and conditional migrations

## Backend feature matrix

| Feature flag | Dialect | URL schemes / env support | Migration backend | Notes |
| --- | --- | --- | --- | --- |
| `sqlite` (default) | `Sqlite` | `:memory:`, `sqlite://...` | `neotales-migration-sqlite` | Single-connection isolated `:memory:` or pooled WAL files |
| `postgres` | `Postgres` | `postgres://`, `postgresql://` | `neotales-migration-postgres` | Verified `WebPKI` TLS by default; explicit `sslmode=plaintext_loopback` |
| `mysql` | `MySql` | `mysql://` | `neotales-migration-mysql` | TLS modes via `ssl-mode` / `ca` |
| `mariadb` | `MariaDb` | `MariaDbConfig` | `neotales-migration-mariadb` | Native MariaDB `RETURNING` & schema inspection |
| `mssql` | `Mssql` | `mssql://`, `sqlserver://` | `neotales-migration-mssql` | `OUTPUT INSERTED.*` support & explicit `tls` / `ca` |
| `libsql` | `LibSql` | `libsql://`, `https://`, loopback `http://`, `DB_CONNECTION=turso` | `neotales-migration-libsql` | Supports `auth_token` / `token` query params and `DB_AUTH_TOKEN` |
| `d1` | `D1` | `d1://<BINDING>`, `DB_CONNECTION=d1` | Workers runtime only | `D1ModelBridge` validates JS safe integers `-(2^53 - 1)..=(2^53 - 1)`; host connect fails closed (`Unsupported`) |

Note on hosted/edge backends: `libsql` / Turso URL parsing, redaction, and migration registration are unit-tested locally, and `D1ModelBridge` is unit-tested on non-`wasm32` hosts; full end-to-end execution against remote Turso instances and Cloudflare Workers D1 isolates depends on those external runtimes.

## Modular `MigrationRegistry`

Every optional subsystem registers an independent `MigrationModule` with its `enabled` flag, explicit `depends_on` edges, managed object list, and per-dialect `Migrations` on a shared ledger (`DEFAULT_MIGRATION_LEDGER = "neotales_migrations"`):

- Built-in framework modules (`laravel_sessions_module`, `laravel_cache_module`, `laravel_queue_module`) track active vs disabled status cleanly without checksum drift when optional subsystems are toggled on or off.
- Application crates attach extra `MigrationModule` entries via `DbapiConfig::extra_migration_modules` or `MigrationRegistry::register`.
