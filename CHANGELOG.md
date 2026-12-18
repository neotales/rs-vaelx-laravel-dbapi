# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Bump crate version `0.1.0` -> `0.2.0` (unreleased): the public API exposes `laravel-rust` framework types (`DbapiExt`/`ApplicationBuilder`, `ServiceProvider`, `laravel::Error`/`Result`, and the session, cache, and queue driver traits), so this unreleased `0.2.0` supports exactly one `laravel-rust` version.
- Upgrade `laravel-rust` from `0.2.0` to caret `0.4.0` (`default-features = false`) and refresh `Cargo.lock` (`laravel-rust-*` `0.4.0`). Install with `cargo add laravel-rust@0.4 --no-default-features`.
- Retire the `laravel-rust` 0.2 sqlx-sealed-`Backend` rationale in `docs/architecture.md` and `src/provider.rs`: 0.4.0 has no `laravel::db::Backend` sealed to `sqlx`. Integration still uses Laravel's public provider extension points without enabling Laravel's `database` driver features, and the `FailedJobs::Discard` startup shim now records that built-in `FailedJobs::Database` handling needs a Laravel database driver feature while `DbapiQueueDriver` persists failures via `DbapiFailedJobs`.
- Provider and test code required no API changes against `laravel-rust` 0.4.0; the full backend-feature matrix (`sqlite`, `postgres`, `mysql`, `mariadb`, `mssql`, `libsql`, `d1`) was re-verified unchanged, with no `sqlx` added to the dependency tree.

## [0.1.0] - 2026-12-14

### Added

- Re-export `neotales_dbapi` at crate root (`vaelx_laravel_dbapi::neotales_dbapi`) for derive macro consumers.
- Add `DbapiConfig::try_from_env` so environment URL, port, TLS, and backend parsing failures surface directly.
- Add `DbapiFailedJobs::page` for bounded newest-first pagination over failed-job histories beyond `RowLimit::DEFAULT`.
- Add regression coverage for model write guards, cursor pagination overflow and limits, deduplicated chunked relation loading, multi-store cache/lock races, atomic queue failure rollback, dialect chunking, migration drift and late-dialect prechecks, effective provider wiring, and environment URL/TLS validation.

### Changed

- Upgrade crate version and all 15 `neotales-dbapi*` and `neotales-migration*` dependencies to `0.1.0`.
- Relax `laravel-rust` requirement from `=0.2.0` to `0.2.0` (`default-features = false`).
- Exclude `.github/` and `RELEASE.md` from packaged crate archives.
- Prune obsolete `RUSTSEC-2025-0134` (`rustls-pemfile`) audit ignores while retaining `RUSTSEC-2026-0543` (`neotales-dbapi-d1` -> `worker` -> `chrono` on `wasm32`).
- Pin CI/release workflows to VaelJS (`vjs`), update `README.md`, `docs/architecture.md`, and `docs/providers-and-migrations.md` to reflect actual runtime wiring, SQLite durability/path behavior, and `D1ModelBridge` scope.

### Security

- Reject missing caller predicates and `.limit()` / `.offset()` / `.order_asc()` / `.order_desc()` modifiers on model writes before SQL dispatch, and guard soft-delete `restore()` with `deleted_at IS NOT NULL`.
- Bound `cursor_paginate` lookahead without overflow and intersect `RowLimit` bounds without widening row, column, or byte limits.
- Make `DbapiCacheStore` lock acquisition, `add`, and `compare_and_swap` atomic and dialect-safe across concurrent stores, require active expiration on `release_lock`, and round fractional TTLs upward.
- Build environment connection URLs via `url::Url` setters with `%` pre-escaping, support PostgreSQL `sslmode=plaintext_loopback` loopback-only normalization, reject conflicting MSSQL TLS flags, and fail closed in `DbapiManager::connect` when a non-empty `default_connection` is missing.
- Enforce queue payload byte budgets against pool limits before `push` and every `bulk` chunk, and settle queue failures atomically within a single same-pool transaction.

### Fixed

- Isolate compilation, tests, and doctests across `--no-default-features`, each individual backend feature (`sqlite`, `postgres`, `mysql`, `mariadb`, `mssql`, `libsql`, `d1`), and `--all-features`, failing explicitly on unknown or unsupported store dialects instead of assuming SQLite.
- Deduplicate and dialect-chunk `load_belongs_to` and `load_has_many` keys preserving order under bounded aggregate budgets, and document reserved auto-managed timestamp fields.
- Confirm MySQL/MariaDB same-second `refresh_lock` and queue `renew` updates accurately, clean both cache and lock tables during `prune`, scale queue `bulk` chunks by dialect parameter limits, require `reserved_at IS NOT NULL` on queue settlement, and sort `DbapiFailedJobs::page` by actual `"id"` column DESC.
- Pre-validate enabled migration dialects before the first DDL write, use `Migrations::status(...).pending()` for drift detection, resolve effective provider table and connection names without shadow default tables, and honor explicit `FailedJobs::Discard` alongside `FailedJobs::Database` overrides.

[Unreleased]: https://github.com/neotales/rs-vaelx-laravel-dbapi/compare/v0.1.0...dev
[0.1.0]: https://github.com/neotales/rs-vaelx-laravel-dbapi/releases/tag/v0.1.0
