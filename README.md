# vaelx-laravel-dbapi

`neotales-dbapi` database pools, modular migrations, models, and zero-`sqlx` drivers for Laravel Rust.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-vaelx-laravel-dbapi)

By [x0craft](https://github.com/x0craft).

[![crates.io](https://img.shields.io/crates/v/vaelx-laravel-dbapi.svg)](https://crates.io/crates/vaelx-laravel-dbapi) [![docs.rs](https://docs.rs/vaelx-laravel-dbapi/badge.svg)](https://docs.rs/vaelx-laravel-dbapi) [![CI](https://github.com/neotales/rs-vaelx-laravel-dbapi/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-vaelx-laravel-dbapi/actions/workflows/ci.yml)

## Install

```sh
cargo add vaelx-laravel-dbapi
cargo add laravel-rust@0.4 --no-default-features
```

Enable backend features as needed: `sqlite` (default), `postgres`, `mysql`, `mariadb`, `mssql`, `libsql`, or `d1`.

## What you can do 🗄️

**Replace Laravel's SQLx database drivers.** Calling `with_dbapi` binds `DbapiManager` lazily in Laravel's container and registers `DbapiSessionStore`, `DbapiCacheStore`, and `DbapiQueueDriver` under `"database"` and `"dbapi"` without compiling `sqlx`. Use `DbapiConfig::try_from_env` when callers want URL, host, port, or TLS validation errors directly.

```rust,no_run
use laravel::Application;
use vaelx_laravel_dbapi::{DbapiConfig, DbapiExt};

let app = Application::configure()
    .with_dbapi(DbapiConfig::sqlite("storage/app.sqlite"))
    .create();
```

**Query models on pools and transactions.** `DbModel`, `ModelQuery`, and `TxModelQuery` execute typed `FromRow`/`Table`/`ToRow` CRUD, soft deletes, bounded offset and keyset cursor pagination, atomic `increment`/`decrement`, deduplicated relation loaders, and `DbBound` route binding across `Executor` implementations (`Pool`, `Session`, and `Transaction`). Omit reserved `CREATED_AT`/`UPDATED_AT` fields from write DTOs (or annotate them `#[db(skip_if_none)]`), and always supply an explicit predicate without `.limit()`/`.offset()`/`.order_asc()`/`.order_desc()` on writes.

```rust,no_run
use vaelx_laravel_dbapi::{DbModel, DbapiManager, FromRow, Table, ToRow};

#[derive(Clone, FromRow, Table)]
#[db(crate = "vaelx_laravel_dbapi::neotales_dbapi", table = "widgets")]
struct Widget {
    #[db(primary_key)]
    id: i64,
    name: String,
    count: i64,
    created_at: Option<String>,
    updated_at: Option<String>,
}

#[derive(ToRow)]
#[db(crate = "vaelx_laravel_dbapi::neotales_dbapi", table = "widgets")]
struct NewWidget {
    name: String,
    count: i64,
}

impl DbModel for Widget {
    type Key = i64;
    const TABLE: &'static str = "widgets";
    const CREATED_AT: Option<&'static str> = Some("created_at");
    const UPDATED_AT: Option<&'static str> = Some("updated_at");

    fn primary_key(&self) -> &Self::Key {
        &self.id
    }
}

async fn demo(
    manager: &DbapiManager,
    widget: &NewWidget,
) -> Result<(), vaelx_laravel_dbapi::ModelError> {
    let pool = manager.default_pool().expect("default pool configured");
    let created = Widget::create_model_returning(&*pool, widget).await?;
    let _updated = Widget::query(&*pool)
        .where_eq("id", created.id)
        .increment("count", 1)
        .await?;
    Ok(())
}
```

**Run conditional migrations and atomic locks.** `MigrationRegistry` tracks modular `MigrationModule` schemas with dependency edges across SQLite, PostgreSQL, MySQL, MariaDB, SQL Server, and libSQL/Turso, while `DbapiCacheStore` runs cross-process conditional writes and distributed locks in `{table}_locks` so `Schedule::without_overlapping()` works without Redis or `sqlx`. See [the architecture overview](https://github.com/neotales/rs-vaelx-laravel-dbapi/blob/dev/docs/architecture.md) and [the providers and migrations guide](https://github.com/neotales/rs-vaelx-laravel-dbapi/blob/dev/docs/providers-and-migrations.md).

**Target edge runtimes with D1 query rendering.** The `d1` feature exposes `D1ModelBridge` for `Dialect::D1` query rendering and JavaScript safe-integer validation (`-(2^53 - 1)..=(2^53 - 1)`), plus `wasm32` Workers isolate helpers. Runtime queries against Cloudflare D1 use `D1Pool` directly inside a Worker rather than `DbapiManager` or `MigrationRegistry`.

## Licence

[MIT](https://github.com/neotales/rs-vaelx-laravel-dbapi/blob/dev/LICENSE.md)
