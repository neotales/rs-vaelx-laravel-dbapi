# vaelx-laravel-dbapi

`neotales-dbapi` database pools, modular migrations, models, and zero-`sqlx` drivers for Laravel Rust.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-vaelx-laravel-dbapi)

By [x0craft](https://github.com/x0craft).

[![crates.io](https://img.shields.io/crates/v/vaelx-laravel-dbapi.svg)](https://crates.io/crates/vaelx-laravel-dbapi) [![docs.rs](https://docs.rs/vaelx-laravel-dbapi/badge.svg)](https://docs.rs/vaelx-laravel-dbapi) [![CI](https://github.com/neotales/rs-vaelx-laravel-dbapi/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-vaelx-laravel-dbapi/actions/workflows/ci.yml)

## Install

```sh
cargo add vaelx-laravel-dbapi
cargo add laravel-rust --no-default-features
```

Enable backend features as needed: `sqlite` (default), `postgres`, `mysql`, `mariadb`, `mssql`, `libsql`, or `d1`.

## What you can do 🗄️

**Replace Laravel's SQLx database drivers.** Calling `with_dbapi` binds `DbapiManager` in Laravel's container and registers `DbapiSessionStore`, `DbapiCacheStore`, and `DbapiQueueDriver` under both `"database"` and `"dbapi"` driver names without compiling `sqlx`.

```rust,no_run
use laravel::Application;
use vaelx_laravel_dbapi::{DbapiConfig, DbapiExt};

let app = Application::configure()
    .with_dbapi(DbapiConfig::sqlite("storage/app.sqlite"))
    .create();
```

**Query models on pools and transactions.** `DbModel`, `ModelQuery`, and `TxModelQuery` execute typed `FromRow`/`Table`/`ToRow` CRUD, soft deletes, pagination, atomic `increment`/`decrement`, eager relation loaders, and `DbBound` route binding across `Executor` implementations (`Pool`, `Session`, and `Transaction`).

```rust,no_run
use vaelx_laravel_dbapi::{DbModel, DbapiManager, FromRow, Table, ToRow};

#[derive(Clone, FromRow, Table, ToRow)]
#[db(table = "widgets")]
struct Widget {
    id: i64,
    name: String,
    count: i64,
}

impl DbModel for Widget {
    type Key = i64;
    const TABLE: &'static str = "widgets";

    fn primary_key(&self) -> &Self::Key {
        &self.id
    }
}

# async fn demo(manager: &DbapiManager, widget: &Widget) -> Result<(), vaelx_laravel_dbapi::ModelError> {
let pool = manager.default_pool().expect("default pool configured");
let created = Widget::create_model_returning(&*pool, widget).await?;
let _updated = Widget::query(&*pool)
    .where_eq("id", created.id)
    .increment("count", 1)
    .await?;
# Ok(())
# }
```

**Run conditional migrations and atomic locks.** `MigrationRegistry` tracks modular `MigrationModule` schemas with dependency edges across SQLite, PostgreSQL, MySQL, MariaDB, SQL Server, and libSQL/Turso, while `DbapiCacheStore` backs `Schedule::without_overlapping()` distributed locks in `{table}_locks`. See [the architecture overview](docs/architecture.md) and [the providers and migrations guide](docs/providers-and-migrations.md).

**Target edge runtimes safely.** The `d1` feature exposes `D1ModelBridge` for `Dialect::D1` query rendering and JavaScript safe-integer validation (`-(2^53 - 1)..=(2^53 - 1)`), plus `wasm32` Workers isolate helpers.

## Licence

[MIT](LICENSE.md)
