#![forbid(unsafe_code)]
//! Integration tests covering Laravel model parity (`ToRow`, `Executor`, transactions,
//! atomic `increment`/`decrement`), MSSQL rendering, `libsql`/Turso, and Cloudflare `D1`.

use neotales_dbapi::query::{Expr, Insert, IntoColumnExpr, Query, Update};
use neotales_dbapi::{Dialect, col};
#[cfg(feature = "sqlite")]
use neotales_dbapi::{QueryOptions, TxOptions};
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "sqlite", feature = "libsql", feature = "d1"))]
use vaelx_laravel_dbapi::DbapiConfig;
#[cfg(any(feature = "sqlite", feature = "d1"))]
use vaelx_laravel_dbapi::DbapiManager;
use vaelx_laravel_dbapi::{DbModel, FromRow, Table, ToRow, supports_returning};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, FromRow, Table, ToRow)]
#[db(table = "widgets")]
struct Widget {
    id: i64,
    name: String,
    count: i64,
    #[db(skip_if_none)]
    deleted_at: Option<String>,
}

impl DbModel for Widget {
    type Key = i64;
    const TABLE: &'static str = "widgets";
    const DELETED_AT: Option<&'static str> = Some("deleted_at");

    fn primary_key(&self) -> &Self::Key {
        &self.id
    }
}

#[cfg(feature = "sqlite")]
async fn setup_sqlite_widgets() -> DbapiManager {
    let config = DbapiConfig::sqlite_memory()
        .replace_session_driver(false)
        .replace_cache_driver(false)
        .replace_queue_driver(false);
    let manager = DbapiManager::connect(&config)
        .await
        .expect("connect sqlite memory pool");
    let pool = manager.default_pool().expect("default pool");
    pool.execute_async(
        "CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT NOT NULL, count INTEGER NOT NULL, deleted_at TEXT NULL)",
        QueryOptions::default(),
    )
    .await
    .expect("create widgets table");
    manager
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn to_row_and_executor_transactions_commit_and_rollback() {
    let manager = setup_sqlite_widgets().await;
    let pool = manager.default_pool().expect("default pool");

    let initial = Widget {
        id: 1,
        name: "alpha".to_owned(),
        count: 10,
        deleted_at: None,
    };
    let created = Widget::create_model_returning(&*pool, &initial)
        .await
        .expect("create_model_returning should decode inserted widget");
    assert_eq!(created, initial);

    // Pool-level atomic increment/decrement.
    let inc = Widget::query(&*pool)
        .where_eq("id", 1_i64)
        .increment("count", 5)
        .await
        .expect("increment should succeed");
    assert_eq!(inc, 1);
    let dec = Widget::query(&*pool)
        .where_eq("id", 1_i64)
        .decrement("count", 2)
        .await
        .expect("decrement should succeed");
    assert_eq!(dec, 1);
    let fetched = Widget::find_or_fail(&*pool, 1)
        .await
        .expect("widget 1 exists");
    assert_eq!(fetched.count, 13);

    // Rolled-back transaction discards create + increment (drop single-connection session before pool queries).
    {
        let mut sess = pool.acquire_async().await.expect("acquire session");
        let mut tx = sess
            .begin_async(TxOptions::default())
            .await
            .expect("begin tx");
        let phantom = Widget {
            id: 2,
            name: "phantom".to_owned(),
            count: 99,
            deleted_at: None,
        };
        Widget::create_model_in(&mut tx, &phantom)
            .await
            .expect("create_model_in inside tx");
        Widget::query_in(&mut tx)
            .where_eq("id", 1_i64)
            .increment("count", 100)
            .await
            .expect("tx increment");
        assert!(
            Widget::find_in(&mut tx, 2)
                .await
                .expect("find in tx")
                .is_some()
        );
        tx.rollback_async().await.expect("rollback tx");
    }

    assert!(Widget::find(&*pool, 2).await.expect("query pool").is_none());
    assert_eq!(
        Widget::find_or_fail(&*pool, 1)
            .await
            .expect("still 13")
            .count,
        13
    );

    // Committed transaction persists create + decrement inside TxModelQuery.
    {
        let mut sess = pool.acquire_async().await.expect("acquire session 2");
        let mut tx = sess
            .begin_async(TxOptions::default())
            .await
            .expect("begin tx 2");
        let durable = Widget {
            id: 3,
            name: "durable".to_owned(),
            count: 42,
            deleted_at: None,
        };
        let inserted = Widget::create_model_returning_in(&mut tx, &durable)
            .await
            .expect("create_model_returning_in");
        assert_eq!(inserted, durable);
        Widget::query_in(&mut tx)
            .where_eq("id", 3_i64)
            .decrement("count", 12)
            .await
            .expect("tx decrement");
        tx.commit_async().await.expect("commit tx");
        let in_session = Widget::find_in(&mut sess, 3)
            .await
            .expect("find in session")
            .expect("record visible in session");
        assert_eq!(in_session.count, 30);
    }

    let persisted = Widget::find_or_fail(&*pool, 3)
        .await
        .expect("durable record persisted");
    assert_eq!(persisted.count, 30);
}

#[test]
fn mssql_renders_output_inserted_and_atomic_arithmetic_update() {
    let widget = Widget {
        id: 7,
        name: "mssql-item".to_owned(),
        count: 5,
        deleted_at: None,
    };
    let insert = Insert::into(Widget::TABLE)
        .row(widget.to_named_row())
        .returning_all();
    let built_insert = insert
        .render(Dialect::Mssql)
        .expect("mssql insert returning_all renders OUTPUT INSERTED.*");
    assert!(
        built_insert.sql().contains("OUTPUT INSERTED.* VALUES"),
        "unexpected MSSQL INSERT SQL: {}",
        built_insert.sql()
    );

    let inc_stmt = Update::table(Widget::TABLE)
        .set("count", col!("count").plus(Expr::val(4_i64)))
        .where_eq("id".into_column_expr(), 7_i64);
    let built_update = inc_stmt
        .render(Dialect::Mssql)
        .expect("mssql arithmetic update renders");
    assert!(
        built_update.sql().contains("SET [count] = ([count] + @P1)"),
        "unexpected MSSQL arithmetic UPDATE SQL: {}",
        built_update.sql()
    );

    assert!(supports_returning(Dialect::Sqlite));
    assert!(supports_returning(Dialect::Postgres));
    assert!(supports_returning(Dialect::MariaDb));
    assert!(supports_returning(Dialect::Mssql));
    assert!(supports_returning(Dialect::LibSql));
    assert!(supports_returning(Dialect::D1));
    assert!(!supports_returning(Dialect::MySql));
    assert!(!supports_returning(Dialect::ClickHouse));
}

#[cfg(feature = "libsql")]
#[test]
fn libsql_config_env_and_migrations_register_cleanly() {
    use vaelx_laravel_dbapi::laravel_sessions_module;
    let env: laravel::config::Env = [
        ("DB_CONNECTION", "turso"),
        ("DB_URL", "libsql://vaelspire-auth.turso.io"),
        ("DB_AUTH_TOKEN", "test-jwt-token"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    let cfg = DbapiConfig::from_env(&env);
    assert_eq!(cfg.default_connection, "turso");
    assert!(cfg.connections.contains_key("turso"));

    let registry = cfg
        .build_migration_registry()
        .expect("build migration registry");
    let _ = registry;
    let module = laravel_sessions_module("sessions", true).expect("sessions module");
    assert!(
        module.supports_dialect(Dialect::LibSql),
        "laravel_sessions_module should include Dialect::LibSql"
    );
}

#[cfg(feature = "d1")]
#[tokio::test]
async fn d1_bridge_validates_safe_integers_and_fails_closed_off_wasm() {
    use neotales_dbapi::ErrorKind;
    use vaelx_laravel_dbapi::DbapiManagerError;
    use vaelx_laravel_dbapi::d1::{D1_MAX_SAFE_INT, D1_MIN_SAFE_INT, D1ModelBridge};

    let env: laravel::config::Env = [("DB_CONNECTION", "d1"), ("DB_D1_BINDING", "VAELSPIRE_DB")]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let cfg = DbapiConfig::from_env(&env);
    assert!(cfg.connections.contains_key("d1"));

    let valid_widget = Widget {
        id: D1_MAX_SAFE_INT,
        name: "edge".to_owned(),
        count: D1_MIN_SAFE_INT,
        deleted_at: None,
    };
    let rendered = D1ModelBridge::render_insert_model::<Widget, _>(&valid_widget)
        .expect("safe JS integers render cleanly for Dialect::D1");
    assert_eq!(rendered.dialect(), Dialect::D1);
    assert!(rendered.sql().contains("INSERT INTO \"widgets\""));

    let unsafe_widget = Widget {
        id: D1_MAX_SAFE_INT + 1,
        name: "too-big".to_owned(),
        count: 1,
        deleted_at: None,
    };
    let err = D1ModelBridge::render_insert_model::<Widget, _>(&unsafe_widget)
        .expect_err("integer > 2^53-1 must fail D1 numeric validation");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let d1_cfg = DbapiConfig::d1_url("d1://VAELSPIRE_DB")
        .expect("valid d1 binding url")
        .replace_session_driver(false)
        .replace_cache_driver(false)
        .replace_queue_driver(false);
    match DbapiManager::connect(&d1_cfg).await {
        Err(DbapiManagerError::Db(err)) => assert_eq!(err.kind(), ErrorKind::Unsupported),
        other => panic!("expected DbError(Unsupported) for d1 host connect, got {other:?}"),
    }
}

#[cfg(feature = "d1")]
#[test]
fn d1_bridge_populates_omitted_timestamps_and_rejects_explicit_duplicates() {
    use neotales_dbapi::ErrorKind;
    use vaelx_laravel_dbapi::d1::D1ModelBridge;

    #[derive(Debug, Clone, FromRow, Table)]
    #[db(table = "d1_widgets")]
    #[allow(dead_code)]
    struct D1Widget {
        #[db(primary_key)]
        id: i64,
        name: String,
    }

    impl DbModel for D1Widget {
        type Key = i64;
        const TABLE: &'static str = "d1_widgets";
        const CREATED_AT: Option<&'static str> = Some("created_at");
        const UPDATED_AT: Option<&'static str> = Some("updated_at");

        fn primary_key(&self) -> &Self::Key {
            &self.id
        }
    }

    #[derive(Debug, Clone, ToRow)]
    #[db(table = "d1_widgets")]
    struct D1WidgetWrite {
        name: String,
    }

    #[derive(Debug, Clone, ToRow)]
    #[db(table = "d1_widgets")]
    struct D1WidgetDuplicateTs {
        name: String,
        created_at: String,
    }

    let ok = D1ModelBridge::render_insert_model::<D1Widget, _>(&D1WidgetWrite {
        name: "edge-ok".to_owned(),
    })
    .expect("omitted timestamps render cleanly for D1");
    assert_eq!(ok.dialect(), Dialect::D1);
    assert!(ok.sql().contains("\"created_at\""));
    assert!(ok.sql().contains("\"updated_at\""));

    let err = D1ModelBridge::render_insert_model::<D1Widget, _>(&D1WidgetDuplicateTs {
        name: "edge-dup".to_owned(),
        created_at: "2026-01-01T00:00:00Z".to_owned(),
    })
    .expect_err("duplicate reserved timestamp must fail cleanly on D1 rendering");
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
}

#[tokio::test]
async fn unknown_and_unsupported_custom_store_dialects_fail_explicitly() {
    use std::sync::Arc;

    use neotales_dbapi::{Capabilities, DbError, DbFuture, ErrorKind, Pool, QueryOptions, Session};
    use neotales_migration::{Migration, Migrations};
    use vaelx_laravel_dbapi::{
        DbapiCacheStore, DbapiConfig, DbapiConnectionConfig, DbapiFailedJobs, DbapiManager,
        DbapiManagerError, DbapiQueueDriver, DbapiSessionStore, MigrationModule, MigrationRegistry,
        MigrationRegistryError,
    };

    struct StubPool(Option<Dialect>);

    impl Pool for StubPool {
        fn capabilities(&self) -> Capabilities {
            Capabilities::new()
        }

        fn dialect(&self) -> Option<Dialect> {
            self.0
        }

        fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
            Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
        }

        fn execute_async<'a>(&'a self, _sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
            Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
        }
    }

    for dialect in [None, Some(Dialect::ClickHouse), Some(Dialect::D1)] {
        let pool: Arc<dyn Pool> = Arc::new(StubPool(dialect));
        assert!(DbapiSessionStore::new(Arc::clone(&pool), "sessions").is_err());
        assert!(DbapiCacheStore::new(Arc::clone(&pool), "cache").is_err());
        assert!(DbapiQueueDriver::new(Arc::clone(&pool), "custom", "jobs").is_err());
        assert!(DbapiFailedJobs::new(Arc::clone(&pool), "failed_jobs").is_err());

        let cfg = DbapiConfig::with_default("custom", DbapiConnectionConfig::Custom(pool))
            .replace_session_driver(false)
            .replace_cache_driver(false)
            .replace_queue_driver(false);
        let manager = DbapiManager::connect(&cfg).await.expect("connect stub");

        let mut mod_builder = MigrationModule::new("custom_mod", "v1").expect("module");
        mod_builder = mod_builder.dialect(
            dialect.unwrap_or(Dialect::ClickHouse),
            Migrations::new(vec![
                Migration::new(1, "init", "SELECT 1", None).expect("migration"),
            ])
            .expect("migrations"),
        );
        let reg = MigrationRegistry::new("ledger")
            .expect("ledger")
            .register(mod_builder)
            .expect("register");
        let plan_err = reg
            .plan(&manager, Some("custom"))
            .await
            .expect_err("custom non-SQL/unknown dialect must fail plan");
        assert!(matches!(
            plan_err,
            MigrationRegistryError::UnsupportedDialect(_) | MigrationRegistryError::Backend(_)
        ));
    }

    // Also verify DbapiManager::connect fails closed when non-empty default_connection is absent,
    // while explicit empty default_connection connects cleanly.
    let mut missing_default = DbapiConfig::default();
    missing_default.connections.clear();
    missing_default.default_connection = "missing".to_owned();
    assert!(matches!(
        DbapiManager::connect(&missing_default).await,
        Err(DbapiManagerError::UnknownConnection(_))
    ));

    let mut empty_cfg = DbapiConfig::default();
    empty_cfg.connections.clear();
    empty_cfg.default_connection.clear();
    let empty_mgr = DbapiManager::connect(&empty_cfg)
        .await
        .expect("explicit empty config connects");
    assert!(matches!(
        empty_mgr.default_pool(),
        Err(DbapiManagerError::UnknownConnection(_))
    ));
}
