//! Integration tests for `vaelx-laravel-dbapi`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine as _;
use laravel::Application;
use laravel::cache::Store;
use laravel::container::Inject;
use laravel::http::{Request, StatusCode};
use laravel::queue::{Driver, Failed, Queueable, Reservation, ReservedJob, job};
use laravel::session::{Identity, SessionStore, Write};
use laravel::testing::MakesConsoleRequests as _;
use laravel::testing::prelude::*;
use neotales_dbapi::{Dialect, QueryOptions, Value};
use neotales_migration::{Migration, Migrations};
use vaelx_laravel_dbapi::{
    DbapiConfig, DbapiExt, DbapiFailedJobs, DbapiManager, DbapiQueueDriver, DbapiSessionStore,
    MigrationModule, MigrationRegistry, MigrationRegistryError, ModulePlanStatus,
    laravel_cache_module, laravel_queue_module, laravel_sessions_module,
};

fn test_app_key() -> String {
    format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode([0x11_u8; 32])
    )
}

#[tokio::test]
async fn dbapi_manager_session_and_cache_replace_database_drivers_without_sqlx() {
    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("SESSION_DRIVER", "database")
        .with_env("CACHE_STORE", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.post("/session/set", |req: Request| async move {
                    req.session()?.put("greeting", "hello-dbapi");
                    Ok::<_, laravel::Error>(StatusCode::NO_CONTENT)
                });
                route.get("/session/get", |req: Request| async move {
                    let val: Option<String> = req.session()?.get("greeting");
                    Ok::<_, laravel::Error>(val.unwrap_or_else(|| "missing".to_owned()))
                });
                route.post("/session/destroy", |req: Request| async move {
                    req.session()?.invalidate()?;
                    Ok::<_, laravel::Error>(StatusCode::NO_CONTENT)
                });
                route.get("/db-check", |db: Inject<DbapiManager>| async move {
                    let pool = db.default_pool()?;
                    assert_eq!(pool.dialect(), Some(Dialect::Sqlite));
                    let row = pool
                        .fetch_scalar_async("SELECT 2 + 2", QueryOptions::new())
                        .await
                        .map_err(|err| laravel::Error::msg(err.to_string()))?;
                    let Value::I64(n) = row else {
                        panic!("unexpected scalar {row:?}");
                    };
                    Ok::<_, laravel::Error>(n.to_string())
                });
            });
        })
        .create();

    app.boot().await.expect("boot app");

    // 1. Direct DbapiManager query inside a Laravel handler.
    app.get("/db-check")
        .await
        .assert_status(200)
        .assert_see("4");

    // 2. Database session round-trip across requests.
    let set_resp = app.post("/session/set").await;
    set_resp.assert_status(204);
    app.get("/session/get")
        .with_cookies_from(&set_resp)
        .await
        .assert_status(200)
        .assert_see("hello-dbapi");

    // 3. Invalidate destroys the session.
    let destroy_resp = app
        .post("/session/destroy")
        .with_cookies_from(&set_resp)
        .await;
    destroy_resp.assert_status(204);
    app.get("/session/get")
        .with_cookies_from(&destroy_resp)
        .await
        .assert_status(200)
        .assert_see("missing");

    // 4. Cache store (`CACHE_STORE=database`) through CacheManager inside Application::scope.
    app.scope(async || {
        let cache = laravel::cache::manager();
        let store = cache.default_store().expect("default database cache store");
        store
            .put("alpha", &"one".to_owned(), Duration::from_secs(60))
            .await
            .expect("cache put");
        assert_eq!(
            store.get::<String>("alpha").await.expect("cache get"),
            Some("one".to_owned())
        );
        assert!(
            !store
                .add("alpha", &"two".to_owned(), Duration::from_secs(60))
                .await
                .expect("add")
        );
        assert!(
            store
                .add("beta", &10_i64, Duration::from_secs(60))
                .await
                .expect("add int")
        );
        assert_eq!(
            store.increment("beta", 5).await.expect("increment"),
            Some(15)
        );
        assert!(store.forget("alpha").await.expect("forget"));
        assert_eq!(
            store.get::<String>("alpha").await.expect("after forget"),
            None
        );
        store.flush().await.expect("flush");
        assert_eq!(store.get::<i64>("beta").await.expect("after flush"), None);
    })
    .await;
}

#[tokio::test]
async fn dbapi_session_and_cache_unit_contracts() {
    let manager = DbapiManager::connect(&DbapiConfig::sqlite_memory())
        .await
        .expect("connect sqlite memory");
    let pool = manager.default_pool().expect("default pool");

    let sessions = DbapiSessionStore::new(pool.clone(), "custom_sessions").expect("session store");
    sessions
        .write(
            "sess-1",
            "payload-1".to_owned(),
            Duration::from_secs(60),
            &Identity::default(),
            Write::New,
        )
        .await
        .expect("write new");
    assert_eq!(
        sessions
            .read("sess-1", Duration::from_secs(60))
            .await
            .expect("read"),
        Some("payload-1".to_owned())
    );
    sessions.destroy("sess-1").await.expect("destroy");
    // Write::Existing after destroy must NOT resurrect the destroyed row.
    sessions
        .write(
            "sess-1",
            "payload-resurrect".to_owned(),
            Duration::from_secs(60),
            &Identity::default(),
            Write::Existing,
        )
        .await
        .expect("write existing after destroy");
    assert_eq!(
        sessions
            .read("sess-1", Duration::from_secs(60))
            .await
            .expect("read after destroy"),
        None
    );

    let cache =
        vaelx_laravel_dbapi::DbapiCacheStore::new(pool, "custom_cache").expect("cache store");
    assert!(
        Store::compare_and_swap(&cache, "k", None, "v1".to_owned(), Duration::from_secs(60))
            .await
            .expect("cas none->v1")
    );
    assert!(
        !Store::compare_and_swap(&cache, "k", None, "v2".to_owned(), Duration::from_secs(60))
            .await
            .expect("cas stale none->v2")
    );
    assert!(
        Store::compare_and_swap(
            &cache,
            "k",
            Some("v1"),
            "v2".to_owned(),
            Duration::from_secs(60)
        )
        .await
        .expect("cas v1->v2")
    );
    assert_eq!(
        Store::get(&cache, "k").await.expect("get"),
        Some("v2".to_owned())
    );
    assert!(Store::prune(&cache).await.expect("prune"));
}

#[tokio::test]
async fn dbapi_queue_driver_lifecycle_and_failed_jobs() {
    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_dbapi(DbapiConfig::sqlite_memory())
        .create();

    let manager = app.resolve::<DbapiManager>().await;
    let pool = manager.default_pool().expect("default pool");
    let failed = DbapiFailedJobs::new(pool.clone(), "custom_failed_jobs").expect("failed store");
    let driver = DbapiQueueDriver::new(pool, "dbapi", "custom_jobs")
        .expect("queue driver")
        .with_failed_jobs(failed.clone());

    driver
        .push(
            "emails",
            r#"{"id":"01900000-0000-7000-8000-000000000001","job":"SendWelcome"}"#.to_owned(),
            Duration::ZERO,
        )
        .await
        .expect("push immediate");
    driver
        .push(
            "emails",
            r#"{"id":"01900000-0000-7000-8000-000000000002","job":"SendLater"}"#.to_owned(),
            Duration::from_secs(60),
        )
        .await
        .expect("push delayed");

    let sizes = driver
        .sizes("emails")
        .await
        .expect("sizes")
        .expect("supported sizes");
    assert_eq!(sizes.pending, 1);
    assert_eq!(sizes.delayed, 1);
    assert_eq!(sizes.reserved, 0);

    let reserved = driver
        .reserve(&["emails".to_owned()])
        .await
        .expect("reserve")
        .expect("reserved job");
    assert_eq!(reserved.attempts(), 1);
    assert_eq!(reserved.renew().await.expect("renew"), Reservation::Held);
    assert_eq!(
        reserved.release(Duration::ZERO).await.expect("release"),
        Reservation::Held
    );
    // Releasing made it pending again.
    let sizes = driver
        .sizes("emails")
        .await
        .expect("sizes")
        .expect("supported sizes");
    assert_eq!(sizes.pending, 1);

    // Reserve second time, then fail permanently into `custom_failed_jobs`.
    let reserved = driver
        .reserve(&["emails".to_owned()])
        .await
        .expect("reserve retry")
        .expect("reserved second attempt");
    assert_eq!(reserved.attempts(), 2);
    let fail_outcome = reserved
        .fail(&laravel::Error::msg("smtp rejected recipient"))
        .await
        .expect("fail job");
    assert_eq!(fail_outcome, Failed::Kept);
    assert_eq!(failed.count().await.expect("failed count"), 1);
    let recorded = failed.all().await.expect("list failed");
    assert_eq!(recorded[0].job_id, "01900000-0000-7000-8000-000000000001");
    assert!(recorded[0].error.contains("smtp rejected recipient"));
    assert!(
        failed
            .forget("01900000-0000-7000-8000-000000000001")
            .await
            .expect("forget")
    );
    assert_eq!(failed.count().await.expect("count after forget"), 0);

    driver
        .bulk("emails", vec!["{}".to_owned(), "{}".to_owned()])
        .await
        .expect("bulk");
    let cleared = driver.clear("emails").await.expect("clear");
    assert_eq!(cleared, 3);
}

#[derive(Default)]
struct CounterService(AtomicUsize);

#[derive(Queueable)]
struct RecordInvoiceJob {
    amount: usize,
}

#[job(name = "dbapi_test.record_invoice", tries = 1)]
impl RecordInvoiceJob {
    async fn handle(self, counter: Inject<CounterService>) {
        tokio::task::yield_now().await;
        counter.0.fetch_add(self.amount, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn dbapi_laravel_queue_job_and_worker_run_on_database_driver() {
    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_services(|services| {
            services.instance(CounterService::default());
        })
        .create();

    app.scope(async || {
        RecordInvoiceJob { amount: 42 }
            .dispatch()
            .await
            .expect("dispatch job onto dbapi queue");
    })
    .await;

    let manager = app.resolve::<DbapiManager>().await;
    let pool = manager.default_pool().expect("default pool");
    let count = pool
        .fetch_scalar_async("SELECT COUNT(*) FROM jobs", QueryOptions::new())
        .await
        .expect("jobs table populated");
    assert_eq!(count, Value::I64(1));

    app.command("queue:work --stop-when-empty")
        .await
        .assert_successful();

    let counter = app.resolve::<CounterService>().await;
    assert_eq!(counter.0.load(Ordering::SeqCst), 42);

    let remaining = pool
        .fetch_scalar_async("SELECT COUNT(*) FROM jobs", QueryOptions::new())
        .await
        .expect("jobs remaining");
    assert_eq!(remaining, Value::I64(0));
}

#[tokio::test]
async fn dbapi_laravel_schedule_uses_database_cache_locks() {
    let runs = Arc::new(AtomicUsize::new(0));
    let runs_task = Arc::clone(&runs);

    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("CACHE_STORE", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_schedule(move |schedule, _| {
            schedule.use_cache("database");
            schedule
                .call(move || {
                    let runs = Arc::clone(&runs_task);
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .name("dbapi:heartbeat")
                .every_minute()
                .without_overlapping()
                .on_one_runner();
        })
        .create();

    app.command("schedule:run").await.assert_successful();
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // Same minute claim held by `on_one_runner` on DbapiCacheStore skips a second runner.
    app.command("schedule:run").await.assert_successful();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

async fn sqlite_table_exists(manager: &DbapiManager, table: &str) -> bool {
    let pool = manager.default_pool().expect("pool");
    let row = pool
        .fetch_scalar_async(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            QueryOptions::new().bind(
                neotales_dbapi::Parameter::new(
                    neotales_dbapi::DbType::Text,
                    Value::Text(table.to_owned()),
                )
                .expect("param"),
            ),
        )
        .await
        .expect("sqlite_master query");
    row == Value::I64(1)
}

fn make_audit_tags_module(enabled: bool) -> MigrationModule {
    let migrations = Migrations::new(vec![
        Migration::new(
            1,
            "create_audit_tags",
            "CREATE TABLE audit_tags (id TEXT PRIMARY KEY, tag TEXT NOT NULL)",
            Some("DROP TABLE IF EXISTS audit_tags".to_owned()),
        )
        .expect("valid migration"),
    ])
    .expect("valid collection");

    MigrationModule::new("audit_tags", "neotales-test/audit-tags/v1")
        .expect("valid module")
        .enabled(enabled)
        .depends_on("laravel_cache")
        .dialect(Dialect::Sqlite, migrations)
        .managed_objects(["audit_tags"])
}

fn build_test_registry(
    cache_enabled: bool,
    queue_enabled: bool,
    audit_enabled: bool,
) -> MigrationRegistry {
    MigrationRegistry::new("shared_schema_ledger")
        .expect("valid ledger")
        .register(laravel_sessions_module("sessions", true).expect("sessions module"))
        .expect("reg sessions")
        .register(laravel_cache_module("cache", cache_enabled).expect("cache module"))
        .expect("reg cache")
        .register(laravel_queue_module("jobs", "failed_jobs", queue_enabled).expect("queue module"))
        .expect("reg queue")
        .register(make_audit_tags_module(audit_enabled))
        .expect("reg audit_tags")
}

#[tokio::test]
async fn dbapi_conditional_migrations_toggle_and_depend_safely() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("conditional.sqlite");
    let cfg = DbapiConfig::sqlite(&db_path).auto_migrate(false);
    let manager = DbapiManager::connect(&cfg).await.expect("connect");

    // Step 1: cache enabled, audit_tags enabled (depends on cache), queue disabled.
    let reg1 = build_test_registry(true, false, true);
    let plan1 = reg1.plan(&manager, None).await.expect("plan1");
    assert_eq!(
        plan1.modules,
        vec![
            ("laravel_cache".to_owned(), ModulePlanStatus::Pending),
            ("laravel_sessions".to_owned(), ModulePlanStatus::Pending),
            ("audit_tags".to_owned(), ModulePlanStatus::Pending),
            (
                "laravel_queue".to_owned(),
                ModulePlanStatus::DisabledNotApplied
            ),
        ]
    );

    let report1 = reg1.migrate_up(&manager, None).await.expect("migrate_up 1");
    assert_eq!(
        report1.applied_modules,
        vec!["laravel_cache", "laravel_sessions", "audit_tags"]
    );
    assert_eq!(report1.skipped_disabled, vec!["laravel_queue"]);
    assert!(sqlite_table_exists(&manager, "sessions").await);
    assert!(sqlite_table_exists(&manager, "cache_locks").await);
    assert!(sqlite_table_exists(&manager, "audit_tags").await);
    assert!(!sqlite_table_exists(&manager, "jobs").await);

    // Disabling dependency while dependent remains enabled is rejected.
    let invalid_reg = build_test_registry(false, false, true);
    let err = invalid_reg
        .resolve_order()
        .expect_err("disabled dependency must fail");
    assert!(matches!(
        err,
        MigrationRegistryError::DisabledDependency { .. }
    ));

    // Step 2: disable audit_tags (must preserve existing table) and enable laravel_queue.
    let reg2 = build_test_registry(true, true, false);
    let plan2 = reg2.plan(&manager, None).await.expect("plan2");
    assert!(plan2.modules.contains(&(
        "audit_tags".to_owned(),
        ModulePlanStatus::DisabledPreviouslyApplied
    )));
    assert!(
        plan2
            .modules
            .contains(&("laravel_queue".to_owned(), ModulePlanStatus::Pending))
    );

    let report2 = reg2.migrate_up(&manager, None).await.expect("migrate_up 2");
    assert_eq!(report2.skipped_disabled, vec!["audit_tags"]);
    assert!(sqlite_table_exists(&manager, "jobs").await);
    assert!(sqlite_table_exists(&manager, "failed_jobs").await);
    assert!(sqlite_table_exists(&manager, "audit_tags").await);

    // Step 3: rollback blocked when dependent is enabled, allowed on leaf module.
    let blocked = reg1.migrate_down(&manager, None, "laravel_cache", 1).await;
    assert!(matches!(
        blocked,
        Err(MigrationRegistryError::DependentModuleActive { .. })
    ));

    reg2.migrate_down(&manager, None, "laravel_queue", 1)
        .await
        .expect("down laravel_queue");
    assert!(!sqlite_table_exists(&manager, "jobs").await);
}
