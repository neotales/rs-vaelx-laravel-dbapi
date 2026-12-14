//! Integration tests for `vaelx-laravel-dbapi`.
#![cfg(feature = "sqlite")]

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

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn cache_and_lock_operations_are_atomic_across_independent_stores_and_prune_both_tables() {
    use vaelx_laravel_dbapi::DbapiCacheStore;

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("shared-cache.sqlite");
    let cfg = DbapiConfig::sqlite(&db_path).auto_migrate(false);
    let mgr_a = DbapiManager::connect(&cfg).await.expect("connect a");
    let mgr_b = DbapiManager::connect(&cfg).await.expect("connect b");

    let store_a =
        Arc::new(DbapiCacheStore::new(mgr_a.default_pool().unwrap(), "cache").expect("cache a"));
    let store_b =
        Arc::new(DbapiCacheStore::new(mgr_b.default_pool().unwrap(), "cache").expect("cache b"));

    // Force schema initialization first before spawning races.
    assert!(store_a.get("init").await.unwrap().is_none());
    assert!(store_b.get("init").await.unwrap().is_none());

    // Multi-store `add` race on absent key: exactly 1 winner.
    let mut add_tasks = Vec::new();
    for i in 0..8 {
        let store = if i % 2 == 0 {
            Arc::clone(&store_a)
        } else {
            Arc::clone(&store_b)
        };
        add_tasks.push(tokio::spawn(async move {
            store
                .add("race-key", format!("val-{i}"), Duration::from_secs(30))
                .await
                .unwrap()
        }));
    }
    let mut add_wins = 0_usize;
    for task in add_tasks {
        if task.await.unwrap() {
            add_wins += 1;
        }
    }
    assert_eq!(add_wins, 1);

    // Multi-store `acquire_lock` race on absent lock: exactly 1 winner.
    let mut lock_tasks = Vec::new();
    for i in 0..8 {
        let store = if i % 2 == 0 {
            Arc::clone(&store_a)
        } else {
            Arc::clone(&store_b)
        };
        lock_tasks.push(tokio::spawn(async move {
            let owner = format!("worker-{i}");
            let won = store
                .acquire_lock("race-lock", &owner, Duration::from_secs(30))
                .await
                .unwrap();
            (owner, won)
        }));
    }
    let mut winners = Vec::new();
    for task in lock_tasks {
        let (owner, won) = task.await.unwrap();
        if won {
            winners.push(owner);
        }
    }
    assert_eq!(winners.len(), 1);
    let initial_owner = winners.pop().unwrap();
    assert_eq!(
        store_b.lock_owner("race-lock").await.unwrap().as_deref(),
        Some(initial_owner.as_str())
    );

    // Multi-store `compare_and_swap(..., None, ...)` race on absent key -> exactly 1 winner.
    let mut cas_tasks = Vec::new();
    for i in 0..8 {
        let store = if i % 2 == 0 {
            Arc::clone(&store_a)
        } else {
            Arc::clone(&store_b)
        };
        cas_tasks.push(tokio::spawn(async move {
            store
                .compare_and_swap(
                    "cas-absent",
                    None,
                    format!("v-{i}"),
                    Duration::from_secs(30),
                )
                .await
                .unwrap()
        }));
    }
    let mut cas_wins = 0_usize;
    for task in cas_tasks {
        if task.await.unwrap() {
            cas_wins += 1;
        }
    }
    assert_eq!(cas_wins, 1);

    // Force `race-lock` and `cas-absent` to expire in storage, then verify takeover & release semantics.
    let pool_a = mgr_a.default_pool().unwrap();
    pool_a
        .execute_async(
            "UPDATE cache_locks SET expiration = 1 WHERE k = 'race-lock'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    // Expired lock must NOT report as released even by matching owner.
    assert!(
        !store_a
            .release_lock("race-lock", &initial_owner)
            .await
            .unwrap()
    );

    // Concurrent takeover of expired lock across both stores -> exactly 1 winner.
    let mut expired_lock_tasks = Vec::new();
    for i in 0..8 {
        let store = if i % 2 == 0 {
            Arc::clone(&store_a)
        } else {
            Arc::clone(&store_b)
        };
        expired_lock_tasks.push(tokio::spawn(async move {
            let owner = format!("takeover-{i}");
            let won = store
                .acquire_lock("race-lock", &owner, Duration::from_secs(30))
                .await
                .unwrap();
            (owner, won)
        }));
    }
    let mut takeover_winners = Vec::new();
    for task in expired_lock_tasks {
        let (owner, won) = task.await.unwrap();
        if won {
            takeover_winners.push(owner);
        }
    }
    assert_eq!(takeover_winners.len(), 1);
    assert_eq!(
        store_a.lock_owner("race-lock").await.unwrap().as_deref(),
        Some(takeover_winners[0].as_str())
    );

    // `compare_and_swap(Some(cur))` respects current value & active expiry; expired entry allows `None`.
    pool_a
        .execute_async(
            "UPDATE cache SET expiration = 1 WHERE k = 'cas-absent'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    let cur_val = store_a
        .compare_and_swap(
            "cas-absent",
            Some("v-0"),
            "new".to_owned(),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert!(!cur_val);
    assert!(
        store_a
            .compare_and_swap(
                "cas-absent",
                None,
                "reborn".to_owned(),
                Duration::from_secs(30),
            )
            .await
            .unwrap()
    );
    assert!(
        !store_a
            .compare_and_swap(
                "cas-absent",
                Some("wrong"),
                "fail".to_owned(),
                Duration::from_secs(30),
            )
            .await
            .unwrap()
    );
    assert!(
        store_a
            .compare_and_swap(
                "cas-absent",
                Some("reborn"),
                "v2".to_owned(),
                Duration::from_secs(30),
            )
            .await
            .unwrap()
    );

    // `prune` deletes expired entries AND expired locks while keeping active entries & locks.
    store_a
        .put("expired-entry", "gone".to_owned(), Duration::from_secs(30))
        .await
        .unwrap();
    assert!(
        store_a
            .acquire_lock("expired-lock", "old", Duration::from_secs(30))
            .await
            .unwrap()
    );
    pool_a
        .execute_async(
            "UPDATE cache SET expiration = 1 WHERE k = 'expired-entry'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    pool_a
        .execute_async(
            "UPDATE cache_locks SET expiration = 1 WHERE k = 'expired-lock'",
            QueryOptions::new(),
        )
        .await
        .unwrap();

    store_b.prune().await.unwrap();
    let expired_cache_rows = pool_a
        .fetch_scalar_async(
            "SELECT COUNT(*) FROM cache WHERE k = 'expired-entry'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    let expired_lock_rows = pool_a
        .fetch_scalar_async(
            "SELECT COUNT(*) FROM cache_locks WHERE k = 'expired-lock'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(expired_cache_rows, Value::I64(0));
    assert_eq!(expired_lock_rows, Value::I64(0));
    assert_eq!(
        store_a.get("cas-absent").await.unwrap().as_deref(),
        Some("v2")
    );
    assert_eq!(
        store_a.lock_owner("race-lock").await.unwrap().as_deref(),
        Some(takeover_winners[0].as_str())
    );

    // `flush` removes cache entries while preserving active locks.
    store_a.flush().await.unwrap();
    assert!(store_a.get("cas-absent").await.unwrap().is_none());
    assert_eq!(
        store_a.lock_owner("race-lock").await.unwrap().as_deref(),
        Some(takeover_winners[0].as_str())
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn queue_fail_rolls_back_atomically_and_rejects_stale_or_cross_pool_settlement() {
    let cfg = DbapiConfig::sqlite_memory()
        .replace_session_driver(false)
        .replace_cache_driver(false)
        .replace_queue_driver(false);
    let mgr_a = DbapiManager::connect(&cfg).await.expect("connect a");
    let mgr_b = DbapiManager::connect(&cfg).await.expect("connect b");
    let pool_a = mgr_a.default_pool().unwrap();
    let pool_b = mgr_b.default_pool().unwrap();

    let failed_a = DbapiFailedJobs::new(Arc::clone(&pool_a), "custom_failed").expect("failed a");
    let queue_a = DbapiQueueDriver::new(Arc::clone(&pool_a), "default", "custom_jobs")
        .expect("queue a")
        .with_failed_jobs(failed_a.clone());

    queue_a
        .push(
            "default",
            r#"{"id":"job-atomic-1","ok":true}"#.to_owned(),
            Duration::ZERO,
        )
        .await
        .unwrap();
    let reserved = queue_a
        .reserve(&["default".to_owned()])
        .await
        .unwrap()
        .expect("reserved");

    // Pre-create `custom_failed` with a CHECK constraint that rejects `'boom-1'` while permitting
    // an existing `'old'` row and subsequent `'boom-2'`, forcing an atomic failure mid-tx.
    pool_a
        .execute_async(
            "CREATE TABLE IF NOT EXISTS custom_failed (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL UNIQUE,
                connection TEXT NOT NULL,
                queue TEXT NOT NULL,
                payload TEXT NOT NULL,
                error TEXT NOT NULL CHECK (error != 'boom-1'),
                failed_at INTEGER NOT NULL
            )",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    pool_a
        .execute_async(
            r#"INSERT INTO custom_failed (job_id, connection, queue, payload, error, failed_at)
               VALUES ('job-atomic-1', 'default', 'default', '{"prior":true}', 'old', 100)"#,
            QueryOptions::new(),
        )
        .await
        .unwrap();

    // `fail` MUST fail and roll back both `custom_jobs` delete AND prior `custom_failed` delete!
    assert!(reserved.fail(&laravel::Error::msg("boom-1")).await.is_err());
    let jobs_count = pool_a
        .fetch_scalar_async("SELECT COUNT(*) FROM custom_jobs", QueryOptions::new())
        .await
        .unwrap();
    let prior_err: String = pool_a
        .fetch_all_async(
            "SELECT error FROM custom_failed WHERE job_id = 'job-atomic-1'",
            QueryOptions::new(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .read("error")
        .unwrap();
    assert_eq!(jobs_count, Value::I64(1));
    assert_eq!(prior_err, "old");

    // Post-release stale handle settlement (`delete`, `renew`, `release`, `fail`) returns `Lost`.
    assert_eq!(
        reserved.release(Duration::ZERO).await.unwrap(),
        Reservation::Held
    );
    assert_eq!(reserved.renew().await.unwrap(), Reservation::Lost);
    assert_eq!(reserved.delete().await.unwrap(), Reservation::Lost);
    assert_eq!(
        reserved.release(Duration::ZERO).await.unwrap(),
        Reservation::Lost
    );
    assert_eq!(
        reserved.fail(&laravel::Error::msg("late")).await.unwrap(),
        Failed::Lost
    );
    // Job remains safely in `custom_jobs` and can be claimed again cleanly.
    let reclaimed = queue_a
        .reserve(&["default".to_owned()])
        .await
        .unwrap()
        .expect("reclaimed");
    assert_eq!(
        reclaimed
            .fail(&laravel::Error::msg("boom-2"))
            .await
            .unwrap(),
        Failed::Kept
    );
    let jobs_after = pool_a
        .fetch_scalar_async("SELECT COUNT(*) FROM custom_jobs", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(jobs_after, Value::I64(0));
    let replaced_err: String = pool_a
        .fetch_all_async(
            "SELECT error FROM custom_failed WHERE job_id = 'job-atomic-1'",
            QueryOptions::new(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .read("error")
        .unwrap();
    assert_eq!(replaced_err, "boom-2");

    // Unsupported cross-pool failed-job settlement must reject BEFORE deleting queued job.
    let cross_failed = DbapiFailedJobs::new(Arc::clone(&pool_b), "other_failed").expect("failed b");
    let cross_queue = DbapiQueueDriver::new(Arc::clone(&pool_a), "default", "cross_jobs")
        .expect("cross queue")
        .with_failed_jobs(cross_failed);
    cross_queue
        .push("default", r#"{"id":"cross-1"}"#.to_owned(), Duration::ZERO)
        .await
        .unwrap();
    let cross_reserved = cross_queue
        .reserve(&["default".to_owned()])
        .await
        .unwrap()
        .expect("cross pop");
    assert!(
        cross_reserved
            .fail(&laravel::Error::msg("split"))
            .await
            .is_err()
    );
    let cross_survives = pool_a
        .fetch_scalar_async("SELECT COUNT(*) FROM cross_jobs", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(cross_survives, Value::I64(1));
}

#[tokio::test]
async fn queue_bulk_chunks_and_enforces_payload_byte_budget_before_push_and_bulk() {
    let cfg = DbapiConfig::sqlite_memory()
        .replace_session_driver(false)
        .replace_cache_driver(false)
        .replace_queue_driver(false);
    let mgr = DbapiManager::connect(&cfg).await.expect("connect");
    let pool = mgr.default_pool().unwrap();
    let queue = DbapiQueueDriver::new(Arc::clone(&pool), "default", "bulk_jobs").expect("queue");

    let payloads_501: Vec<String> = (0..501).map(|i| format!(r#"{{"n":{i}}}"#)).collect();
    queue.bulk("batch", payloads_501).await.unwrap();
    let batch_sizes = queue.sizes("batch").await.unwrap().unwrap();
    assert_eq!(batch_sizes.pending, 501);

    let max_bytes = pool.defaults().limit.bytes();
    let oversized = "x".repeat(max_bytes);
    assert!(
        queue
            .push("oversized-q", oversized.clone(), Duration::ZERO)
            .await
            .is_err()
    );
    assert_eq!(
        queue.sizes("oversized-q").await.unwrap().unwrap().pending,
        0
    );

    let mut bad_bulk: Vec<String> = (0..502).map(|i| format!(r#"{{"ok":{i}}}"#)).collect();
    bad_bulk.push(oversized);
    assert!(queue.bulk("oversized-bulk", bad_bulk).await.is_err());
    assert_eq!(
        queue
            .sizes("oversized-bulk")
            .await
            .unwrap()
            .unwrap()
            .pending,
        0
    );
}

#[tokio::test]
async fn failed_jobs_all_is_bounded_while_page_browses_newest_first_past_1000() {
    let cfg = DbapiConfig::sqlite_memory()
        .replace_session_driver(false)
        .replace_cache_driver(false)
        .replace_queue_driver(false);
    let mgr = DbapiManager::connect(&cfg).await.expect("connect");
    let pool = mgr.default_pool().unwrap();
    let failed = DbapiFailedJobs::new(Arc::clone(&pool), "paged_failed").expect("failed");
    assert_eq!(failed.count().await.unwrap(), 0);

    {
        let mut sess = pool.acquire_async().await.unwrap();
        let mut tx = sess
            .begin_async(neotales_dbapi::TxOptions::default())
            .await
            .unwrap();
        for i in 1_i64..=1_005 {
            tx.execute_async(
                &format!(
                    "INSERT INTO paged_failed (job_id, connection, queue, payload, error, failed_at)
                     VALUES ('bulk-fail-{i:04}', 'default', 'default', '{{}}', 'err', {ts})",
                    ts = 1_000 + i
                ),
                QueryOptions::new(),
            )
            .await
            .unwrap();
        }
        tx.commit_async().await.unwrap();
    }

    assert!(failed.all().await.is_err());
    let first_page = failed.page(1, 25).await.unwrap();
    assert_eq!(first_page.len(), 25);
    assert_eq!(first_page[0].job_id, "bulk-fail-1005");
    assert_eq!(first_page[24].job_id, "bulk-fail-0981");
    let last_page = failed.page(41, 25).await.unwrap();
    assert_eq!(last_page.len(), 5);
    assert_eq!(last_page.last().unwrap().job_id, "bulk-fail-0001");
}

#[tokio::test]
async fn migrations_detect_drift_and_reject_missing_late_dialect_before_creating_any_tables() {
    let mgr_ok = DbapiManager::connect(&DbapiConfig::sqlite_memory().auto_migrate(false))
        .await
        .expect("connect");

    // 1. Missing late module dialect fails pre-check BEFORE module A writes any tables.
    let early_sqlite = MigrationModule::new("early_mod", "early/v1")
        .unwrap()
        .dialect(
            Dialect::Sqlite,
            Migrations::new(vec![
                Migration::new(1, "init_early", "CREATE TABLE early_tbl (id INT)", None).unwrap(),
            ])
            .unwrap(),
        );
    let late_pg_only = MigrationModule::new("late_pg_only", "late/v1")
        .unwrap()
        .depends_on("early_mod")
        .dialect(
            Dialect::Postgres,
            Migrations::new(vec![
                Migration::new(1, "init_pg", "CREATE TABLE pg_tbl (id INT)", None).unwrap(),
            ])
            .unwrap(),
        );
    let incomplete_reg = MigrationRegistry::new("preflight_ledger")
        .unwrap()
        .register(early_sqlite)
        .unwrap()
        .register(late_pg_only)
        .unwrap();
    let err = incomplete_reg
        .migrate_up(&mgr_ok, None)
        .await
        .expect_err("missing dialect on late module must fail before any write");
    assert!(matches!(
        err,
        MigrationRegistryError::MissingDialectMigrations {
            ref module,
            dialect: Dialect::Sqlite,
        } if module == "late_pg_only"
    ));
    assert!(!sqlite_table_exists(&mgr_ok, "early_tbl").await);
    assert!(!sqlite_table_exists(&mgr_ok, "preflight_ledger").await);

    // 2. Fingerprint drift / history drift fails `plan`.
    let mod_v1 = MigrationModule::new("drift_mod", "drift/v1")
        .unwrap()
        .dialect(
            Dialect::Sqlite,
            Migrations::new(vec![
                Migration::new(1, "init_drift", "CREATE TABLE drift_tbl (id INT)", None).unwrap(),
            ])
            .unwrap(),
        );
    MigrationRegistry::new("drift_ledger")
        .unwrap()
        .register(mod_v1)
        .unwrap()
        .migrate_up(&mgr_ok, None)
        .await
        .unwrap();

    let mod_v2_drift = MigrationModule::new("drift_mod", "drift/v2")
        .unwrap()
        .dialect(
            Dialect::Sqlite,
            Migrations::new(vec![
                Migration::new(1, "init_drift", "CREATE TABLE drift_tbl (id INT)", None).unwrap(),
            ])
            .unwrap(),
        );
    let drift_plan = MigrationRegistry::new("drift_ledger")
        .unwrap()
        .register(mod_v2_drift)
        .unwrap()
        .plan(&mgr_ok, None)
        .await;
    assert!(matches!(
        drift_plan,
        Err(MigrationRegistryError::Backend(_))
    ));
}

#[derive(Queueable)]
struct AlwaysFailJob;

#[job(name = "dbapi_test.always_fail", tries = 1)]
impl AlwaysFailJob {
    async fn handle(self) -> laravel::Result<()> {
        tokio::task::yield_now().await;
        Err(laravel::Error::msg("intentional job failure"))
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn provider_wiring_avoids_shadow_defaults_honors_explicit_discard_and_custom_failed_table() {
    use laravel::config::queue::{DatabaseFailedJobs, FailedJobs};
    use laravel::config::{Config, Env};
    use laravel::container::Registrar;
    use laravel::foundation::ServiceProvider;

    #[derive(Clone)]
    struct DiscardFailedJobsProvider;

    impl ServiceProvider for DiscardFailedJobsProvider {
        fn config(&self, config: &mut Config, _env: &Env) {
            config.queue.failed = FailedJobs::Discard;
        }

        fn register(&self, _app: &mut Registrar) {}
    }

    #[derive(Clone)]
    struct CustomFailedTableProvider(&'static str);

    impl ServiceProvider for CustomFailedTableProvider {
        fn config(&self, config: &mut Config, _env: &Env) {
            config.queue.failed = FailedJobs::Database(DatabaseFailedJobs::new().table(self.0));
        }

        fn register(&self, _app: &mut Registrar) {}
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let custom_db_path = dir.path().join("custom-wiring.sqlite");

    // 1. Custom table names and non-default connection name produce zero shadow default tables.
    let cfg = DbapiConfig::with_default(
        "app_sqlite",
        vaelx_laravel_dbapi::DbapiConnectionConfig::sqlite(&custom_db_path),
    );
    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("SESSION_DRIVER", "database")
        .with_env("SESSION_CONNECTION", "app_sqlite")
        .with_env("SESSION_TABLE", "app_sessions")
        .with_env("CACHE_STORE", "database")
        .with_env("DB_CACHE_CONNECTION", "app_sqlite")
        .with_env("DB_CACHE_TABLE", "app_cache")
        .with_env("DB_CACHE_LOCK_CONNECTION", "app_sqlite")
        .with_env("DB_CACHE_LOCK_TABLE", "app_cache_locks")
        .with_env("QUEUE_CONNECTION", "database")
        .with_env("DB_QUEUE_CONNECTION", "app_sqlite")
        .with_env("DB_QUEUE_TABLE", "app_jobs")
        .with_env("DB_QUEUE_FAILED_CONNECTION", "app_sqlite")
        .with_env("DB_QUEUE_FAILED_TABLE", "app_failed_jobs")
        .with_dbapi(cfg)
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.post("/s", |req: Request| async move {
                    req.session()?.put("k", "v");
                    Ok::<_, laravel::Error>(StatusCode::NO_CONTENT)
                });
            });
        })
        .create();
    app.boot().await.expect("boot custom app");

    app.post("/s").await.assert_status(204);
    app.scope(async || {
        laravel::cache::manager()
            .default_store()
            .unwrap()
            .put("k", &"v".to_owned(), Duration::from_secs(10))
            .await
            .unwrap();
        AlwaysFailJob.dispatch().await.unwrap();
    })
    .await;
    let _ = app.command("queue:work --stop-when-empty").await;

    let manager = app.resolve::<DbapiManager>().await;
    for expected in [
        "app_sessions",
        "app_cache",
        "app_cache_locks",
        "app_jobs",
        "app_failed_jobs",
    ] {
        assert!(
            sqlite_table_exists(&manager, expected).await,
            "expected custom table {expected}"
        );
    }
    for shadow in ["sessions", "cache", "cache_locks", "jobs", "failed_jobs"] {
        assert!(
            !sqlite_table_exists(&manager, shadow).await,
            "shadow default table {shadow} must not be created"
        );
    }

    // 2. Explicit `FailedJobs::Discard` prior to `with_dbapi` attaches no `DbapiFailedJobs` storage.
    let discard_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_providers(|providers| {
            providers.add(DiscardFailedJobsProvider);
        })
        .with_dbapi(DbapiConfig::sqlite_memory().auto_migrate(false))
        .create();
    discard_app.boot().await.expect("boot discard app");
    let discard_mgr = discard_app.resolve::<DbapiManager>().await;
    discard_app
        .scope(async || {
            AlwaysFailJob.dispatch().await.unwrap();
        })
        .await;
    let _ = discard_app.command("queue:work --stop-when-empty").await;
    assert!(sqlite_table_exists(&discard_mgr, "jobs").await);
    let remaining_jobs = discard_mgr
        .default_pool()
        .unwrap()
        .fetch_scalar_async("SELECT COUNT(*) FROM jobs", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(remaining_jobs, Value::I64(0));
    assert!(!sqlite_table_exists(&discard_mgr, "failed_jobs").await);

    // 2b. Even with `auto_migrate(true)`, explicit `Discard` persists 0 failed rows when a job fails.
    let discard_auto_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_providers(|providers| {
            providers.add(DiscardFailedJobsProvider);
        })
        .with_dbapi(DbapiConfig::sqlite_memory())
        .create();
    discard_auto_app
        .boot()
        .await
        .expect("boot discard auto app");
    discard_auto_app
        .scope(async || {
            AlwaysFailJob.dispatch().await.unwrap();
        })
        .await;
    let _ = discard_auto_app
        .command("queue:work --stop-when-empty")
        .await;
    let discard_auto_mgr = discard_auto_app.resolve::<DbapiManager>().await;
    let failed_count = discard_auto_mgr
        .default_pool()
        .unwrap()
        .fetch_scalar_async("SELECT COUNT(*) FROM failed_jobs", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(failed_count, Value::I64(0));

    // 3. Prior provider `FailedJobs::Database` table override is preserved and persists failed jobs,
    //    and connection split fails explicitly.
    let override_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_providers(|providers| {
            providers.add(CustomFailedTableProvider("dead_letters"));
        })
        .with_dbapi(DbapiConfig::sqlite_memory())
        .create();
    override_app.boot().await.expect("boot override app");
    override_app
        .scope(async || {
            AlwaysFailJob.dispatch().await.unwrap();
        })
        .await;
    override_app
        .command("queue:work --stop-when-empty")
        .await
        .assert_successful();
    let omgr = override_app.resolve::<DbapiManager>().await;
    assert!(sqlite_table_exists(&omgr, "dead_letters").await);
    let dead_count = omgr
        .default_pool()
        .unwrap()
        .fetch_scalar_async("SELECT COUNT(*) FROM dead_letters", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(dead_count, Value::I64(1));
    assert!(!sqlite_table_exists(&omgr, "failed_jobs").await);

    let mut split_cfg = DbapiConfig::sqlite_memory();
    split_cfg.connections.insert(
        "secondary".to_owned(),
        vaelx_laravel_dbapi::DbapiConnectionConfig::sqlite_memory(),
    );
    let split_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_env("DB_QUEUE_FAILED_CONNECTION", "secondary")
        .with_dbapi(split_cfg)
        .create();
    let split_res = split_app
        .scope(async || AlwaysFailJob.dispatch().await)
        .await;
    assert!(split_res.is_err());
}
