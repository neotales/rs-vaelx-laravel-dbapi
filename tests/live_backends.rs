#![allow(missing_docs)]
#![cfg(any(feature = "postgres", feature = "mysql", feature = "mssql"))]

use std::time::Duration;

use laravel::cache::Store;
use laravel::session::{Identity, SessionStore, Write};
use neotales_dbapi::Dialect;
use neotales_migration::{Migration, Migrations};
use vaelx_laravel_dbapi::{
    DbapiCacheStore, DbapiConfig, DbapiManager, DbapiSessionStore, MigrationModule,
    MigrationRegistry, ModulePlanStatus,
};

fn test_module() -> MigrationModule {
    let sqlite_up = Migration::new(
        1,
        "live_probe",
        "CREATE TABLE vael_live_mig_probe (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
        Some("DROP TABLE vael_live_mig_probe".to_owned()),
    )
    .unwrap();
    let pg_up = Migration::new(
        1,
        "live_probe",
        "CREATE TABLE \"public\".\"vael_live_mig_probe\" (id BIGINT PRIMARY KEY, label TEXT NOT NULL)",
        Some("DROP TABLE \"public\".\"vael_live_mig_probe\"".to_owned()),
    )
    .unwrap();
    let mysql_up = Migration::new(
        1,
        "live_probe",
        "CREATE TABLE vael_live_mig_probe (id BIGINT PRIMARY KEY, label VARCHAR(64) NOT NULL)",
        Some("DROP TABLE vael_live_mig_probe".to_owned()),
    )
    .unwrap();
    let sqlserver_up = Migration::new(
        1,
        "live_probe",
        "CREATE TABLE dbo.vael_live_mig_probe (id BIGINT PRIMARY KEY, label NVARCHAR(64) NOT NULL)",
        Some("DROP TABLE dbo.vael_live_mig_probe".to_owned()),
    )
    .unwrap();

    MigrationModule::new("live_probe", "live_probe/v1")
        .unwrap()
        .enabled(true)
        .managed_objects(["vael_live_mig_probe"])
        .dialect(Dialect::Sqlite, Migrations::new(vec![sqlite_up]).unwrap())
        .dialect(Dialect::Postgres, Migrations::new(vec![pg_up]).unwrap())
        .dialect(
            Dialect::MySql,
            Migrations::new(vec![mysql_up.clone()]).unwrap(),
        )
        .dialect(Dialect::MariaDb, Migrations::new(vec![mysql_up]).unwrap())
        .dialect(Dialect::Mssql, Migrations::new(vec![sqlserver_up]).unwrap())
}

async fn exercise_live_backend(label: &str, cfg: DbapiConfig, expected_dialect: Dialect) {
    let manager = DbapiManager::connect(&cfg)
        .await
        .unwrap_or_else(|e| panic!("[{label}] connect failed: {e}"));
    let pool = manager.default_pool().expect("default pool");
    assert_eq!(pool.dialect(), Some(expected_dialect));

    // 1. Session Store (tests PG upsert, MySQL ON DUPLICATE KEY, MSSQL MERGE WITH HOLDLOCK)
    let sessions = DbapiSessionStore::new(pool.clone(), "live_sessions").expect("session store");
    sessions
        .write(
            "live-sess-1",
            "payload-one".to_owned(),
            Duration::from_secs(60),
            &Identity::default(),
            Write::New,
        )
        .await
        .unwrap_or_else(|e| panic!("[{label}] session write New failed: {e}"));
    sessions
        .write(
            "live-sess-1",
            "payload-two".to_owned(),
            Duration::from_secs(60),
            &Identity::default(),
            Write::Existing,
        )
        .await
        .unwrap_or_else(|e| panic!("[{label}] session write Existing failed: {e}"));
    assert_eq!(
        sessions
            .read("live-sess-1", Duration::from_secs(60))
            .await
            .expect("session read"),
        Some("payload-two".to_owned())
    );
    sessions
        .destroy("live-sess-1")
        .await
        .expect("session destroy");
    assert_eq!(
        sessions
            .read("live-sess-1", Duration::from_secs(60))
            .await
            .expect("session after destroy"),
        None
    );

    // 2. Cache Store (tests atomic compare_and_swap + increment + prune across dialects)
    let cache = DbapiCacheStore::new(pool, "live_cache").expect("cache store");
    exercise_cache_and_migrations(&manager, &cache, expected_dialect, label).await;
}

async fn exercise_cache_and_migrations(
    manager: &DbapiManager,
    cache: &DbapiCacheStore,
    expected_dialect: Dialect,
    label: &str,
) {
    assert!(
        Store::compare_and_swap(cache, "k1", None, "v1".to_owned(), Duration::from_secs(60))
            .await
            .unwrap_or_else(|e| panic!("[{label}] cache CAS None->v1 failed: {e}"))
    );
    assert!(
        !Store::compare_and_swap(cache, "k1", None, "vX".to_owned(), Duration::from_secs(60))
            .await
            .expect("cache CAS stale None->vX")
    );
    assert!(
        Store::compare_and_swap(
            cache,
            "k1",
            Some("v1"),
            "v2".to_owned(),
            Duration::from_secs(60)
        )
        .await
        .expect("cache CAS v1->v2")
    );
    assert_eq!(
        Store::get(cache, "k1").await.expect("cache get"),
        Some("v2".to_owned())
    );
    assert!(
        Store::add(cache, "cnt", "10".to_owned(), Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert_eq!(Store::increment(cache, "cnt", 5).await.unwrap(), Some(15));
    assert!(Store::forget(cache, "k1").await.unwrap());
    Store::flush(cache).await.unwrap();

    // 3. MigrationRegistry plan -> up -> inspect(UpToDate) -> down -> plan(Pending)
    let mut reg = MigrationRegistry::new("live_mig_history").expect("registry");
    #[cfg(feature = "mysql")]
    if expected_dialect == Dialect::MySql {
        let mysql_pool = manager.mysql_pool(None).expect("mysql pool");
        let row = neotales_dbapi::Pool::fetch_one_async(
            mysql_pool.as_ref(),
            "SELECT DATABASE() AS db_name",
            neotales_dbapi::QueryOptions::new(),
        )
        .await
        .expect("query DATABASE()");
        let db_name: String = row.read("db_name").expect("db_name");
        reg = reg.mysql_database(db_name);
    }
    #[cfg(not(feature = "mysql"))]
    let _ = expected_dialect;
    #[cfg(not(feature = "mysql"))]
    let _ = &mut reg;
    reg.register_mut(test_module()).expect("register module");

    let plan_before = reg.plan(manager, None).await.expect("plan before");
    assert_eq!(
        plan_before.modules,
        vec![("live_probe".to_owned(), ModulePlanStatus::Pending)]
    );
    reg.migrate_up(manager, None).await.expect("migrate up");
    let plan_after = reg.plan(manager, None).await.expect("plan after");
    assert_eq!(
        plan_after.modules,
        vec![("live_probe".to_owned(), ModulePlanStatus::UpToDate)]
    );
    reg.migrate_down(manager, None, "live_probe", 1)
        .await
        .expect("migrate down");
    let plan_down = reg.plan(manager, None).await.expect("plan down");
    assert_eq!(
        plan_down.modules,
        vec![("live_probe".to_owned(), ModulePlanStatus::Pending)]
    );
}

#[tokio::test]
async fn live_postgres_mysql_mssql_dbapi_contracts_work() {
    #[allow(unused_mut)]
    let mut ran_any = false;

    #[cfg(feature = "postgres")]
    if let Ok(url) = std::env::var("VAEL_TEST_POSTGRES_URL") {
        ran_any = true;
        let cfg = DbapiConfig::postgres_url(&url).expect("pg url");
        exercise_live_backend("postgres", cfg, Dialect::Postgres).await;
    }

    #[cfg(feature = "mysql")]
    if let Ok(url) = std::env::var("VAEL_TEST_MYSQL_URL") {
        ran_any = true;
        let cfg = DbapiConfig::mysql_url(&url).expect("mysql url");
        exercise_live_backend("mysql", cfg, Dialect::MySql).await;
    }

    #[cfg(feature = "mssql")]
    if let Ok(url) = std::env::var("VAEL_TEST_MSSQL_URL") {
        ran_any = true;
        let cfg = DbapiConfig::mssql_url(&url).expect("mssql url");
        exercise_live_backend("mssql", cfg, Dialect::Mssql).await;
    }

    if !ran_any {
        eprintln!(
            "skipping live_backends: none of VAEL_TEST_POSTGRES_URL / VAEL_TEST_MYSQL_URL / VAEL_TEST_MSSQL_URL set"
        );
    }
}
