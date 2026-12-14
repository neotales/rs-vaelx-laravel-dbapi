//! Laravel `DbModel` and query-builder parity integration tests over `neotales-dbapi`.
#![cfg(feature = "sqlite")]
#![forbid(unsafe_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::Application;
use laravel::axum::Json;
use laravel::testing::MakesHttpRequests;
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::{Pool, QueryOptions, TxOptions};
use serde::Serialize;
use vaelx_laravel_dbapi::{
    DbBound, DbModel, DbapiConfig, DbapiExt, DbapiManager, FromRow, Table, load_belongs_to,
    load_has_many, transaction_with_after_commit,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, FromRow, Table)]
#[db(table = "users")]
struct User {
    #[db(primary_key)]
    id: i64,
    email: String,
    active: i64,
    created_at: Option<String>,
    updated_at: Option<String>,
    deleted_at: Option<String>,
}

impl DbModel for User {
    type Key = i64;
    const TABLE: &'static str = "users";
    const CREATED_AT: Option<&'static str> = Some("created_at");
    const UPDATED_AT: Option<&'static str> = Some("updated_at");
    const DELETED_AT: Option<&'static str> = Some("deleted_at");

    fn primary_key(&self) -> &Self::Key {
        &self.id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow, Table)]
#[db(table = "posts")]
struct Post {
    #[db(primary_key)]
    id: i64,
    user_id: i64,
    title: String,
}

impl DbModel for Post {
    type Key = i64;
    const TABLE: &'static str = "posts";

    fn primary_key(&self) -> &Self::Key {
        &self.id
    }
}

async fn setup_tables(pool: &dyn Pool) {
    pool.execute_async(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT NOT NULL UNIQUE,
            active INTEGER NOT NULL,
            created_at TEXT,
            updated_at TEXT,
            deleted_at TEXT
        )",
        QueryOptions::new(),
    )
    .await
    .unwrap();

    pool.execute_async(
        "CREATE TABLE posts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL REFERENCES users(id),
            title TEXT NOT NULL
        )",
        QueryOptions::new(),
    )
    .await
    .unwrap();
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn model_crud_pagination_soft_deletes_relations_and_after_commit() {
    let app = Application::configure()
        .replace_env(laravel::config::Env::from_iter([(
            "APP_KEY",
            "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )]))
        .with_dbapi(DbapiConfig::sqlite_memory())
        .create();
    app.boot().await.unwrap();

    let manager = app.resolve::<DbapiManager>().await;
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;

    let alice = User::create_returning(pool, row! { email: "alice@example.test", active: 1_i64 })
        .await
        .unwrap();
    let bob = User::create_returning(pool, row! { email: "bob@example.test", active: 1_i64 })
        .await
        .unwrap();
    let carol = User::create_returning(pool, row! { email: "carol@example.test", active: 0_i64 })
        .await
        .unwrap();

    assert!(alice.created_at.is_some());
    assert_eq!(
        User::find(pool, bob.id).await.unwrap().unwrap().email,
        "bob@example.test"
    );
    assert!(User::find_or_fail(pool, 999_999).await.is_err());

    // TypedCol query + pagination
    let page1 = User::query(pool)
        .where_col_eq(User::active, 1_i64)
        .order_asc("id")
        .paginate(1, 1)
        .await
        .unwrap();
    assert_eq!(page1.total, 2);
    assert_eq!(page1.last_page, 2);
    assert!(page1.has_more());
    assert_eq!(page1.items, vec![alice.clone()]);

    // Keyset cursor pagination
    let c1 = User::query(pool)
        .cursor_paginate("id", None, 2, |u| u.id)
        .await
        .unwrap();
    assert!(c1.has_more);
    assert_eq!(c1.items.len(), 2);
    let c2 = User::query(pool)
        .cursor_paginate("id", c1.next_cursor, 2, |u| u.id)
        .await
        .unwrap();
    assert!(!c2.has_more);
    assert_eq!(c2.items, vec![carol.clone()]);

    // Soft delete, scopes, restore, force_delete
    User::query(pool)
        .where_eq("id", carol.id)
        .delete()
        .await
        .unwrap();
    assert_eq!(User::query(pool).count().await.unwrap(), 2);
    assert_eq!(User::query_with_trashed(pool).count().await.unwrap(), 3);
    assert_eq!(User::query_only_trashed(pool).get().await.unwrap().len(), 1);

    User::query_with_trashed(pool)
        .where_eq("id", carol.id)
        .restore()
        .await
        .unwrap();
    assert_eq!(User::query(pool).count().await.unwrap(), 3);

    User::query(pool)
        .where_eq("id", carol.id)
        .force_delete()
        .await
        .unwrap();
    assert_eq!(User::query_with_trashed(pool).count().await.unwrap(), 2);

    // Relations (has_many + belongs_to batch loaders)
    Post::create(pool, row! { user_id: alice.id, title: "Hello" })
        .await
        .unwrap();
    Post::create(pool, row! { user_id: alice.id, title: "World" })
        .await
        .unwrap();
    Post::create(pool, row! { user_id: bob.id, title: "Bob Post" })
        .await
        .unwrap();

    let users = User::query(pool).order_asc("id").get().await.unwrap();
    let posts_by_user = load_has_many(pool, &users, "user_id", |p: &Post| p.user_id)
        .await
        .unwrap();
    assert_eq!(posts_by_user.get(&alice.id).map(Vec::len), Some(2));
    assert_eq!(posts_by_user.get(&bob.id).map(Vec::len), Some(1));

    let all_posts = Post::all(pool).await.unwrap();
    let parents = load_belongs_to::<Post, User, _>(pool, &all_posts, |p| Some(p.user_id))
        .await
        .unwrap();
    assert_eq!(
        parents.get(&alice.id).map(|u| u.email.as_str()),
        Some("alice@example.test")
    );

    // Transaction with after_commit hooks (rollback skips hooks; commit runs hooks)
    let committed = Arc::new(AtomicBool::new(false));
    let committed_flag = Arc::clone(&committed);
    let mut session = pool.acquire_async().await.unwrap();
    let res: Result<(), neotales_dbapi::DbError> =
        transaction_with_after_commit(session.as_mut(), TxOptions::default(), |_tx, hooks| {
            let flag = Arc::clone(&committed_flag);
            Box::pin(async move {
                hooks.push(move || {
                    flag.store(true, Ordering::SeqCst);
                });
                Err(neotales_dbapi::DbError::new(
                    neotales_dbapi::ErrorKind::InvalidArgument,
                ))
            })
        })
        .await;
    assert!(res.is_err());
    assert!(!committed.load(Ordering::SeqCst));

    transaction_with_after_commit(session.as_mut(), TxOptions::default(), |_tx, hooks| {
        let flag = Arc::clone(&committed_flag);
        Box::pin(async move {
            hooks.push(move || {
                flag.store(true, Ordering::SeqCst);
            });
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(committed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn route_model_binding_resolves_active_model_or_404() {
    async fn show_user(DbBound(user): DbBound<User>) -> Json<User> {
        Json(user)
    }

    let app = Application::configure()
        .replace_env(laravel::config::Env::from_iter([(
            "APP_KEY",
            "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )]))
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/users/{id}", show_user);
            });
        })
        .create();
    app.boot().await.unwrap();

    let manager = app.resolve::<DbapiManager>().await;
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;
    let user = User::create_returning(pool, row! { email: "route@example.test", active: 1_i64 })
        .await
        .unwrap();

    app.get(format!("/users/{}", user.id))
        .await
        .assert_ok()
        .assert_json(&user);

    app.get("/users/99999").await.assert_status(404);
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn write_guards_reject_missing_predicates_and_windows_on_pool_and_tx_and_restore_scopes_trashed()
 {
    use neotales_dbapi::ErrorKind;
    use neotales_dbapi::query::Expr;

    let manager = DbapiManager::connect(&DbapiConfig::sqlite_memory())
        .await
        .unwrap();
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;

    let active_a = User::create_returning(
        pool,
        row! { email: "active_a@example.test", active: 10_i64 },
    )
    .await
    .unwrap();
    let active_b = User::create_returning(
        pool,
        row! { email: "active_b@example.test", active: 20_i64 },
    )
    .await
    .unwrap();
    let trashed_a = User::create_returning(
        pool,
        row! { email: "trashed_a@example.test", active: 30_i64, deleted_at: "2026-01-01T00:00:00Z" },
    )
    .await
    .unwrap();
    let trashed_b = User::create_returning(
        pool,
        row! { email: "trashed_b@example.test", active: 40_i64, deleted_at: "2026-01-01T00:00:00Z" },
    )
    .await
    .unwrap();

    // Pool: missing caller predicates rejected on update, increment, decrement, delete, force_delete, restore.
    assert_eq!(
        User::query(pool)
            .update([("active", Expr::val(99_i64))])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool)
            .with_trashed()
            .update([("active", Expr::val(99_i64))])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool)
            .increment("active", 1)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool)
            .decrement("active", 1)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool).delete().await.unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool).force_delete().await.unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query(pool)
            .only_trashed()
            .restore()
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );

    // Pool: unsupported write windows (limit, offset, order_asc) rejected before dispatch.
    let make_windowed = |kind: usize| match kind {
        0 => User::query(pool).where_eq("id", active_a.id).limit(1),
        1 => User::query(pool).where_eq("id", active_a.id).offset(0),
        _ => User::query(pool)
            .where_eq("id", active_a.id)
            .order_asc("id"),
    };
    for kind in 0..3 {
        assert_eq!(
            make_windowed(kind)
                .update([("active", Expr::val(99_i64))])
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            make_windowed(kind)
                .increment("active", 1)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            make_windowed(kind)
                .decrement("active", 1)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            make_windowed(kind).delete().await.unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            make_windowed(kind).force_delete().await.unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            make_windowed(kind).restore().await.unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    // Filtered restore touches only trashed rows (`deleted_at IS NOT NULL`), leaving active row untouched.
    let restored_pool = User::query(pool)
        .where_in("id", [active_a.id, trashed_a.id])
        .restore()
        .await
        .unwrap();
    assert_eq!(restored_pool, 1);
    let active_after = User::find(pool, active_a.id).await.unwrap().unwrap();
    assert_eq!(active_after.active, 10);
    assert_eq!(active_after.updated_at, active_a.updated_at);
    let trashed_a_after = User::find(pool, trashed_a.id).await.unwrap().unwrap();
    assert!(trashed_a_after.deleted_at.is_none());
    assert!(User::find(pool, trashed_b.id).await.unwrap().is_none());

    // Transaction parity: rejected writes inside tx leave rows untouched and scoped restore hits only trashed_b.
    let mut session = pool.acquire_async().await.unwrap();
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    assert_eq!(
        User::query_in(&mut tx)
            .update([("active", Expr::val(777_i64))])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query_in(&mut tx)
            .where_eq("id", active_b.id)
            .limit(1)
            .delete()
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query_in(&mut tx)
            .where_eq("id", active_b.id)
            .order_desc("id")
            .increment("active", 5)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        User::query_in(&mut tx).restore().await.unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    let restored_tx = User::query_in(&mut tx)
        .where_in("id", [active_b.id, trashed_b.id])
        .restore()
        .await
        .unwrap();
    assert_eq!(restored_tx, 1);
    let active_b_in_tx = User::find_in(&mut tx, active_b.id).await.unwrap().unwrap();
    assert_eq!(active_b_in_tx.updated_at, active_b.updated_at);
    assert!(
        User::find_in(&mut tx, trashed_b.id)
            .await
            .unwrap()
            .unwrap()
            .deleted_at
            .is_none()
    );
    tx.commit_async().await.unwrap();
    drop(session);
}

#[tokio::test]
async fn cursor_pagination_prevents_overflow_and_respects_row_column_and_byte_limits() {
    use neotales_dbapi::{ErrorKind, RowLimit};

    let manager = DbapiManager::connect(&DbapiConfig::sqlite_memory())
        .await
        .unwrap();
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;

    for i in 1_i64..=5 {
        User::create(
            pool,
            row! { email: format!("c{i}@example.test"), active: i },
        )
        .await
        .unwrap();
    }

    // u64::MAX must reject cleanly without panic or wrapping `per_page + 1`.
    let err = User::query(pool)
        .cursor_paginate("id", None, u64::MAX, |u| u.id)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);

    // Above default RowLimit (1000 rows) must reject cleanly.
    let err = User::query(pool)
        .cursor_paginate("id", None, 1_001, |u| u.id)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);

    // Custom tight row limit rejects `per_page > row_limit.rows()`.
    let tight_rows = RowLimit::limit_rows(2).unwrap();
    assert_eq!(
        User::query(pool)
            .row_limit(tight_rows)
            .cursor_paginate("id", None, 3, |u| u.id)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );

    // Exact lookahead boundary: with 5 rows in table, `row_limit = 4` lets `per_page = 3` fetch 4 rows cleanly.
    let page = User::query(pool)
        .row_limit(RowLimit::limit_rows(4).unwrap())
        .cursor_paginate("id", None, 3, |u| u.id)
        .await
        .unwrap();
    assert_eq!(page.items.len(), 3);
    assert!(page.has_more);
    assert_eq!(page.next_cursor, Some(3));

    // When `row_limit = 3` and table has 5 rows, `cursor_paginate(..., 3)` must NOT widen limit to 4.
    let overflow_err = User::query(pool)
        .row_limit(RowLimit::limit_rows(3).unwrap())
        .cursor_paginate("id", None, 3, |u| u.id)
        .await
        .unwrap_err();
    assert_eq!(overflow_err.kind(), ErrorKind::Overflow);

    // Small byte or column budgets on RowLimit must never be widened.
    let tight_bytes = RowLimit::new(10, 48).unwrap();
    assert_eq!(
        User::query(pool)
            .row_limit(tight_bytes)
            .cursor_paginate("id", None, 2, |u| u.id)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Overflow
    );
    let tight_cols = RowLimit::DEFAULT.with_max_columns(2).unwrap();
    assert_eq!(
        User::query(pool)
            .row_limit(tight_cols)
            .cursor_paginate("id", None, 2, |u| u.id)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Overflow
    );
}

#[tokio::test]
async fn eager_loaders_dedup_repeated_keys_and_chunk_over_2100_distinct_keys() {
    let manager = DbapiManager::connect(&DbapiConfig::sqlite_memory())
        .await
        .unwrap();
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;

    let mut session = pool.acquire_async().await.unwrap();
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    let mut parents = Vec::with_capacity(2_150);
    let mut children = Vec::with_capacity(2_200);
    for id in 1_i64..=2_150 {
        let user = User::create_returning_in(
            &mut tx,
            row! { email: format!("u{id}@example.test"), active: 1_i64 },
        )
        .await
        .unwrap();
        let post = Post::create_returning_in(
            &mut tx,
            row! { user_id: user.id, title: format!("post-{id}") },
        )
        .await
        .unwrap();
        children.push(post.clone());
        if id <= 50 {
            // Repeated foreign key values must be deduplicated cleanly.
            children.push(post);
        }
        parents.push(user);
    }
    // Also duplicate a slice of parents for `load_has_many`.
    let mut parents_with_dups = parents.clone();
    parents_with_dups.extend_from_slice(&parents[..50]);
    tx.commit_async().await.unwrap();
    drop(session);

    let loaded_parents = load_belongs_to::<Post, User, _>(pool, &children, |p| Some(p.user_id))
        .await
        .unwrap();
    assert_eq!(loaded_parents.len(), 2_150);
    assert_eq!(
        loaded_parents.get(&2_150).map(|u| u.email.as_str()),
        Some("u2150@example.test")
    );

    let loaded_children =
        load_has_many::<User, Post, _>(pool, &parents_with_dups, "user_id", |p| p.user_id)
            .await
            .unwrap();
    assert_eq!(loaded_children.len(), 2_150);
    assert_eq!(loaded_children.get(&1).map(Vec::len), Some(1));
    assert_eq!(loaded_children.get(&2_150).map(Vec::len), Some(1));
}

#[tokio::test]
async fn auto_managed_timestamp_fields_populate_when_omitted_and_reject_explicit_duplicates() {
    use neotales_dbapi::ErrorKind;
    use vaelx_laravel_dbapi::{ModelError, ToRow};

    #[derive(Debug, Clone, ToRow)]
    #[db(table = "users")]
    struct NewUserOmittedTimestamps {
        email: String,
        active: i64,
    }

    #[derive(Debug, Clone, ToRow)]
    #[db(table = "users")]
    struct NewUserExplicitCreatedAt {
        email: String,
        active: i64,
        created_at: String,
    }

    let manager = DbapiManager::connect(&DbapiConfig::sqlite_memory())
        .await
        .unwrap();
    let pool_arc = manager.default_pool().unwrap();
    let pool = &*pool_arc;
    setup_tables(pool).await;

    let created = User::create_model_returning(
        pool,
        &NewUserOmittedTimestamps {
            email: "dto@example.test".to_owned(),
            active: 1,
        },
    )
    .await
    .unwrap();
    assert!(created.created_at.is_some());
    assert!(created.updated_at.is_some());

    let err = User::create_model(
        pool,
        &NewUserExplicitCreatedAt {
            email: "dup@example.test".to_owned(),
            active: 1,
            created_at: "2026-01-01T00:00:00Z".to_owned(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);

    let row_err = User::create(
        pool,
        row! {
            email: "dup2@example.test",
            active: 1_i64,
            updated_at: "2026-01-01T00:00:00Z"
        },
    )
    .await
    .unwrap_err();
    assert_eq!(row_err.kind(), ErrorKind::InvalidArgument);

    // Ensure failed insert left no row behind.
    assert!(matches!(
        User::find_or_fail(pool, 9999).await,
        Err(ModelError::NotFound { .. })
    ));
}
