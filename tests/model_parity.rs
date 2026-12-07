//! Laravel `DbModel` and query-builder parity integration tests over `neotales-dbapi`.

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
