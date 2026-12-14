//! The `tenancy` cache store keeps every application key of a tenant apart from other tenants.
#![allow(missing_docs)]

use laravel::{
    Application, config::cache::StoreConfig, db::Json, model::create, testing::prelude::*,
    time::ToSpan,
};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantAwareStoreSettings, cache::CacheTenancyBootstrapper,
};

laravel::db::migrations!(fn migrations = "tests/migrations");

#[laravel::test]
async fn application_keys_with_any_name_are_prefixed_per_tenant_without_a_cache_prefix()
-> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("app.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(CacheTenancyBootstrapper::default()),
            );
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
            config.cache.default = "tenant".into();
            config.cache.prefix = String::new();
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        let globex = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Globex" }))
        })
        .await?;
        laravel_tenancy::run(&acme, async || {
            laravel::cache::put("_tenancy_reports", "acme report", 5.minutes()).await
        })
        .await??;
        let seen = laravel_tenancy::run(&globex, async || {
            laravel::cache::get::<String>("_tenancy_reports").await
        })
        .await??;
        assert_eq!(seen, None);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[tokio::test]
async fn short_lifetimes_and_batches_reach_only_the_active_namespace() -> laravel::Result<()> {
    use laravel::cache::Store;
    use laravel_tenancy::{
        CurrentTenant, TenancyBootstrapper,
        cache::{RedisTenancyBootstrapper, TenantAwareStore, global, redis_key},
    };
    use std::time::Duration;

    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .create();
    app.scope(async || {
        let bootstrapper = CacheTenancyBootstrapper::default();
        let store = TenantAwareStore::new("memory");
        let ttl = Duration::from_millis(500);
        let keys = ["b", "missing", "a", "b"].map(str::to_owned);
        let acme = CurrentTenant::new("acme".into(), serde_json::json!({}));
        let other = CurrentTenant::new("other".into(), serde_json::json!({}));
        bootstrapper.bootstrap(&acme).await?;
        laravel_tenancy::state::set("unrelated", vec![42; 256]);
        RedisTenancyBootstrapper {
            prefix: "redis:%tenant%:".into(),
        }
        .bootstrap(&acme)
        .await?;
        assert_eq!(redis_key("x"), "redis:acme:x");
        assert_eq!(store.increment_or_add("counter", 3, ttl).await?, 3);
        assert_eq!(store.increment_or_add("counter", 4, ttl).await?, 7);
        store.put("one", "1".into(), ttl).await?;
        assert_eq!(store.get("one").await?.as_deref(), Some("1"));
        assert!(store.add("two", "2".into(), ttl).await?);
        assert!(store.touch("two", ttl).await?);
        assert_eq!(store.get("two").await?.as_deref(), Some("2"));
        store
            .put_many(
                vec![("a".into(), "3".into()), ("b".into(), r#""hello""#.into())],
                ttl,
            )
            .await?;
        assert_eq!(store.increment("a", 1).await?, Some(4));
        let expected = vec![
            Some(r#""hello""#.into()),
            None,
            Some("4".into()),
            Some(r#""hello""#.into()),
        ];
        assert_eq!(store.many(&keys).await?, expected);
        assert_eq!(global(store.many(&keys)).await?, vec![None; 4]);
        global(store.put_many(vec![("a".into(), "8".into())], ttl)).await?;
        assert_eq!(global(store.get("a")).await?.as_deref(), Some("8"));
        assert_eq!(store.get("a").await?.as_deref(), Some("4"));
        bootstrapper.bootstrap(&other).await?;
        assert_eq!(store.many(&keys).await?, vec![None; 4]);
        bootstrapper.bootstrap(&acme).await?;
        assert_eq!(store.many(&keys).await?, expected);
        Ok(())
    })
    .await
}
