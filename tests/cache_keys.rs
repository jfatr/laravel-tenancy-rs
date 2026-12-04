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
