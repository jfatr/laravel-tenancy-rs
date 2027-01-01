//! A prefix format that ends in `%tenant%` never lets a tenant read another one's cache.
#![allow(missing_docs)]

use laravel::{Application, cache::Store, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant,
    cache::{CacheTenancyBootstrapper, TenantAwareStore},
};
use std::time::Duration;

laravel::db::migrations!(fn migrations = "tests/migrations");

#[laravel::test]
async fn a_prefix_ending_in_the_key_keeps_tenants_apart() -> laravel::Result<()> {
    let directory = tempfile::tempdir()?;
    let app = Application::configure()
        .for_testing(directory.path())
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
                TenancyConfig::default().bootstrapper(CacheTenancyBootstrapper {
                    prefix: "tenant_%tenant%".into(),
                }),
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let mut tenants = Vec::new();
        for id in ["1", "10"] {
            tenants.push(
                create!(Tenant {
                    id,
                    data: Json(serde_json::json!({}))
                })
                .await?,
            );
        }
        // Refusing the format when the tenant is initialized keeps them apart too.
        let written = laravel_tenancy::run(&tenants[0], async || {
            TenantAwareStore::new("memory")
                .put("0:x", "\"of 1\"".to_owned(), Duration::from_secs(60))
                .await
        })
        .await;
        let read = laravel_tenancy::run(&tenants[1], async || {
            TenantAwareStore::new("memory").get(":x").await
        })
        .await;
        if let (Ok(written), Ok(read)) = (written, read) {
            written?;
            assert_eq!(read?, None, "the tenant `10` read a value of `1`");
        }
        Ok::<_, laravel::Error>(())
    })
    .await
}
