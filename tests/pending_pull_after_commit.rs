//! A pull whose tenant update listeners fail after the claim committed doesn't consume a pending
//! tenant without delivering it.
#![allow(missing_docs)]

use laravel::{Application, event::Event, testing::prelude::*};
use laravel_tenancy::{HasPending, TenancyConfig, Tenant, lifecycle::TenantUpdated};
use std::sync::atomic::{AtomicBool, Ordering};

laravel::db::migrations!(fn migrations = "tests/migrations");

static FAIL: AtomicBool = AtomicBool::new(true);

#[laravel::test]
async fn a_failed_pull_keeps_the_pending_tenant_or_returns_it() -> laravel::Result<()> {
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
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_events(|events, _| {
            events.listen(|_event: Event<TenantUpdated>| async move {
                if FAIL.swap(false, Ordering::SeqCst) {
                    return Err(laravel::Error::msg("cache store unavailable"));
                }
                Ok(())
            });
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        Tenant::create_pending(serde_json::json!({})).await?;
        let pulled = Tenant::pull_pending_or_create(serde_json::json!({ "name": "Acme" })).await;
        if pulled.is_err() {
            let pending = <Tenant as HasPending>::only_pending().count().await?;
            assert_eq!(
                pending,
                1,
                "the pull failed ({:?}) but the pending tenant was consumed",
                pulled.err()
            );
        }
        Ok::<_, laravel::Error>(())
    })
    .await
}
