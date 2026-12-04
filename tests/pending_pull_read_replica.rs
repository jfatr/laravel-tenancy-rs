//! A pull whose tenant update listeners fail after the claim committed hands out the tenant as
//! it was committed, even when the central connection reads from a lagging replica.
#![allow(missing_docs)]

use laravel::{Application, event::Event, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, Tenant, lifecycle::TenantUpdated};
use std::sync::atomic::{AtomicBool, Ordering};

laravel::db::migrations!(fn migrations = "tests/migrations");

static FAIL: AtomicBool = AtomicBool::new(false);

#[laravel::test]
async fn a_recovered_pull_returns_the_committed_tenant_with_a_read_replica() -> laravel::Result<()>
{
    let directory = tempfile::tempdir().unwrap();
    let replica = directory.path().join("replica.sqlite");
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
        .with_env(
            "DB_READ_HOSTS",
            format!("sqlite://{}?mode=ro", replica.display()),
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
        // The replica is a snapshot taken before the pull: it lags behind the writer.
        laravel::db::connection("sqlite")?
            .query(laravel::db::sqlx::AssertSqlSafe(format!(
                "VACUUM INTO '{}'",
                replica.display()
            )))
            .unprepared()
            .await?;
        FAIL.store(true, Ordering::SeqCst);
        let pulled = Tenant::pull_pending_or_create(serde_json::json!({ "name": "Acme" })).await?;
        assert_eq!(
            pulled.data.0.get("name"),
            Some(&serde_json::json!("Acme")),
            "the pulled tenant lacks the committed attributes"
        );
        assert!(
            pulled.pending_since.is_none(),
            "the pulled tenant is still marked pending"
        );
        Ok::<_, laravel::Error>(())
    })
    .await
}
