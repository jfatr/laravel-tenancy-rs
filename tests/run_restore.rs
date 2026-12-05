//! `run` restores the tenant that was current before it, even when ending the tenant it ran for
//! fails; `reinitialize` stays central when ending the tenant fails.
#![allow(missing_docs)]

use laravel::{
    Application, container::Inject, db::Json, event::Event, model::create, testing::prelude::*,
};
use laravel_tenancy::{EndingTenancy, TenancyConfig, Tenant, TenantId};
use std::sync::Mutex;

laravel::db::migrations!(fn migrations = "tests/migrations");

/// The tenant whose `EndingTenancy` listener fails.
#[derive(Default)]
pub struct FailEnding(Mutex<Option<TenantId>>);

async fn setup() -> (tempfile::TempDir, Application) {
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
        .with_services(|services| {
            services.instance(FailEnding::default());
        })
        .with_events(|events, _| {
            events.listen(
                |event: Event<EndingTenancy>, fail: Inject<FailEnding>| async move {
                    if fail.0.lock().unwrap().as_deref() == Some(event.tenant_id()) {
                        return Err(laravel::abort_with(500, "ending failed"));
                    }
                    Ok(())
                },
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

#[laravel::test]
async fn run_restores_the_previous_tenant_when_ending_the_inner_one_fails() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        let globex = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Globex" }))
        })
        .await?;
        laravel_tenancy::initialize(&acme).await?;
        *laravel::resolve::<FailEnding>().await?.0.lock().unwrap() = Some(globex.id.clone());

        let result = laravel_tenancy::run(&globex, async || ()).await;

        assert!(result.is_err());
        assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id.clone()));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn reinitialize_stays_central_when_ending_fails() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        laravel_tenancy::initialize(&acme).await?;
        *laravel::resolve::<FailEnding>().await?.0.lock().unwrap() = Some(acme.id.clone());

        let result = laravel_tenancy::reinitialize().await;

        assert!(result.is_err());
        assert_eq!(laravel_tenancy::tenant_id(), None);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn reinitialize_inside_a_transaction_works_with_a_one_connection_pool() -> laravel::Result<()>
{
    use laravel::time::ToSpan;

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
        .with_env("DB_MAX_CONNECTIONS", "1")
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
            let sqlite = config.database.connections.remove("sqlite").unwrap();
            config
                .database
                .connections
                .insert("sqlite".into(), sqlite.acquire_timeout(2.seconds()));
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
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;

        let reinitialized = central
            .transaction(async |_| laravel_tenancy::reinitialize().await)
            .await;

        assert!(reinitialized.is_ok(), "{reinitialized:?}");
        assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id.clone()));
        Ok::<_, laravel::Error>(())
    })
    .await
}

/// An application whose central pool has one connection, waiting `acquire_timeout` for it.
async fn one_connection_app(
    directory: &tempfile::TempDir,
    acquire_timeout: laravel::time::Span,
) -> Application {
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
        .with_env("DB_MAX_CONNECTIONS", "1")
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
            let sqlite = config.database.connections.remove("sqlite").unwrap();
            config
                .database
                .connections
                .insert("sqlite".into(), sqlite.acquire_timeout(acquire_timeout));
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app
}

#[laravel::test]
async fn reinitialize_inside_a_transaction_works_with_a_short_acquire_timeout()
-> laravel::Result<()> {
    use laravel::time::ToSpan;

    let directory = tempfile::tempdir().unwrap();
    let app = one_connection_app(&directory, 500.milliseconds()).await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;

        let reinitialized = central
            .transaction(async |_| laravel_tenancy::reinitialize().await)
            .await;

        assert!(reinitialized.is_ok(), "{reinitialized:?}");
        assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id.clone()));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn reinitialize_with_a_busy_pool_keeps_rolled_back_writes_out_of_the_context()
-> laravel::Result<()> {
    use laravel::time::ToSpan;

    let directory = tempfile::tempdir().unwrap();
    let app = one_connection_app(&directory, 3.seconds()).await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;

        let saved = central
            .transaction(async |_| {
                let mut values = serde_json::Map::new();
                values.insert("tenancy_note".into(), serde_json::json!("uncommitted"));
                TenancyConfig::current_or_default()
                    .model
                    .write_internal(acme.id.clone(), values)
                    .await?;
                laravel_tenancy::reinitialize().await?;
                Err::<(), _>(laravel::abort_with(500, "rolled back"))
            })
            .await;

        assert_eq!(saved.unwrap_err().to_string(), "rolled back");
        let stored = <Tenant as laravel_tenancy::TenantModel>::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        assert!(stored.data.0.get("tenancy_note").is_none());
        let note = laravel_tenancy::current().and_then(|tenant| tenant.internal("note").cloned());
        assert_eq!(note, None);
        Ok::<_, laravel::Error>(())
    })
    .await
}
