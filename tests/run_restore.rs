//! `run` restores the tenant that was current before it, even when ending the tenant it ran for
//! fails.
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

#[laravel::test]
async fn run_restores_the_previous_tenant_when_ending_the_inner_one_fails() -> laravel::Result<()> {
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
        assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id));
        Ok::<_, laravel::Error>(())
    })
    .await
}
