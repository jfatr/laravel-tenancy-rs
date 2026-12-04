//! Listeners that run before a tenant's bootstrappers use the central connection, as in v4,
//! even when the tenant is initialized inside another tenant's `run`.
#![allow(missing_docs)]

use laravel::{
    Application, container::Inject, db::Json, event::Event, model::create, testing::prelude::*,
};
use laravel_tenancy::{
    BootstrappingTenancy, InitializingTenancy, TenancyConfig, Tenant,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::{PipelineStep, Pipelines},
};
use std::sync::Mutex;

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

#[derive(Default)]
pub struct Seen(Mutex<Vec<String>>);

#[laravel::test]
async fn listeners_before_bootstrapping_use_the_central_connection_inside_another_run()
-> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let tenants = directory.path().join("tenants");
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("central.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(tenants.clone()),
                        ..DatabaseTenancyConfig::default()
                    })
                    .pipelines(Pipelines {
                        created: vec![PipelineStep::CreateDatabase],
                        ..Pipelines::multi_database()
                    }),
            );
        })
        .with_services(|services| {
            services.instance(Seen::default());
        })
        .with_events(|events, _| {
            events.listen(
                |event: Event<InitializingTenancy>, seen: Inject<Seen>| async move {
                    seen.0.lock().unwrap().push(format!(
                        "initializing {} on {}",
                        event.tenant_id(),
                        laravel::db::manager().default_connection_name()
                    ));
                },
            );
            events.listen(
                |event: Event<BootstrappingTenancy>, seen: Inject<Seen>| async move {
                    seen.0.lock().unwrap().push(format!(
                        "bootstrapping {} on {}",
                        event.tenant_id(),
                        laravel::db::manager().default_connection_name()
                    ));
                },
            );
        })
        .with_migrations(central_migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let central = laravel::db::manager().default_connection_name();
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        let globex = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Globex" }))
        })
        .await?;
        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::run(&globex, async || ()).await
        })
        .await??;

        let seen = std::mem::take(&mut *laravel::resolve::<Seen>().await?.0.lock().unwrap());
        assert!(
            seen.contains(&format!("initializing {} on {central}", globex.id))
                && seen.contains(&format!("bootstrapping {} on {central}", globex.id)),
            "{seen:?}"
        );
        Ok::<_, laravel::Error>(())
    })
    .await
}
