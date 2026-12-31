//! A pipeline run for a tenant of another model than the configured one works on that tenant's
//! database, not on that of the configured model's tenant with the same key.
#![allow(missing_docs)]

mod support;

use laravel::{db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    CurrentTenant, TenancyConfig, Tenant, TenantModel,
    database::DatabaseTenancyConfig,
    lifecycle::{PipelineStep, RunTenantPipeline},
};
use std::sync::{Arc, Mutex};
use support::{Customer, migrations};

#[laravel::test]
async fn a_pipeline_keeps_to_its_tenants_model() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let seeded = Arc::new(Mutex::new(Vec::<Option<CurrentTenant>>::new()));
    let seen = seeded.clone();
    let app = laravel::Application::configure()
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
        .with_config(move |config, _| {
            let seen = seen.clone();
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .database(DatabaseTenancyConfig::default().seeder(move || {
                        seen.lock().unwrap().push(laravel_tenancy::current());
                        async { Ok(()) }
                    })),
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({ "name": "The tenant" }))
        })
        .await?;
        let customer = create!(Customer {
            id: "acme",
            name: "The customer"
        })
        .await?
        .to_current()?;
        let job = RunTenantPipeline {
            tenant: customer.clone(),
            steps: vec![PipelineStep::SeedDatabase],
        };
        laravel_tenancy::lifecycle::run_pipeline(&job.tenant, &job.steps).await?;
        let seeded = seeded.lock().unwrap();
        assert_eq!(seeded.len(), 1);
        assert_eq!(
            seeded[0].as_ref().unwrap().get_str("name"),
            Some("The customer")
        );
        assert_eq!(seeded[0].as_ref().unwrap().model(), customer.model());
        Ok::<_, laravel::Error>(())
    })
    .await
}
