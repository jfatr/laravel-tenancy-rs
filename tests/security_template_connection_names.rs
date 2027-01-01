//! A tenant's connection never takes the place of a template connection other tenants name in
//! `tenancy_db_connection`.
#![cfg(feature = "database-sqlite")]
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig, connection_fingerprint},
    lifecycle::Pipelines,
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

#[laravel::test]
async fn a_key_cant_replace_a_template_another_tenant_names() -> laravel::Result<()> {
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
                    .pipelines(Pipelines::multi_database()),
            );
        })
        .with_migrations(central_migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app.scope(async || {
        let manager = laravel::db::manager();
        let template = manager.configuration("sqlite")?;
        manager.add_connection("tenant_eu", template);
        let acme = create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({ "tenancy_db_connection": "tenant_eu" }))
        })
        .await?;
        laravel_tenancy::run(&acme, async || ()).await?;

        // Refused, or registered under a name that isn't the application's connection.
        if let Ok(eu) = create!(Tenant {
            id: "eu",
            data: Json(serde_json::json!({}))
        })
        .await
        {
            laravel_tenancy::run(&eu, async || ()).await.ok();
        }
        assert_eq!(
            connection_fingerprint(&manager.configuration("tenant_eu")?),
            connection_fingerprint(&manager.configuration("sqlite")?),
            "the tenant `eu` replaced the application's connection"
        );
        laravel_tenancy::run(&acme, async || ()).await
    })
    .await
}
