//! A tenant's connection never takes the place of the application's own connections.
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
async fn a_key_cant_replace_the_template_connection() -> laravel::Result<()> {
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
                        template_tenant_connection: Some("tenant_template".into()),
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
        manager.add_connection("tenant_template", template);

        // Creating and deleting the tenant `template` used to replace and remove the connection.
        let created = create!(Tenant {
            id: "template",
            data: Json(serde_json::json!({}))
        })
        .await;
        assert!(created.is_err());
        assert_eq!(
            connection_fingerprint(&manager.configuration("tenant_template")?),
            connection_fingerprint(&manager.configuration("sqlite")?)
        );

        let acme = create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({}))
        })
        .await?;
        laravel_tenancy::run(&acme, async || ()).await
    })
    .await
}
