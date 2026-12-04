//! A disk tenant database in a directory whose name looks like the in-memory flag of the SQLite
//! options still follows its template connection when the template is replaced at runtime.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig, TenantDatabase},
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

#[laravel::test]
async fn a_disk_database_in_an_in_memory_flag_directory_follows_template() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let tenants = directory.path().join("in_memory: true");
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
        .with_migrations(central_migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        laravel_tenancy::run(&acme, async || ()).await?;

        let database = TenantDatabase::of(&acme.to_current()?)?;
        let manager = laravel::db::manager();
        let mut template = manager.configuration(&database.template)?;
        template.max_connections = 3;
        manager.add_connection(database.template.clone(), template);

        let max_connections = laravel_tenancy::run(&acme, async || {
            let name = laravel_tenancy::database::tenant_connection_name().unwrap();
            laravel::db::manager()
                .configuration(&name)
                .map(|config| config.max_connections)
        })
        .await??;
        assert_eq!(max_connections, 3);
        Ok::<_, laravel::Error>(())
    })
    .await
}
