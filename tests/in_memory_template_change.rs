//! Replacing the template connection keeps an in-memory SQLite tenant database's data, and
//! every in-memory tenant database is its own.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig, TenantDatabase, connection_fingerprint,
    },
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

fn application(directory: &std::path::Path) -> Application {
    let tenants = directory.join("tenants");
    Application::configure()
        .for_testing(directory)
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.join("central.sqlite").display()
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
        .create()
}

#[laravel::test]
async fn replacing_the_template_keeps_an_in_memory_tenant_database() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path());
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        laravel_tenancy::run(&acme, async || {
            let connection = laravel_tenancy::database::tenant_connection()?;
            connection
                .query("CREATE TABLE notes (body TEXT NOT NULL)")
                .unprepared()
                .await?;
            connection
                .query("INSERT INTO notes (body) VALUES ('kept')")
                .unprepared()
                .await?;
            Ok::<_, laravel::Error>(())
        })
        .await??;

        let database = TenantDatabase::of(&acme.to_current()?)?;
        let before = connection_fingerprint(&database.connection_config()?);
        let manager = laravel::db::manager();
        let mut template = manager.configuration(&database.template)?;
        // A setting the in-memory tenant connection keeps (its pool size is always 1), so its
        // configuration changes and only its unchanged source keeps the database.
        template.acquire_timeout = std::time::Duration::from_secs(7).into();
        manager.add_connection(database.template.clone(), template);
        let after =
            connection_fingerprint(&TenantDatabase::of(&acme.to_current()?)?.connection_config()?);
        assert_ne!(before, after);

        let notes = laravel_tenancy::run(&acme, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("SELECT body FROM notes")
                .select()
                .await
                .map(|rows| rows.len())
        })
        .await?;
        assert_eq!(notes?, 1);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn in_memory_tenant_databases_are_separate() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path());
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let mut tenants = Vec::new();
        for name in ["Acme", "Globex"] {
            let tenant = create!(Tenant {
                data: Json(serde_json::json!({ "name": name, "tenancy_db_name": ":memory:" }))
            })
            .await?;
            laravel_tenancy::run(&tenant, async || {
                // Fails if another tenant's database already has the table.
                laravel_tenancy::database::tenant_connection()?
                    .query("CREATE TABLE notes (body TEXT NOT NULL)")
                    .unprepared()
                    .await
            })
            .await??;
            tenants.push(tenant);
        }
        laravel_tenancy::run(&tenants[0], async || {
            laravel_tenancy::database::tenant_connection()?
                .query("INSERT INTO notes (body) VALUES ('acme')")
                .unprepared()
                .await
        })
        .await??;
        let counts = [
            laravel_tenancy::run(&tenants[0], async || count_notes().await).await??,
            laravel_tenancy::run(&tenants[1], async || count_notes().await).await??,
        ];
        assert_eq!(counts, [1, 0]);
        Ok::<_, laravel::Error>(())
    })
    .await
}

async fn count_notes() -> laravel::Result<usize> {
    laravel_tenancy::database::tenant_connection()?
        .query("SELECT body FROM notes")
        .select()
        .await
        .map(|rows| rows.len())
}
