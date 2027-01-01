//! The steps after `CreateDatabase` see the database name and credentials it stored, even when the
//! central connection reads from a lagging replica.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::Pipelines,
};
use std::sync::Arc;

laravel::db::migrations!(fn migrations = "tests/central_migrations");

mod tenant {
    pub async fn create_notes(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
            })
            .await
    }
}

#[laravel::test]
async fn the_created_database_is_the_migrated_one_with_a_lagging_replica() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let replica = directory.path().join("replica.sqlite");
    let databases = directory.path().join("tenants");
    std::fs::create_dir(&databases).unwrap();
    let tenants = databases.clone();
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
        .with_env("DB_STICKY", "false")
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
                        // Another name each time, so only the stored one names the database.
                        name_generator: Some(Arc::new(|_, _| {
                            format!("{}.sqlite", laravel::str::random(16))
                        })),
                        migrations: laravel_tenancy::tenant_migrations! {
                            "2026_12_01_000000_create_notes" => tenant::create_notes;
                        },
                        ..DatabaseTenancyConfig::default()
                    })
                    .pipelines(Pipelines::multi_database()),
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        // The replica stays as it was before the tenant.
        laravel::db::connection("sqlite")?
            .query(laravel::db::AssertSqlSafe(format!(
                "VACUUM INTO '{}'",
                replica.display()
            )))
            .unprepared()
            .await?;
        create!(Tenant {
            data: Json(serde_json::json!({}))
        })
        .await?;
        let tenant = Tenant::query()
            .use_write_connection()
            .first()
            .await?
            .expect("the tenant was created");
        let notes =
            laravel_tenancy::run(&tenant, async || laravel::db::table("notes").count().await)
                .await??;
        assert_eq!(notes, 0);
        Ok::<_, laravel::Error>(())
    })
    .await
}
