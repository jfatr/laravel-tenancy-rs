//! Two tenants with long keys never share a PostgreSQL database or schema. Ignored by default, as `tests/postgres.rs`:
//!
//! ```sh
//! TENANCY_TEST_POSTGRES_URL=postgres://postgres:secret@127.0.0.1/tenancy_central \
//!   cargo test --no-default-features --features database-postgres \
//!   --test security_postgres_long_names -- --ignored --test-threads=1
//! ```
#![cfg(feature = "database-postgres")]
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig, PostgresSchemaManager},
    lifecycle::{PipelineStep, Pipelines},
};
use tempfile::TempDir;

laravel::db::migrations!(fn postgres_migrations = "tests/postgres_migrations");

fn url() -> String {
    std::env::var("TENANCY_TEST_POSTGRES_URL").expect("TENANCY_TEST_POSTGRES_URL")
}

async fn setup(url: String, tenancy: TenancyConfig) -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        // Production doesn't check that a tenant's database exists.
        .with_env("APP_ENV", "production")
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "pgsql")
        .with_env("DATABASE_URL", url)
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            config.set(tenancy.central_domains(["support.test"]));
        })
        .with_migrations(postgres_migrations())
        .create();
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    (directory, app)
}

fn databases(database: DatabaseTenancyConfig) -> TenancyConfig {
    TenancyConfig::default()
        .bootstrapper(DatabaseTenancyBootstrapper::default())
        .database(DatabaseTenancyConfig {
            prefix: "tenancy_test_".into(),
            ..database
        })
        .pipelines(Pipelines {
            created: vec![PipelineStep::CreateDatabase],
            ..Pipelines::multi_database()
        })
}

/// PostgreSQL cuts longer names to 63 bytes, so two long keys could name one database or schema.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn long_keys_never_share_a_database_or_schema() -> laravel::Result<()> {
    for schemas in [false, true] {
        let database = DatabaseTenancyConfig::default();
        let database = if schemas {
            database.manager(laravel::db::Driver::Postgres, PostgresSchemaManager)
        } else {
            database
        };
        let (_directory, app) = setup(url(), databases(database)).await;
        app.scope(async || {
            // The victim's name is exactly the 63 bytes PostgreSQL keeps of the intruder's.
            let key = "k".repeat(63 - "tenancy_test_".len());
            let victim = create!(Tenant {
                id: key.clone(),
                data: Json(serde_json::json!({}))
            })
            .await?;
            let created = create!(Tenant {
                id: format!("{key}2"),
                data: Json(serde_json::json!({}))
            })
            .await;
            assert!(created.is_err());
            let intruder = Tenant::find_tenant(format!("{key}2")).await?.unwrap();
            let reached = laravel_tenancy::run(&intruder, async || {
                laravel::db::query!("SELECT current_database() || '.' || current_schema()")
                    .scalar::<String>()
                    .await
            })
            .await;
            println!("run: {reached:?}");
            let deleted = intruder.delete().await;
            println!("delete: {deleted:?}");
            let kept = laravel_tenancy::database::TenantDatabase::of(&victim.to_current()?)?;
            let kept = kept.manager.database_exists(&kept).await?;
            victim.delete().await.ok();
            assert!(kept, "deleting the intruder dropped the victim's data");
            assert!(!matches!(reached, Ok(Ok(_))), "{reached:?}");
            Ok::<_, laravel::Error>(())
        })
        .await?;
    }
    Ok(())
}
