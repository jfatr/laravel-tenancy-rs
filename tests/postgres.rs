//! PostgreSQL managers and row-level security against a real server. Ignored by default:
//!
//! ```sh
//! TENANCY_TEST_POSTGRES_URL=postgres://postgres:secret@127.0.0.1/tenancy_central \
//!   cargo test --no-default-features --features database-postgres --test postgres -- --ignored --test-threads=1
//! ```
//!
//! The URL's database is wiped by each test; its user must be able to create databases, schemas
//! and roles.
#![cfg(feature = "database-postgres")]
#![allow(missing_docs)]

use laravel::{
    Application,
    db::Json,
    model::{create, model},
    testing::prelude::*,
    time::Timestamp,
};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantId,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig, PostgresSchemaManager},
    lifecycle::Pipelines,
    rls::{PostgresRlsBootstrapper, RlsConfig},
};
use tempfile::TempDir;

laravel::db::migrations!(fn postgres_migrations = "tests/postgres_migrations");

mod tenant_schema {
    pub async fn create_notes(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
                table.timestamps();
            })
            .await
    }
}

#[model]
pub struct Note {
    pub id: i64,
    pub body: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[model(hooks)]
pub struct Issue {
    pub id: i64,
    pub tenant_id: TenantId,
    pub title: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);

#[derive(Clone, Copy)]
enum Mode {
    Databases,
    Schemas,
    Rls,
}

fn url() -> String {
    std::env::var("TENANCY_TEST_POSTGRES_URL").expect("TENANCY_TEST_POSTGRES_URL")
}

fn application(directory: &TempDir, mode: Mode) -> Application {
    Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "pgsql")
        .with_env("DATABASE_URL", url())
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            let migrations = laravel_tenancy::tenant_migrations! {
                "2026_12_01_000000_create_notes" => tenant_schema::create_notes;
            };
            let database = DatabaseTenancyConfig {
                prefix: "tenancy_test_".into(),
                ..DatabaseTenancyConfig::default().migrations(migrations)
            };
            let tenancy = TenancyConfig::default().central_domains(["support.test"]);
            config.set(match mode {
                Mode::Databases => tenancy
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(database)
                    .pipelines(Pipelines::multi_database()),
                Mode::Schemas => tenancy
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(
                        database.manager(laravel::db::Driver::Postgres, PostgresSchemaManager),
                    )
                    .pipelines(Pipelines::multi_database()),
                Mode::Rls => {
                    let mut tenancy = tenancy.bootstrapper(PostgresRlsBootstrapper);
                    tenancy.rls = RlsConfig {
                        username: Some("tenancy_rls_test".into()),
                        password: Some("rls-secret-1".into()),
                        ..RlsConfig::default()
                    };
                    tenancy
                }
            });
        })
        .with_migrations(postgres_migrations())
        .create()
}

async fn setup(mode: Mode) -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, mode);
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    (directory, app)
}

async fn notes_per_tenant(app: &Application) -> laravel::Result<(u64, u64)> {
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({}))
        })
        .await?;
        let globex = create!(Tenant {
            data: Json(serde_json::json!({}))
        })
        .await?;
        laravel_tenancy::run(&acme, async || create!(Note { body: "acme" }).await).await??;
        let counts = (
            laravel_tenancy::run(&acme, async || Note::query().count().await).await??,
            laravel_tenancy::run(&globex, async || Note::query().count().await).await??,
        );
        for tenant in [acme, globex] {
            tenant.delete().await?;
        }
        Ok(counts)
    })
    .await
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_database_per_tenant() -> laravel::Result<()> {
    let (_directory, app) = setup(Mode::Databases).await;
    assert_eq!(notes_per_tenant(&app).await?, (1, 0));
    Ok(())
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_schema_per_tenant() -> laravel::Result<()> {
    let (_directory, app) = setup(Mode::Schemas).await;
    assert_eq!(notes_per_tenant(&app).await?, (1, 0));
    Ok(())
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_schema_per_tenant_is_named_after_a_string_key() -> laravel::Result<()> {
    let (_directory, app) = setup(Mode::Schemas).await;
    app.scope(async || {
        let acme = create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({}))
        })
        .await?;
        laravel_tenancy::run(&acme, async || create!(Note { body: "acme" }).await).await??;
        let schemas = laravel::db::query!(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'tenancy_test_acme'"
        )
        .select()
        .await?;
        assert_eq!(schemas.len(), 1);
        let notes = laravel::db::query!("SELECT body FROM tenancy_test_acme.notes")
            .select()
            .await?;
        assert_eq!(notes.len(), 1);
        acme.delete().await?;
        Ok(())
    })
    .await
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn row_level_security_isolates_unscoped_queries() -> laravel::Result<()> {
    let (_directory, app) = setup(Mode::Rls).await;
    app.command("tenants:rls --force").await.assert_successful();
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({}))
        })
        .await?;
        let globex = create!(Tenant {
            data: Json(serde_json::json!({}))
        })
        .await?;
        create!(Issue {
            title: "acme",
            tenant_id: acme.id.clone()
        })
        .await?;
        create!(Issue {
            title: "globex",
            tenant_id: globex.id.clone()
        })
        .await?;
        // Unscoped `query()`: the database filters by the session variable.
        let seen = laravel_tenancy::run(&acme, async || Issue::query().get().await).await??;
        assert_eq!(
            seen.iter()
                .map(|issue| issue.title.as_str())
                .collect::<Vec<_>>(),
            ["acme"]
        );
        Ok(())
    })
    .await
}
