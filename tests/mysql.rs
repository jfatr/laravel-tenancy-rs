//! Internal writes and a database per tenant against a real MySQL server. Ignored by default:
//!
//! ```sh
//! TENANCY_TEST_MYSQL_URL=mysql://root@127.0.0.1/tenancy_central \
//!   cargo test --features database-mysql --test mysql -- --ignored --test-threads=1
//! ```
//!
//! The URL's database is wiped by each test; its user must be able to create databases.
#![cfg(feature = "database-mysql")]
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::Pipelines,
    mail::{self, MailSettings},
    maintenance::{self, MaintenanceMode},
};
use tempfile::TempDir;

laravel::db::migrations!(fn mysql_migrations = "tests/postgres_migrations");

fn url() -> String {
    std::env::var("TENANCY_TEST_MYSQL_URL").expect("TENANCY_TEST_MYSQL_URL")
}

mod tenant_schema {
    pub async fn create_notes(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
            })
            .await
    }
}

async fn setup() -> (TempDir, Application) {
    setup_with(TenancyConfig::default()).await
}

async fn setup_with(tenancy: TenancyConfig) -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "mysql")
        .with_env("DATABASE_URL", url())
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            config.set(tenancy.central_domains(["support.test"]));
        })
        .with_migrations(mysql_migrations())
        .create();
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    (directory, app)
}

/// An internal write inside a transaction whose snapshot predates another committed write
/// keeps that write (MySQL's REPEATABLE READ).
#[laravel::test]
#[ignore = "needs TENANCY_TEST_MYSQL_URL"]
async fn an_internal_write_in_an_older_snapshot_keeps_a_newer_commit() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let settings = MailSettings::new("smtp.acme.test", 587);
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        central
            .transaction(async |tx| {
                // The bug only shows under REPEATABLE READ, MySQL's default.
                let level = tx
                    .query("SELECT @@transaction_isolation")
                    .scalar::<String>()
                    .await?;
                assert_eq!(level.as_deref(), Some("REPEATABLE-READ"));
                // A plain read starts the transaction's snapshot.
                Tenant::find_tenant(acme.id.clone()).await?.unwrap();
                // Another request saves the mail settings and commits.
                app.scope(async || mail::set_mail(acme.id.clone(), &settings).await)
                    .await?;
                maintenance::put_down(acme.id.clone(), MaintenanceMode::default()).await?;
                Ok(())
            })
            .await?;
        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert_eq!(mail::mail(acme.id.clone()).await?, Some(settings.clone()));
        assert!(
            stored
                .get(maintenance::ATTRIBUTE)
                .is_some_and(|mode| !mode.is_null())
        );
        Ok::<_, laravel::Error>(())
    })
    .await
}

/// `--tenants` and `--skip-tenants` both match keys under the key column's collation
/// (case-insensitive by default), so a skipped spelling leaves its tenant out, and two spellings of
/// one key select it once.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_MYSQL_URL"]
async fn tenant_selection_follows_the_key_collation() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        for key in ["acme", "beta", "globex", "zulu"] {
            create!(Tenant {
                id: key,
                data: Json(serde_json::json!({}))
            })
            .await?;
        }
        let model = TenancyConfig::current_or_default().model;
        // 500 fillers that sort between the two spellings put them in different queries.
        let mut ids: Vec<String> = vec!["ACME".into(), "acme".into()];
        ids.extend((0..500).map(|index| format!("Z{index:03}")));
        let both = model.only(&ids, false).await?;
        assert_eq!(
            both.iter()
                .map(|tenant| tenant.id.as_str())
                .collect::<Vec<_>>(),
            ["acme"]
        );
        // `ZULU` sorts first and `beta` after the fillers: the result is still in key order.
        let mut ids: Vec<String> = vec!["ZULU".into(), "beta".into()];
        ids.extend((0..500).map(|index| format!("a{index:03}")));
        let ordered = model.only(&ids, false).await?;
        assert_eq!(
            ordered
                .iter()
                .map(|tenant| tenant.id.as_str())
                .collect::<Vec<_>>(),
            ["beta", "zulu"]
        );
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.command("tenants:list --tenants ACME globex --skip-tenants ACME")
        .await
        .assert_successful()
        .assert_output_contains("globex")
        .assert_output_missing("acme");
    Ok(())
}

/// laravel-rust retries a query on a new connection when its connection is lost: the new one must
/// be the same tenant's.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_MYSQL_URL"]
async fn a_retry_after_a_lost_connection_stays_in_the_tenant() -> laravel::Result<()> {
    let migrations = laravel_tenancy::tenant_migrations! {
        "2026_12_01_000000_create_notes" => tenant_schema::create_notes;
    };
    let database = DatabaseTenancyConfig {
        prefix: "tenancy_test_".into(),
        ..DatabaseTenancyConfig::default().migrations(migrations)
    };
    let (_directory, app) = setup_with(
        TenancyConfig::default()
            .bootstrapper(DatabaseTenancyBootstrapper::default())
            .database(database)
            .pipelines(Pipelines::multi_database()),
    )
    .await;
    app.scope(async || {
        let mut tenants = Vec::new();
        for id in ["acme", "globex"] {
            tenants.push(
                create!(Tenant {
                    id,
                    data: Json(serde_json::json!({}))
                })
                .await?,
            );
        }
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        for tenant in &tenants {
            laravel_tenancy::run(tenant, async || {
                let before = laravel::db::query!("SELECT CONNECTION_ID()")
                    .scalar::<u64>()
                    .await?
                    .unwrap();
                // Closed by the server under the pool, within the second in which it isn't pinged.
                central
                    .query(laravel::db::AssertSqlSafe(format!("KILL {before}")))
                    .unprepared()
                    .await?;
                let body = tenant.id.clone();
                laravel::db::query!("INSERT INTO notes (body) VALUES ({body})")
                    .statement()
                    .await?;
                let after = laravel::db::query!("SELECT CONNECTION_ID()")
                    .scalar::<u64>()
                    .await?
                    .unwrap();
                assert_ne!(before, after);
                Ok::<_, laravel::Error>(())
            })
            .await??;
        }
        for tenant in &tenants {
            let notes = laravel_tenancy::run(tenant, async || {
                laravel::db::query!("SELECT DATABASE() AS name, body FROM notes")
                    .select()
                    .await
            })
            .await??;
            assert_eq!(notes.len(), 1);
            assert_eq!(notes[0].try_get::<String>("body")?, tenant.id);
            assert_eq!(
                notes[0].try_get::<String>("name")?,
                format!("tenancy_test_{}", tenant.id)
            );
        }
        for tenant in tenants {
            tenant.delete().await?;
        }
        Ok(())
    })
    .await
}
