//! The `tenants:*` commands read their tenants a few at a time, and list domains without one query
//! per tenant.
#![cfg(any(feature = "database-sqlite", feature = "database-mysql"))]
#![allow(missing_docs)]

use laravel::{Application, db::Json, event::Event, model::create, testing::prelude::*};
use laravel_tenancy::{Domain, TenancyConfig, Tenant, maintenance::TenantMaintenanceModeDisabled};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// The tenants brought up; the first one deletes the last tenant.
#[derive(Default)]
struct BroughtUp(AtomicUsize);

const TENANTS: usize = 250;

fn key(index: usize) -> String {
    format!("tenant-{index:03}")
}

async fn migrated(
    application: laravel::foundation::ApplicationBuilder,
    brought_up: Arc<BroughtUp>,
) -> Application {
    let app = application
        .with_env("APP_URL", "http://support.test")
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_events(move |events, _| {
            let brought_up = brought_up.clone();
            events.listen(move |_event: Event<TenantMaintenanceModeDisabled>| {
                let first = brought_up.0.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    if first {
                        Tenant::query()
                            .filter(Tenant::id.eq(key(TENANTS - 1)))
                            .delete()
                            .await?;
                    }
                    Ok(())
                }
            });
        })
        .create();
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    app
}

async fn tenant(id: String) -> laravel::Result<Tenant> {
    create!(Tenant {
        id: id,
        data: Json(serde_json::json!({}))
    })
    .await
}

#[cfg(feature = "database-sqlite")]
mod sqlite {
    use super::*;

    laravel::db::migrations!(fn migrations = "tests/migrations");

    async fn setup(brought_up: Arc<BroughtUp>) -> (tempfile::TempDir, Application) {
        let directory = tempfile::tempdir().unwrap();
        let application = Application::configure()
            .for_testing(directory.path())
            .with_env("DB_CONNECTION", "sqlite")
            .with_env(
                "DATABASE_URL",
                format!(
                    "sqlite://{}?mode=rwc",
                    directory.path().join("app.sqlite").display()
                ),
            )
            .with_migrations(migrations());
        let app = migrated(application, brought_up).await;
        app.scope(async || {
            for index in 0..TENANTS {
                tenant(key(index)).await?;
            }
            Ok::<_, laravel::Error>(())
        })
        .await
        .unwrap();
        (directory, app)
    }

    #[laravel::test]
    async fn listing_tenants_reads_their_domains_together() -> laravel::Result<()> {
        let (_directory, app) = setup(Arc::default()).await;
        let queries = Arc::new(AtomicUsize::new(0));
        let counted = queries.clone();
        app.scope(async || {
            Domain::create_for(key(7), "seven.test").await?;
            Domain::create_for(key(8), "eight.test").await?;
            Domain::create_for(key(7), "also-seven.test").await?;
            Tenant::create_pending(serde_json::json!({ "name": "Pending" })).await?;
            laravel::db::listen(move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
            });
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("tenants:list")
            .await
            .assert_successful()
            .assert_error_output_contains("Listing 250 tenants.")
            .assert_output_contains("id: tenant-007  seven.test / also-seven.test")
            .assert_output_contains("id: tenant-008  eight.test")
            .assert_output_contains("id: tenant-249");
        assert!(queries.load(Ordering::SeqCst) < 10, "{queries:?} queries");
        Ok(())
    }

    #[laravel::test]
    async fn a_tenant_deleted_while_a_command_runs_is_left_out() -> laravel::Result<()> {
        let brought_up = Arc::new(BroughtUp::default());
        let (_directory, app) = setup(brought_up.clone()).await;
        app.command("tenants:up").await.assert_successful();
        assert_eq!(brought_up.0.load(Ordering::SeqCst), TENANTS - 1);
        Ok(())
    }
}

/// ```sh
/// TENANCY_TEST_MYSQL_URL=mysql://root@127.0.0.1/tenancy_central \
///   cargo test --features database-mysql --test core_command_selection -- --ignored
/// ```
#[cfg(feature = "database-mysql")]
mod mysql {
    use super::*;

    laravel::db::migrations!(fn migrations = "tests/postgres_migrations");

    /// A case-insensitive collation lets a domain spell its tenant's key otherwise.
    #[laravel::test]
    #[ignore = "needs TENANCY_TEST_MYSQL_URL"]
    async fn listing_tenants_matches_domains_by_the_key_collation() -> laravel::Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let url = std::env::var("TENANCY_TEST_MYSQL_URL").expect("TENANCY_TEST_MYSQL_URL");
        let application = Application::configure()
            .for_testing(directory.path())
            .with_env("DB_CONNECTION", "mysql")
            .with_env("DATABASE_URL", url)
            .with_migrations(migrations());
        let app = migrated(application, Arc::default()).await;
        app.scope(async || {
            tenant("acme".into()).await?;
            tenant("globex".into()).await?;
            Domain::create_for("acme".into(), "one.test").await?;
            Domain::create_for("ACME".into(), "two.test").await?;
            Domain::create_for("globex".into(), "three.test").await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("tenants:list")
            .await
            .assert_successful()
            .assert_output_contains("id: acme  one.test / two.test")
            .assert_output_contains("id: globex  three.test");
        Ok(())
    }
}
