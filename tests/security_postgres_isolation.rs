//! One tenant can't reach another's PostgreSQL data. Ignored by default, as `tests/postgres.rs`:
//!
//! ```sh
//! TENANCY_TEST_POSTGRES_URL=postgres://postgres:secret@127.0.0.1/tenancy_central \
//!   cargo test --no-default-features --features database-postgres \
//!   --test security_postgres_isolation -- --ignored --test-threads=1
//! ```
#![cfg(feature = "database-postgres")]
#![allow(missing_docs)]

use laravel::{
    Application,
    db::{AssertSqlSafe, Connection, Json},
    model::create,
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig,
        PermissionControlledPostgresDatabaseManager, TenantDatabase,
    },
    lifecycle::{PipelineStep, Pipelines},
    rls::{PostgresRlsBootstrapper, RlsConfig},
};
use std::sync::Arc;
use tempfile::TempDir;

laravel::db::migrations!(fn postgres_migrations = "tests/postgres_migrations");

const PASSWORD: &str = "tenant-password-1";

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

async fn exec(connection: &Connection, sql: String) -> laravel::Result<()> {
    connection.query(AssertSqlSafe(sql)).unprepared().await?;
    Ok(())
}

/// The row of a tenant whose database couldn't be created stays, so its key must not resolve to
/// another tenant's database when the connection URL is read.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_key_is_never_read_as_another_tenants_database() -> laravel::Result<()> {
    let (_directory, app) = setup(url(), databases(DatabaseTenancyConfig::default())).await;
    app.scope(async || {
        let acme = create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({}))
        })
        .await?;
        for key in [
            "/../tenancy_test_acme",
            "%61cme",
            "ac\tme",
            "/%2e%2e/tenancy_test_acme",
        ] {
            let created = create!(Tenant {
                id: key,
                data: Json(serde_json::json!({}))
            })
            .await;
            assert!(created.is_err(), "{key:?}");
            let intruder = Tenant::find_tenant(key.to_owned()).await?.unwrap();
            let reached = laravel_tenancy::run(&intruder, async || {
                laravel::db::query!("SELECT current_database()::text")
                    .scalar::<String>()
                    .await
            })
            .await;
            assert!(!matches!(reached, Ok(Ok(_))), "{key:?}: {reached:?}");
        }
        acme.delete().await
    })
    .await
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_tenant_role_connects_to_its_own_database_only() -> laravel::Result<()> {
    let (_directory, app) = setup(
        url(),
        databases(DatabaseTenancyConfig::default().manager(
            laravel::db::Driver::Postgres,
            PermissionControlledPostgresDatabaseManager,
        )),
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
        let acme = Tenant::find_tenant("acme".to_owned()).await?.unwrap();
        let mut database = TenantDatabase::of(&acme.to_current()?)?;
        let own = laravel::db::manager().connect(database.connection_config()?)?;
        assert!(own.query("SELECT 1 AS one").select().await.is_ok());
        own.disconnect();
        database.name = "tenancy_test_globex".into();
        let other = laravel::db::manager().connect(database.connection_config()?)?;
        let reached = other.query("SELECT 1 AS one").select().await;
        other.disconnect();
        for id in ["acme", "globex"] {
            Tenant::find_tenant(id.to_owned())
                .await?
                .unwrap()
                .delete()
                .await?;
        }
        assert!(reached.is_err(), "acme's role reached globex's database");
        Ok(())
    })
    .await
}

/// `tenants:rls` grants the role access to a table with a policy, so it must not take the policy
/// alone as proof that row-level security is on.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn tenants_rls_enables_row_level_security_again() -> laravel::Result<()> {
    let mut tenancy = TenancyConfig::default().bootstrapper(PostgresRlsBootstrapper);
    tenancy.rls = RlsConfig {
        username: Some("tenancy_rls_test".into()),
        password: Some("rls-secret-1".into()),
        ..RlsConfig::default()
    };
    let (_directory, app) = setup(url(), tenancy).await;
    app.command("tenants:rls").await.assert_successful();
    app.scope(async || {
        let central = laravel::db::connection("pgsql")?;
        exec(
            &central,
            "ALTER TABLE issues DISABLE ROW LEVEL SECURITY; \
             ALTER TABLE issues NO FORCE ROW LEVEL SECURITY"
                .into(),
        )
        .await
    })
    .await?;
    app.command("tenants:rls").await.assert_successful();
    app.scope(async || {
        for id in ["acme", "globex"] {
            create!(Tenant {
                id,
                data: Json(serde_json::json!({}))
            })
            .await?;
            laravel::db::query!("INSERT INTO issues (tenant_id, title) VALUES ({id}, {id})")
                .statement()
                .await?;
        }
        let acme = Tenant::find_tenant("acme".to_owned()).await?.unwrap();
        let seen = laravel_tenancy::run(&acme, async || {
            laravel::db::query!("SELECT string_agg(tenant_id, ',' ORDER BY tenant_id) FROM issues")
                .scalar::<String>()
                .await
        })
        .await??;
        assert_eq!(seen.as_deref(), Some("acme"));
        let forced = laravel::db::query!(
            "SELECT relforcerowsecurity FROM pg_class WHERE relname = 'issues'"
        )
        .scalar::<bool>()
        .await?;
        assert_eq!(forced, Some(true));
        Ok(())
    })
    .await
}

/// An error reaches logs and error trackers.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_role_that_cant_be_created_keeps_its_password_out_of_the_error() -> laravel::Result<()> {
    // A role that may create databases but no roles.
    let (_directory, app) = setup(url(), TenancyConfig::default()).await;
    app.scope(async || {
        let central = laravel::db::connection("pgsql")?;
        exec(
            &central,
            "DROP DATABASE IF EXISTS tenancy_test_limited; \
             "
            .into(),
        )
        .await?;
        exec(
            &central,
            "DROP ROLE IF EXISTS tenancy_limited_test; \
             CREATE ROLE tenancy_limited_test LOGIN CREATEDB PASSWORD 'limited'; \
             GRANT ALL ON SCHEMA public TO tenancy_limited_test"
                .into(),
        )
        .await?;
        exec(
            &central,
            "CREATE DATABASE tenancy_test_limited OWNER tenancy_limited_test".into(),
        )
        .await
    })
    .await?;
    let mut limited = url::Url::parse(&url()).unwrap();
    limited.set_username("tenancy_limited_test").unwrap();
    limited.set_password(Some("limited")).unwrap();
    limited.set_path("/tenancy_test_limited");

    let mut tenancy = databases(DatabaseTenancyConfig {
        password_generator: Arc::new(|_| PASSWORD.into()),
        ..DatabaseTenancyConfig::default().manager(
            laravel::db::Driver::Postgres,
            PermissionControlledPostgresDatabaseManager,
        )
    });
    tenancy.rls = RlsConfig {
        username: Some("tenancy_rls_missing".into()),
        password: Some(PASSWORD.into()),
        ..RlsConfig::default()
    };
    let (_limited, app) = setup(limited.into(), tenancy).await;
    let (tenant, rls) = app
        .scope(async || {
            let tenant = create!(Tenant {
                id: "acme",
                data: Json(serde_json::json!({}))
            })
            .await
            .unwrap_err();
            let connection = laravel::db::connection("pgsql")?;
            exec(&connection, "DROP DATABASE tenancy_test_acme".into()).await?;
            let rls = laravel_tenancy::rls::create_rls_user(&connection, &[])
                .await
                .unwrap_err();
            Ok::<_, laravel::Error>((tenant, rls))
        })
        .await?;
    for error in [tenant, rls] {
        for text in [
            format!("{error}"),
            format!("{error:?}"),
            format!("{error:#}"),
        ] {
            assert!(!text.contains(PASSWORD), "{text}");
        }
        assert!(error.to_string().contains("permission denied"), "{error}");
    }
    Ok(())
}
