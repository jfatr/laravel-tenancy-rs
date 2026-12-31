//! A tenant's MySQL user reaches its own database only. Ignored by default, as `tests/mysql.rs`:
//!
//! ```sh
//! TENANCY_TEST_MYSQL_URL=mysql://root@127.0.0.1/tenancy_central \
//!   cargo test --features database-mysql --test security_mysql_grants -- --ignored --test-threads=1
//! ```
#![cfg(feature = "database-mysql")]
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig,
        PermissionControlledMySqlDatabaseManager, TenantDatabase,
    },
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn mysql_migrations = "tests/postgres_migrations");

/// `_` is a wildcard in the database name of a `GRANT`, and keys may hold it.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_MYSQL_URL"]
async fn an_underscore_in_a_key_grants_no_other_database() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "mysql")
        .with_env(
            "DATABASE_URL",
            std::env::var("TENANCY_TEST_MYSQL_URL").expect("TENANCY_TEST_MYSQL_URL"),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(DatabaseTenancyConfig {
                        prefix: "tenancy_test_".into(),
                        ..DatabaseTenancyConfig::default().manager(
                            laravel::db::Driver::MySql,
                            PermissionControlledMySqlDatabaseManager::default(),
                        )
                    })
                    .pipelines(Pipelines {
                        created: vec![PipelineStep::CreateDatabase],
                        ..Pipelines::multi_database()
                    }),
            );
        })
        .with_migrations(mysql_migrations())
        .create();
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    app.scope(async || {
        for id in ["acme", "____"] {
            create!(Tenant {
                id,
                data: Json(serde_json::json!({}))
            })
            .await?;
        }
        let intruder = Tenant::find_tenant("____".to_owned()).await?.unwrap();
        let mut database = TenantDatabase::of(&intruder.to_current()?)?;
        let own = laravel::db::manager().connect(database.connection_config()?)?;
        let created = own.query("CREATE TABLE notes (id INT)").unprepared().await;
        own.disconnect();
        database.name = "tenancy_test_acme".into();
        let other = laravel::db::manager().connect(database.connection_config()?)?;
        let reached = other
            .query("CREATE TABLE notes (id INT)")
            .unprepared()
            .await;
        other.disconnect();
        for id in ["acme", "____"] {
            Tenant::find_tenant(id.to_owned())
                .await?
                .unwrap()
                .delete()
                .await?;
        }
        created?;
        assert!(
            reached.is_err(),
            "the user of `____` reached acme's database"
        );
        Ok(())
    })
    .await
}
