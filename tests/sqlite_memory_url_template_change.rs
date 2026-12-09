//! A tenant connection whose source is `sqlite://:memory:?cache=shared` keeps its data when the
//! template connection is replaced at runtime.
#![allow(missing_docs)]

use laravel::{
    Application,
    config::database::{ConnectionConfig, Source},
    db::{Driver, Json},
    model::create,
    testing::prelude::*,
};
use laravel_tenancy::{
    BoxFuture, TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig, SqliteDatabaseManager, TenantDatabase,
        TenantDatabaseManager,
    },
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

/// SQLite's own manager, but the in-memory database is named with the `//:memory:` URL form.
struct MemoryUrlManager;

impl TenantDatabaseManager for MemoryUrlManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        SqliteDatabaseManager.create_database(database)
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        SqliteDatabaseManager.delete_database(database)
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        SqliteDatabaseManager.database_exists(database)
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        let mut config = SqliteDatabaseManager.make_connection_config(base, database)?;
        config.source = Source::Url("sqlite://:memory:?cache=shared".to_owned());
        Ok(config)
    }
}

#[laravel::test]
async fn replacing_the_template_keeps_a_sqlite_memory_url_tenant_database() -> laravel::Result<()> {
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
                    .database(
                        DatabaseTenancyConfig {
                            sqlite_path: Some(tenants.clone()),
                            ..DatabaseTenancyConfig::default()
                        }
                        .manager(Driver::Sqlite, MemoryUrlManager),
                    )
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
        let manager = laravel::db::manager();
        let mut template = manager.configuration(&database.template)?;
        template.max_connections = 3;
        manager.add_connection(database.template.clone(), template);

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
