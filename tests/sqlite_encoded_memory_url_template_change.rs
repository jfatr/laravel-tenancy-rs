//! A tenant connection whose source is the percent-encoded `sqlite://%3Amemory%3A` keeps its
//! data when the template connection is replaced at runtime.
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
        TenantDatabaseManager, connection_fingerprint,
    },
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

/// SQLite's own manager, but the in-memory database is named with a percent-encoded `:memory:`.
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
        config.source = Source::Url("sqlite://%3Amemory%3A".to_owned());
        Ok(config)
    }
}

#[laravel::test]
async fn replacing_the_template_keeps_an_encoded_memory_url_database() -> laravel::Result<()> {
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
