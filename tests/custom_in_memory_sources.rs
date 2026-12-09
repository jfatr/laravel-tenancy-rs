//! Whatever a custom database manager returns, an in-memory SQLite tenant connection never
//! shares laravel-rust's process-wide shared-cache database, and keeps its one connection.
#![allow(missing_docs)]

use laravel::{
    Application,
    config::database::{ConnectionConfig, Endpoint, Source},
    db::{Driver, Json},
    model::create,
    testing::prelude::*,
};
use laravel_tenancy::{
    BoxFuture, Error, TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig, SqliteDatabaseManager, TenantDatabase,
        TenantDatabaseManager,
    },
    lifecycle::{PipelineStep, Pipelines},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

/// SQLite's own manager, with the source `source` builds and the read and write endpoints
/// `endpoints` sets.
struct SourceManager(fn() -> Source, fn(&mut ConnectionConfig));

impl TenantDatabaseManager for SourceManager {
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
        _: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        // The template's pool settings, untouched: several connections that expire.
        let mut config = base;
        config.source = (self.0)();
        (self.1)(&mut config);
        Ok(config)
    }
}

fn application(directory: &std::path::Path, source: fn() -> Source) -> Application {
    application_with(directory, source, |_| {})
}

fn application_with(
    directory: &std::path::Path,
    source: fn() -> Source,
    endpoints: fn(&mut ConnectionConfig),
) -> Application {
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
                    .database(
                        DatabaseTenancyConfig {
                            sqlite_path: Some(tenants.clone()),
                            ..DatabaseTenancyConfig::default()
                        }
                        .manager(Driver::Sqlite, SourceManager(source, endpoints)),
                    )
                    .pipelines(Pipelines {
                        created: vec![PipelineStep::CreateDatabase],
                        ..Pipelines::multi_database()
                    }),
            );
        })
        .with_migrations(central_migrations())
        .create()
}

async fn refuses(source: fn() -> Source) -> laravel::Result<()> {
    refuses_with(source, |_| {}, "with a shared cache").await
}

/// The tenant connection is refused, with an error saying `reason`.
async fn refuses_with(
    source: fn() -> Source,
    endpoints: fn(&mut ConnectionConfig),
    reason: &str,
) -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application_with(directory.path(), source, endpoints);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        let database = TenantDatabase::of(&acme.to_current()?)?;
        let error = database.connection_config().unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<Error>(),
                Some(Error::InvalidDatabaseParameter(_))
            ),
            "{error}"
        );
        assert!(error.to_string().contains(reason), "{error}");
        assert!(database.register().is_err());
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_shared_cache_memory_url_is_refused() -> laravel::Result<()> {
    refuses(|| Source::Url("sqlite:file:tenant?mode=memory&cache=shared".to_owned())).await
}

#[cfg(feature = "database-sqlite")]
#[laravel::test]
async fn shared_cache_in_memory_options_are_refused() -> laravel::Result<()> {
    refuses(|| {
        let mut options = laravel::config::database::SqliteOptions::new();
        options.in_memory = true;
        options.shared_cache = true;
        Source::Sqlite(options)
    })
    .await
}

#[laravel::test]
async fn a_private_memory_database_keeps_one_connection() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path(), || {
        Source::Url("sqlite::memory:".to_owned())
    });
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        let config = TenantDatabase::of(&acme.to_current()?)?.connection_config()?;
        assert_eq!(config.max_connections, 1);
        assert_eq!(config.idle_timeout, None);
        assert_eq!(config.max_lifetime, None);

        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("CREATE TABLE notes (body TEXT NOT NULL)")
                .unprepared()
                .await
        })
        .await??;
        let tables = laravel_tenancy::run(&acme, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("SELECT name FROM sqlite_master WHERE name = 'notes'")
                .select()
                .await
                .map(|rows| rows.len())
        })
        .await?;
        assert_eq!(tables?, 1);
        Ok::<_, laravel::Error>(())
    })
    .await
}

/// A source laravel-rust opens in memory by its `:memory:` file name alone gets the `in_memory`
/// flag its pool protects the database's connection by: a dropped, uncommitted transaction
/// leaves the tables in place instead of closing the connection and the database with it.
async fn flags_and_keeps(
    source: fn() -> Source,
    flagged: fn(&Source) -> bool,
) -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path(), source);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        let config = TenantDatabase::of(&acme.to_current()?)?.connection_config()?;
        assert!(flagged(&config.source), "{:?}", config.source);

        laravel_tenancy::run(&acme, async || {
            let connection = laravel_tenancy::database::tenant_connection()?;
            connection
                .query("CREATE TABLE notes (body TEXT NOT NULL)")
                .unprepared()
                .await?;
            let transaction = connection.begin().await?;
            drop(transaction);
            Ok::<_, laravel::Error>(())
        })
        .await??;
        let tables = laravel_tenancy::run(&acme, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("SELECT name FROM sqlite_master WHERE name = 'notes'")
                .select()
                .await
                .map(|rows| rows.len())
        })
        .await?;
        assert_eq!(tables?, 1);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn an_encoded_memory_url_is_flagged_in_memory() -> laravel::Result<()> {
    flags_and_keeps(
        || Source::Url("sqlite://%3Amemory%3A".to_owned()),
        |source| matches!(source, Source::Url(url) if url == "sqlite://%3Amemory%3A?mode=memory"),
    )
    .await
}

#[cfg(feature = "database-sqlite")]
#[laravel::test]
async fn memory_named_options_are_flagged_in_memory() -> laravel::Result<()> {
    flags_and_keeps(
        || {
            let mut options = laravel::config::database::SqliteOptions::new();
            options.filename = ":memory:".into();
            options.in_memory = false;
            Source::Sqlite(options)
        },
        |source| matches!(source, Source::Sqlite(options) if options.in_memory),
    )
    .await
}

fn private_memory() -> Source {
    Source::Url("sqlite::memory:".to_owned())
}

/// A file on disk: only the endpoint can make the connection in-memory.
fn file_source() -> Source {
    Source::Url("sqlite:tenant.sqlite?mode=rwc".to_owned())
}

#[laravel::test]
async fn a_file_write_endpoint_is_accepted() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application_with(directory.path(), file_source, |config| {
        config.write = Some(Endpoint::new("sqlite:other.sqlite?mode=rwc"));
    });
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        TenantDatabase::of(&acme.to_current()?)?.connection_config()?;
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_shared_memory_write_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        file_source,
        |config| {
            config.write = Some(Endpoint::new("sqlite:file:x?mode=memory&cache=shared"));
        },
        "the write endpoint is an in-memory SQLite database",
    )
    .await
}

#[laravel::test]
async fn a_private_memory_write_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        file_source,
        |config| {
            config.write = Some(Endpoint::new("sqlite::memory:"));
        },
        "the write endpoint is an in-memory SQLite database",
    )
    .await
}

#[laravel::test]
async fn a_shared_memory_read_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        file_source,
        |config| {
            config.read = Some(Endpoint::new("sqlite:file:x?mode=memory&cache=shared"));
        },
        "the read endpoint is an in-memory SQLite database",
    )
    .await
}

#[laravel::test]
async fn a_private_memory_read_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        file_source,
        |config| {
            config.read = Some(Endpoint::new("sqlite::memory:"));
        },
        "the read endpoint is an in-memory SQLite database",
    )
    .await
}

#[laravel::test]
async fn an_empty_read_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        private_memory,
        |config| {
            config.read = Some(Endpoint::default());
        },
        "can't have a read endpoint",
    )
    .await
}

#[laravel::test]
async fn an_empty_write_endpoint_is_refused() -> laravel::Result<()> {
    refuses_with(
        private_memory,
        |config| {
            config.write = Some(Endpoint::default());
        },
        "can't have a write endpoint",
    )
    .await
}
