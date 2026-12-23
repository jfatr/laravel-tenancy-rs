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
    pending::clear_pending,
    rls::{PostgresRlsBootstrapper, RlsConfig},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

laravel::db::migrations!(fn postgres_migrations = "tests/postgres_migrations");

mod tenant_schema {
    pub async fn create_notes(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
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
    application_on(directory, mode, url())
}

fn application_on(directory: &TempDir, mode: Mode, url: String) -> Application {
    Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "pgsql")
        .with_env("DATABASE_URL", url)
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

/// Runs a query on the current default connection whose server process is terminated while the
/// query runs, and returns what the retry saw: a different process, the database, the schema, the
/// role and the row-level security tenant.
async fn after_a_lost_connection() -> laravel::Result<(String, String, String, Option<String>)> {
    let central = laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
    let before = laravel::db::query!("SELECT pg_backend_pid() AS pid")
        .scalar::<i32>()
        .await?
        .unwrap();
    let running = laravel::db::query!(
        "SELECT pg_backend_pid() AS pid, current_database()::text AS database, \
         current_schema()::text AS schema, current_user::text AS role, \
         current_setting('my.current_tenant', true) AS tenant \
         FROM (SELECT pg_sleep(0.5)) AS slow"
    )
    .select();
    let terminate = async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        central
            .query("SELECT pg_terminate_backend($1)")
            .bind(before)
            .scalar::<bool>()
            .await
    };
    let (rows, terminated) = tokio::join!(running, terminate);
    assert_eq!(terminated?, Some(true));
    let rows = rows?;
    let row = &rows[0];
    assert_ne!(
        row.try_get::<i32>("pid")?,
        before,
        "the query wasn't retried"
    );
    Ok((
        row.try_get("database")?,
        row.try_get("schema")?,
        row.try_get("role")?,
        row.try_get::<Option<String>>("tenant")?
            .filter(|tenant| !tenant.is_empty()),
    ))
}

/// laravel-rust retries a query on a new connection when its connection is lost: the new one must
/// be the same tenant's, whatever keeps the tenants apart (the database, the schema's
/// `search_path`, or the row-level security role and session variable).
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_retry_after_a_lost_connection_stays_in_the_tenant() -> laravel::Result<()> {
    for mode in [Mode::Databases, Mode::Schemas] {
        let (_directory, app) = setup(mode).await;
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
            for tenant in &tenants {
                let own = format!("tenancy_test_{}", tenant.id);
                let (database, schema, ..) =
                    laravel_tenancy::run(tenant, after_a_lost_connection).await??;
                match mode {
                    Mode::Schemas => assert_eq!(schema, own),
                    _ => assert_eq!(database, own),
                }
                laravel_tenancy::run(tenant, async || {
                    create!(Note {
                        body: tenant.id.clone()
                    })
                    .await
                })
                .await??;
            }
            for tenant in &tenants {
                let notes =
                    laravel_tenancy::run(tenant, async || Note::query().get().await).await??;
                assert_eq!(notes.len(), 1);
                assert_eq!(notes[0].body, tenant.id);
            }
            for tenant in tenants {
                tenant.delete().await?;
            }
            Ok::<_, laravel::Error>(())
        })
        .await?;
    }
    Ok(())
}

#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn a_retry_after_a_lost_connection_keeps_row_level_security() -> laravel::Result<()> {
    let (_directory, app) = setup(Mode::Rls).await;
    app.command("tenants:rls --force").await.assert_successful();
    app.scope(async || {
        let mut tenants = Vec::new();
        for id in ["acme", "globex"] {
            let tenant = create!(Tenant {
                id,
                data: Json(serde_json::json!({}))
            })
            .await?;
            create!(Issue {
                title: id,
                tenant_id: tenant.id.clone()
            })
            .await?;
            tenants.push(tenant);
        }
        for tenant in &tenants {
            let ((_, _, role, setting), seen) = laravel_tenancy::run(tenant, async || {
                let retried = after_a_lost_connection().await?;
                // Unscoped: only the policies on the new connection filter it.
                Ok::<_, laravel::Error>((retried, Issue::query().get().await?))
            })
            .await??;
            assert_eq!(role, "tenancy_rls_test");
            assert_eq!(setting.as_deref(), Some(tenant.id.as_str()));
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].tenant_id, tenant.id);
        }
        Ok(())
    })
    .await
}

/// A proxy to the server of [`url`] that, once armed, lets the server run the next delete on the
/// tenants table and cuts that connection before the reply. Returns the proxied URL.
async fn cutting_proxy(armed: Arc<AtomicBool>) -> String {
    let mut url = url::Url::parse(&url()).unwrap();
    let server = (
        url.host_str().unwrap().to_owned(),
        url.port().unwrap_or(5432),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (server, armed) = (server.clone(), Arc::clone(&armed));
            tokio::spawn(async move {
                let server = TcpStream::connect(server).await.unwrap();
                let (mut from_client, mut to_client) = client.into_split();
                let (mut from_server, mut to_server) = server.into_split();
                let replies =
                    tokio::spawn(
                        async move { tokio::io::copy(&mut from_server, &mut to_client).await },
                    );
                let mut buffer = vec![0; 65536];
                let mut prepared = false;
                while let Ok(read @ 1..) = from_client.read(&mut buffer).await {
                    let sent = &buffer[..read];
                    if prepared {
                        // The statement's execution: the server gets it, the client no reply.
                        replies.abort();
                        to_server.write_all(sent).await.unwrap();
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        return;
                    }
                    let text = String::from_utf8_lossy(sent).to_lowercase();
                    prepared = text.contains("delete from \"tenants\"")
                        && armed.swap(false, Ordering::SeqCst);
                    if to_server.write_all(sent).await.is_err() {
                        break;
                    }
                }
                replies.abort();
            });
        }
    });
    url.into()
}

/// `clear_pending` deletes the database of each tenant whose row it deletes, so a delete whose
/// reply is lost must not be retried: the retry would find no row and leave the database behind
/// without an error.
#[laravel::test]
#[ignore = "needs TENANCY_TEST_POSTGRES_URL"]
async fn clearing_pending_tenants_never_loses_one_to_a_retry() -> laravel::Result<()> {
    let armed = Arc::new(AtomicBool::new(false));
    let directory = tempfile::tempdir().unwrap();
    let app = application_on(
        &directory,
        Mode::Databases,
        cutting_proxy(Arc::clone(&armed)).await,
    );
    app.command("migrate:fresh --no-interaction --force")
        .await
        .assert_successful();
    app.scope(async || {
        let pending = Tenant::create_pending(serde_json::json!({})).await?;
        let database = format!("tenancy_test_{}", pending.id);

        armed.store(true, Ordering::SeqCst);
        let cleared = clear_pending::<Tenant>(None).await;
        assert!(!armed.load(Ordering::SeqCst), "the proxy cut nothing");
        assert!(cleared.is_err(), "the lost reply is hidden: {cleared:?}");

        // The unfinished transaction rolled back, so another try clears the tenant and its database.
        assert_eq!(clear_pending::<Tenant>(None).await?, 1);
        let left =
            laravel::db::query!("SELECT datname FROM pg_database WHERE datname = {database}")
                .select()
                .await?;
        assert!(left.is_empty());
        Ok(())
    })
    .await
}
