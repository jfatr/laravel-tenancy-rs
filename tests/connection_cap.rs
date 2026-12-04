//! `max_open_connections` caps the open tenant connections, evicting the least recently used
//! idle one, never one a running scope uses, and never an in-memory SQLite database.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantModel,
    database::{
        DatabaseTenancyBootstrapper, DatabaseTenancyConfig, TenantDatabase, lease_connection,
    },
    lifecycle::{PipelineStep, Pipelines},
};
use tempfile::TempDir;

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

async fn application(directory: &TempDir, cap: usize) -> Application {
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
                        .max_open_connections(Some(cap)),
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
    app
}

async fn tenant(name: &str) -> laravel::Result<Tenant> {
    create!(Tenant {
        data: Json(serde_json::json!({ "name": name }))
    })
    .await
}

fn connection(tenant: &Tenant) -> String {
    TenantDatabase::of(&tenant.to_current().unwrap())
        .unwrap()
        .connection_name()
}

/// The open tenant connections, sorted.
fn open() -> Vec<String> {
    let mut names: Vec<String> = laravel::db::manager()
        .connection_names()
        .into_iter()
        .filter(|name| name.starts_with("tenant_"))
        .collect();
    names.sort();
    names
}

fn sorted(names: &[&String]) -> Vec<String> {
    let mut names: Vec<String> = names.iter().map(|name| (*name).clone()).collect();
    names.sort();
    names
}

async fn touch(tenant: &Tenant) -> laravel::Result<()> {
    laravel_tenancy::run(tenant, async || {
        laravel_tenancy::database::tenant_connection()?
            .query("SELECT 1")
            .select()
            .await
            .map(drop)
    })
    .await?
}

#[laravel::test]
async fn the_least_recently_used_idle_connection_is_evicted() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 2).await;
    app.scope(async || {
        let [a, b, c, d] = [
            tenant("a").await?,
            tenant("b").await?,
            tenant("c").await?,
            tenant("d").await?,
        ];
        let [ca, cb, cc, cd] = [&a, &b, &c, &d].map(connection);

        touch(&a).await?;
        touch(&b).await?;
        assert_eq!(open(), sorted(&[&ca, &cb]));

        touch(&c).await?;
        assert_eq!(open(), sorted(&[&cb, &cc]), "a was the least recently used");

        touch(&b).await?;
        touch(&d).await?;
        assert_eq!(open(), sorted(&[&cb, &cd]), "c was used before b");
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn an_evicted_connection_is_registered_again_with_its_data() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 1).await;
    app.scope(async || {
        let a = tenant("a").await?;
        let b = tenant("b").await?;
        laravel_tenancy::run(&a, async || {
            let connection = laravel_tenancy::database::tenant_connection()?;
            connection
                .query("CREATE TABLE notes (body TEXT NOT NULL)")
                .unprepared()
                .await?;
            connection
                .query("INSERT INTO notes (body) VALUES ('kept')")
                .unprepared()
                .await
                .map(drop)
        })
        .await??;

        touch(&b).await?;
        assert_eq!(open(), vec![connection(&b)]);

        let notes = laravel_tenancy::run(&a, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("SELECT body FROM notes")
                .select()
                .await
                .map(|rows| rows.len())
        })
        .await??;
        assert_eq!(notes, 1);
        assert_eq!(open(), vec![connection(&a)]);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_connection_in_use_is_not_evicted() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 1).await;
    app.scope(async || {
        let a = tenant("a").await?;
        let b = tenant("b").await?;
        let c = tenant("c").await?;
        let (ca, cb) = (connection(&a), connection(&b));

        laravel_tenancy::run(&a, async || {
            let held = laravel_tenancy::database::tenant_connection()?;
            // Registering b exceeds the cap while a is busy; a stays open.
            laravel_tenancy::run(&b, async || {
                assert_eq!(open(), sorted(&[&ca, &cb]));
            })
            .await?;
            // b's scope ended and restoring a re-registered it: that made room by closing b.
            assert_eq!(open(), vec![ca.clone()]);
            touch(&c).await?;
            assert_eq!(open(), vec![ca.clone()]);
            held.query("SELECT 1").select().await.map(drop)
        })
        .await??;

        assert_eq!(open(), vec![ca.clone()]);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn in_memory_databases_are_never_evicted() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 1).await;
    app.scope(async || {
        let memory = create!(Tenant {
            data: Json(serde_json::json!({ "name": "memory", "tenancy_db_name": ":memory:" }))
        })
        .await?;
        let a = tenant("a").await?;
        let b = tenant("b").await?;
        laravel_tenancy::run(&memory, async || {
            let connection = laravel_tenancy::database::tenant_connection()?;
            connection
                .query("CREATE TABLE notes (body TEXT NOT NULL)")
                .unprepared()
                .await?;
            connection
                .query("INSERT INTO notes (body) VALUES ('kept')")
                .unprepared()
                .await
                .map(drop)
        })
        .await??;

        touch(&a).await?;
        touch(&b).await?;
        // The in-memory connection doesn't count: b alone fills the cap.
        assert_eq!(open(), sorted(&[&connection(&memory), &connection(&b)]));

        let notes = laravel_tenancy::run(&memory, async || {
            laravel_tenancy::database::tenant_connection()?
                .query("SELECT body FROM notes")
                .select()
                .await
                .map(|rows| rows.len())
        })
        .await??;
        assert_eq!(notes, 1);
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn tenant_connection_keeps_the_connection_it_returns() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 1).await;
    app.scope(async || {
        let a = tenant("a").await?;
        let b = tenant("b").await?;
        let (ca, cb) = (connection(&a), connection(&b));
        touch(&a).await?;
        let busy = lease_connection(&ca).expect("a is registered");

        // Over the cap while a is busy: releasing tenant_connection()'s own lease must not
        // close b before or after the handle is taken.
        laravel_tenancy::initialize(&b).await?;
        let handle = laravel_tenancy::database::tenant_connection()?;
        handle.query("SELECT 1").select().await?;
        assert_eq!(open(), sorted(&[&ca, &cb]));

        // a's release closes b, the idle one; the handle keeps b's pools.
        drop(busy);
        assert_eq!(open(), vec![ca.clone()]);
        handle.query("SELECT 1").select().await?;
        laravel_tenancy::end().await
    })
    .await
}

#[laravel::test]
async fn recency_counts_from_the_end_of_a_scope() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 2).await;
    app.scope(async || {
        let [a, b, c, d] = [
            tenant("a").await?,
            tenant("b").await?,
            tenant("c").await?,
            tenant("d").await?,
        ];
        let [ca, _, _, cd] = [&a, &b, &c, &d].map(connection);
        touch(&a).await?;
        // A long scope of a starts first and ends after b and c were used.
        let long = lease_connection(&ca).expect("a is registered");
        touch(&b).await?;
        touch(&c).await?;
        drop(long);

        touch(&d).await?;
        assert_eq!(
            open(),
            sorted(&[&ca, &cd]),
            "c was used before a's scope ended"
        );
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_lease_from_before_a_purge_does_not_release_the_new_registration() -> laravel::Result<()>
{
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, 1).await;
    app.scope(async || {
        let a = tenant("a").await?;
        let b = tenant("b").await?;
        let ca = connection(&a);
        touch(&a).await?;
        let stale = lease_connection(&ca).expect("a is registered");
        TenantDatabase::of(&a.to_current()?)?.purge();
        touch(&a).await?;
        let current = lease_connection(&ca).expect("a is registered again");
        drop(stale);

        touch(&b).await?;
        assert!(open().contains(&ca), "a is still leased");
        drop(current);
        assert_eq!(open(), vec![ca.clone()]);
        Ok::<_, laravel::Error>(())
    })
    .await
}
