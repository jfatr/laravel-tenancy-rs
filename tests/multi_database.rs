//! Multi-database tenancy on SQLite: a database file per tenant, created and migrated by the
//! tenant pipeline, switched by the database bootstrapper, and managed by `tenants:*` commands.
#![allow(missing_docs, clippy::unused_self)]

use laravel::{
    Application,
    container::Inject,
    db::{Builder, Json},
    http::{self},
    model::{create, model, update},
    queue::{IntoMiddleware, Queueable, job},
    testing::prelude::*,
    time::Timestamp,
};
use laravel_tenancy::{
    Domain, Error, InitializeTenancy, InitializeTenancyForJob, TenancyConfig, Tenant, TenantModel,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig, TenantDatabase},
    lifecycle::{Pipelines, TenantCreated},
    resource_syncing::{self, SyncMaster, Syncable},
};
use std::sync::Mutex;
use tempfile::TempDir;

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

mod tenant_schema {
    use laravel::db::Transaction;

    pub async fn create_notes(tx: &mut Transaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
                table.timestamps();
            })
            .await
    }

    pub async fn drop_notes(tx: &mut Transaction<'_>) -> laravel::Result<()> {
        tx.schema().drop("notes").await
    }

    pub async fn create_users(tx: &mut Transaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("users", |table| {
                table.id();
                table.string("global_id").unique();
                table.string("name");
                table.string("email");
                table.timestamps();
            })
            .await
    }

    pub async fn drop_users(tx: &mut Transaction<'_>) -> laravel::Result<()> {
        tx.schema().drop("users").await
    }
}

/// Lives in each tenant's database.
#[model]
pub struct Note {
    pub id: i64,
    pub body: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// A central user, synced into the tenants it is attached to.
#[model(table = "central_users")]
pub struct CentralUser {
    pub id: i64,
    pub global_id: String,
    pub name: String,
    pub email: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// The tenant copy of a central user.
#[model(table = "users")]
pub struct TenantUser {
    pub id: i64,
    pub global_id: String,
    pub name: String,
    pub email: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl SyncMaster for CentralUser {
    type Tenant = TenantUser;
    const GLOBAL_ID: laravel::model::Column<Self, String> = Self::global_id;
    const RESOURCE_TYPE: &'static str = "users";
    fn unscoped() -> Builder<Self> {
        Self::query()
    }
}

impl Syncable for TenantUser {
    type Central = CentralUser;
    const GLOBAL_ID: laravel::model::Column<Self, String> = Self::global_id;
    fn tenant_query() -> Builder<Self> {
        Self::query()
    }
    async fn from_central(central: &CentralUser) -> laravel::Result<Self> {
        create!(TenantUser {
            global_id: central.global_id.clone(),
            name: central.name.clone(),
            email: central.email.clone()
        })
        .await
    }
    async fn apply_from_central(&mut self, central: &CentralUser) -> laravel::Result<()> {
        let (name, email) = (central.name.clone(), central.email.clone());
        update!(self { name, email }).await
    }
    async fn apply_to_central(&self, central: &mut CentralUser) -> laravel::Result<()> {
        let (name, email) = (self.name.clone(), self.email.clone());
        update!(central { name, email }).await
    }
}

#[derive(Default)]
pub struct Audit(pub Mutex<Vec<String>>);

impl Audit {
    fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

async fn notes() -> laravel::Result<http::Json<Vec<String>>> {
    let notes = Note::query().order_by(Note::body).get().await?;
    Ok(http::Json(
        notes.into_iter().map(|note| note.body).collect(),
    ))
}

#[derive(Queueable)]
pub struct CountNotes;

#[job]
impl CountNotes {
    fn middleware(&self) -> impl IntoMiddleware {
        InitializeTenancyForJob::new()
    }

    async fn handle(self, audit: Inject<Audit>) -> laravel::Result<()> {
        let count = Note::query().count().await?;
        audit.push(format!("job sees {count} notes"));
        Ok(())
    }
}

fn application(directory: &TempDir) -> Application {
    let tenants = directory.path().join("tenants");
    Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!("sqlite://{}?mode=rwc", directory.path().join("central.sqlite").display()),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            let migrations = laravel_tenancy::tenant_migrations! {
                "2026_12_01_000000_create_notes" => tenant_schema::create_notes, down = tenant_schema::drop_notes;
                "2026_12_01_000001_create_users" => tenant_schema::create_users, down = tenant_schema::drop_users;
            };
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(DatabaseTenancyBootstrapper::default().harden())
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(tenants.clone()),
                        ..DatabaseTenancyConfig::default()
                            .migrations(migrations)
                            .seeder(|| async {
                                create!(Note { body: "seeded" }).await?;
                                Ok(())
                            })
                    })
                    .pipelines(Pipelines {
                        created: vec![
                            laravel_tenancy::lifecycle::PipelineStep::CreateDatabase,
                            laravel_tenancy::lifecycle::PipelineStep::MigrateDatabase,
                            laravel_tenancy::lifecycle::PipelineStep::SeedDatabase,
                        ],
                        ..Pipelines::multi_database()
                    }),
            );
            config.queue.default = "sync".into();
        })
        .with_services(|services| {
            services.instance(Audit::default());
        })
        .with_events(|events, _| {
            events.listen(|event: laravel::event::Event<TenantCreated>, audit: Inject<Audit>| async move {
                audit.push(format!("created {}", event.tenant_id()));
            });
        })
        .with_migrations(central_migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_domain())
                    .group(|route| {
                        route.get("/notes", notes);
                    });
            });
        })
        .create()
}

async fn setup() -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

async fn tenant(app: &Application, name: &str) -> Tenant {
    let name = name.to_owned();
    app.scope(async || {
        create!(Tenant {
            data: Json(serde_json::json!({ "name": name }))
        })
        .await
    })
    .await
    .unwrap()
}

#[laravel::test]
async fn creating_a_tenant_creates_migrates_and_seeds_its_database() -> laravel::Result<()> {
    let (directory, app) = setup().await;
    let acme = tenant(&app, "acme").await;
    let globex = tenant(&app, "globex").await;
    assert_eq!(
        app.resolve::<Audit>().await.take(),
        [
            format!("created {}", acme.id.clone()),
            format!("created {}", globex.id.clone())
        ]
    );

    app.scope(async || {
        // The generated name is persisted as an internal attribute.
        let reloaded = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        let name = format!("tenant{}.sqlite", acme.id.clone());
        assert_eq!(reloaded.internal("db_name"), Some(&serde_json::json!(name)));
        assert!(directory.path().join("tenants").join(&name).is_file());

        // Each tenant reads and writes its own database.
        laravel_tenancy::run(&acme, async || create!(Note { body: "acme only" }).await).await??;
        let acme_notes =
            laravel_tenancy::run(&acme, async || Note::query().count().await).await??;
        let globex_notes =
            laravel_tenancy::run(&globex, async || Note::query().count().await).await??;
        assert_eq!(
            (acme_notes, globex_notes),
            (2, 1),
            "seeded + created vs seeded"
        );

        // The central database has no notes table, and central() inside a tenant reaches it.
        let central_tenants = laravel_tenancy::run(&acme, async || {
            laravel_tenancy::central(async || Tenant::query().count().await).await
        })
        .await???;
        assert_eq!(central_tenants, 2);
        assert!(
            Note::query().count().await.is_err(),
            "no notes table centrally"
        );
        Ok(())
    })
    .await
}

#[laravel::test]
async fn requests_and_jobs_use_the_tenant_database() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let acme = tenant(&app, "acme").await;
    app.scope(async || {
        Domain::create_for(acme.id.clone(), "ACME.com").await?;
        laravel_tenancy::run(&acme, async || create!(Note { body: "from acme" }).await).await??;
        laravel_tenancy::run(&acme, async || CountNotes.dispatch().await).await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    app.get("http://acme.com/notes")
        .await
        .assert_ok()
        .assert_exact_json(json!(["from acme", "seeded"]));
    let audit = app.resolve::<Audit>().await.take();
    assert!(audit.contains(&"job sees 2 notes".to_owned()), "{audit:?}");
    Ok(())
}

#[laravel::test]
async fn tenant_commands_migrate_roll_back_and_refresh() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let acme = tenant(&app, "acme").await;
    let globex = tenant(&app, "globex").await;

    app.command("tenants:list")
        .await
        .assert_successful()
        .assert_output_contains(&acme.id);
    app.command(&format!(
        "tenants:rollback --step 1 --tenants {}",
        acme.id.clone()
    ))
    .await
    .assert_successful()
    .assert_output_contains("Rolled back 2026_12_01_000001_create_users");
    app.command("tenants:migrate")
        .await
        .assert_successful()
        .assert_output_contains("Migrated 2026_12_01_000001_create_users")
        .assert_output_contains("Nothing to migrate.");

    app.scope(async || {
        laravel_tenancy::run(&globex, async || create!(Note { body: "temporary" }).await).await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.command(&format!(
        "tenants:migrate-fresh --tenants {}",
        globex.id.clone()
    ))
    .await
    .assert_successful();
    let notes = app
        .scope(async || laravel_tenancy::run(&globex, async || Note::query().count().await).await)
        .await??;
    assert_eq!(notes, 0, "fresh drops the rows");

    app.command(&format!("tenants:seed --tenants {}", globex.id.clone()))
        .await
        .assert_successful();
    let notes = app
        .scope(async || laravel_tenancy::run(&globex, async || Note::query().count().await).await)
        .await??;
    assert_eq!(notes, 1);
    Ok(())
}

#[laravel::test]
async fn deleting_a_tenant_deletes_its_domains_and_database() -> laravel::Result<()> {
    let (directory, app) = setup().await;
    let acme = tenant(&app, "acme").await;
    let file = directory
        .path()
        .join("tenants")
        .join(format!("tenant{}.sqlite", acme.id.clone()));
    assert!(file.is_file());

    app.scope(async || {
        Domain::create_for(acme.id.clone(), "acme.com").await?;
        acme.clone().delete().await?;
        assert!(Domain::of_tenant(acme.id.clone()).await?.is_empty());
        Ok::<_, laravel::Error>(())
    })
    .await?;
    assert!(!file.exists());
    Ok(())
}

#[laravel::test]
async fn missing_databases_and_central_databases_are_refused() -> laravel::Result<()> {
    let (directory, app) = setup().await;
    app.scope(async || {
        // A tenant whose database isn't created.
        let lazy = laravel::model::without_events(async {
            create!(Tenant {
                data: Json(serde_json::json!({ "tenancy_create_database": false }))
            })
            .await
        })
        .await?;
        let error = laravel_tenancy::initialize(&lazy).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<Error>(),
                Some(Error::TenantDatabaseDoesNotExist(_))
            ),
            "{error}"
        );
        assert!(
            !laravel_tenancy::initialized(),
            "a failed bootstrap leaves the central context"
        );

        // A tenant pointed at the central database is refused by the hardened bootstrapper.
        let central = directory.path().join("central.sqlite");
        std::fs::create_dir_all(directory.path().join("tenants"))?;
        std::fs::copy(
            &central,
            directory.path().join("tenants").join("central-copy.sqlite"),
        )?;
        // laravel-rust keeps file databases in WAL mode: the tables may still be in the log.
        std::fs::copy(
            directory.path().join("central.sqlite-wal"),
            directory
                .path()
                .join("tenants")
                .join("central-copy.sqlite-wal"),
        )?;
        let data = serde_json::json!({
            "tenancy_create_database": false,
            "tenancy_db_name": "central-copy.sqlite"
        });
        let sneaky =
            laravel::model::without_events(async { create!(Tenant { data: Json(data) }).await })
                .await?;
        let error = laravel_tenancy::initialize(&sneaky).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<Error>(),
                Some(Error::TenantUsesCentralDatabase(_))
            ),
            "{error}"
        );
        let database = TenantDatabase::of(&sneaky.to_current()?)?;
        assert_eq!(database.name, "central-copy.sqlite");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn central_resources_sync_into_attached_tenants() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let acme = tenant(&app, "acme").await;
    let globex = tenant(&app, "globex").await;

    app.scope(async || {
        let mut user = create!(CentralUser {
            global_id: "u-1",
            name: "Taylor",
            email: "taylor@example.test"
        })
        .await?;
        resource_syncing::attach(&user, acme.id.clone()).await?;
        resource_syncing::attach(&user, globex.id.clone()).await?;
        assert_eq!(
            resource_syncing::tenants_of::<CentralUser>("u-1")
                .await?
                .len(),
            2
        );

        // Central changes reach both tenants.
        update!(user {
            name: "Taylor Otwell"
        })
        .await?;
        resource_syncing::central_saved(&user).await?;
        for tenant in [&acme, &globex] {
            let copy = laravel_tenancy::run(tenant, async || TenantUser::query().first().await)
                .await??
                .unwrap();
            assert_eq!(copy.name, "Taylor Otwell");
        }

        // A tenant's change reaches the central user and the other tenant.
        laravel_tenancy::run(&acme, async || {
            let mut copy = TenantUser::query().first().await?.unwrap();
            update!(copy {
                email: "t@acme.test"
            })
            .await?;
            resource_syncing::tenant_saved(&copy).await
        })
        .await??;
        let central = CentralUser::query().first().await?.unwrap();
        assert_eq!(central.email, "t@acme.test");
        let globex_copy = laravel_tenancy::run(&globex, async || TenantUser::query().first().await)
            .await??
            .unwrap();
        assert_eq!(globex_copy.email, "t@acme.test");

        // Detaching removes the copy; deleting the central user removes the rest.
        resource_syncing::detach(&central, acme.id.clone()).await?;
        let acme_users =
            laravel_tenancy::run(&acme, async || TenantUser::query().count().await).await??;
        assert_eq!(acme_users, 0);
        central.clone().delete().await?;
        resource_syncing::central_deleted::<CentralUser>("u-1").await?;
        let globex_users =
            laravel_tenancy::run(&globex, async || TenantUser::query().count().await).await??;
        assert_eq!(globex_users, 0);
        let remaining = resource_syncing::tenants_of::<CentralUser>("u-1").await?;
        assert_eq!(remaining.len(), 0);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn pending_tenants_are_created_ahead_and_pulled() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.command("tenants:pending-create --count 2")
        .await
        .assert_successful()
        .assert_error_output_contains("2 pending tenant(s) created.");
    app.scope(async || {
        let all = TenancyConfig::default().model.all(false).await?;
        assert!(all.is_empty(), "pending tenants are left out by default");
        let pulled = Tenant::pull_pending_or_create(serde_json::json!({})).await?;
        assert!(pulled.pending_since.is_none());
        // Its database was prepared while pending.
        let notes = laravel_tenancy::run(&pulled, async || Note::query().count().await).await??;
        assert_eq!(notes, 1);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.command("tenants:pending-clear")
        .await
        .assert_successful()
        .assert_error_output_contains("1 pending tenant(s) deleted.");
    Ok(())
}

#[laravel::test]
async fn migration_history_preserves_batch_order_when_names_are_interleaved() -> laravel::Result<()>
{
    let (_directory, app) = setup().await;
    app.scope(async || {
        let connection = laravel::db::connection("sqlite")?;
        let initial = laravel_tenancy::tenant_migrations! {
            "b" => tenant_schema::create_notes, down = tenant_schema::drop_notes;
        };
        assert_eq!(initial.migrate(&connection).await?, ["b"]);
        let migrations = initial
            .add("a", |tx| Box::pin(tenant_schema::create_notes(tx)))
            .add_reversible(
                "c",
                |_| Box::pin(async { Ok(()) }),
                |_| Box::pin(async { Ok(()) }),
            )
            .add_reversible(
                "a",
                |_| Box::pin(async { Ok(()) }),
                |_| Box::pin(async { Ok(()) }),
            );
        assert_eq!(migrations.migrate(&connection).await?, ["a", "c"]);
        assert_eq!(migrations.migrate(&connection).await?, Vec::<&str>::new());
        let status = migrations.status(&connection).await?;
        assert_eq!(
            status.iter().map(|row| row.batch).collect::<Vec<_>>(),
            [Some(2), Some(1), Some(2)]
        );
        assert_eq!(
            migrations.rollback(&connection, 0, None).await?,
            Vec::<String>::new()
        );
        assert_eq!(migrations.rollback(&connection, 1, None).await?, ["c", "a"]);
        assert_eq!(migrations.rollback(&connection, 0, Some(1)).await?, ["b"]);
        Ok(())
    })
    .await
}
