//! Which tenants a central resource is attached to is read from the writer, so a read replica that
//! lags behind neither refuses a tenant just attached nor lets in one just detached.
#![cfg(feature = "database-sqlite")]
#![allow(missing_docs)]

use laravel::{
    Application,
    db::{Builder, Json},
    model::{Column, create, model, update},
    testing::prelude::*,
};
use laravel_tenancy::{
    BelongsToTenant, TenancyConfig, Tenant, TenantId,
    resource_syncing::{self, SyncMaster, Syncable},
};
use std::path::PathBuf;
use tempfile::TempDir;

laravel::db::migrations!(fn migrations = "tests/migrations");

#[model(table = "central_people")]
pub struct Person {
    pub id: i64,
    pub global_id: String,
    pub name: String,
}

/// Every tenant's copies, in one table.
#[model(table = "people", hooks)]
pub struct Member {
    pub id: i64,
    pub tenant_id: TenantId,
    pub global_id: String,
    pub name: String,
}
laravel_tenancy::belongs_to_tenant!(Member, tenant_id);

impl SyncMaster for Person {
    type Tenant = Member;
    const GLOBAL_ID: Column<Self, String> = Self::global_id;
    const RESOURCE_TYPE: &'static str = "people";
    fn unscoped() -> Builder<Self> {
        Self::query()
    }
}

impl Syncable for Member {
    type Central = Person;
    const GLOBAL_ID: Column<Self, String> = Self::global_id;
    fn tenant_query() -> Builder<Self> {
        <Self as BelongsToTenant>::scoped()
    }
    async fn from_central(central: &Person) -> laravel::Result<Self> {
        create!(Member {
            global_id: central.global_id.clone(),
            name: central.name.clone()
        })
        .await
    }
    async fn apply_from_central(&mut self, central: &Person) -> laravel::Result<()> {
        let name = central.name.clone();
        update!(self { name }).await
    }
    async fn apply_to_central(&self, central: &mut Person) -> laravel::Result<()> {
        let name = self.name.clone();
        update!(central { name }).await
    }
}

/// The pivot, the central table and the copies' table.
async fn tables() -> laravel::Result<()> {
    laravel::db::default_connection()?
        .transaction(async |tx| {
            resource_syncing::migrate(tx).await?;
            tx.schema()
                .create("central_people", |table| {
                    table.id();
                    table.string("global_id").unique();
                    table.string("name");
                })
                .await?;
            tx.schema()
                .create("people", |table| {
                    table.id();
                    table.string("tenant_id");
                    table.string("global_id");
                    table.string("name");
                })
                .await
        })
        .await
}

async fn setup() -> (TempDir, Application, PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let replica = directory.path().join("replica.sqlite");
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("app.sqlite").display()
            ),
        )
        .with_env(
            "DB_READ_HOSTS",
            format!("sqlite://{}?mode=ro", replica.display()),
        )
        .with_env("DB_STICKY", "false")
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app, replica)
}

/// Bring the replica up to date, once: later writes don't reach it.
async fn replicate(replica: &std::path::Path) -> laravel::Result<()> {
    laravel::db::connection("sqlite")?
        .query(laravel::db::AssertSqlSafe(format!(
            "VACUUM INTO '{}'",
            replica.display()
        )))
        .unprepared()
        .await?;
    Ok(())
}

async fn acme_and_person() -> laravel::Result<(Tenant, Person)> {
    tables().await?;
    let acme = create!(Tenant {
        id: "acme",
        data: Json(serde_json::json!({}))
    })
    .await?;
    let person = create!(Person {
        global_id: "p-1",
        name: "Taylor"
    })
    .await?;
    Ok((acme, person))
}

/// Save a copy named `name` in the tenant and propagate it.
async fn save_copy(tenant: &Tenant, name: &str) -> laravel::Result<()> {
    laravel_tenancy::run(tenant, async || {
        let copy = create!(Member {
            global_id: "p-1",
            name: name.to_owned()
        })
        .await?;
        resource_syncing::tenant_saved(&copy).await
    })
    .await?
}

async fn central_name() -> laravel::Result<String> {
    let person = Person::query().use_write_connection().first().await?;
    Ok(person.unwrap().name)
}

#[laravel::test]
async fn a_tenant_just_attached_can_sync() -> laravel::Result<()> {
    let (_directory, app, replica) = setup().await;
    app.scope(async || {
        let (acme, person) = acme_and_person().await?;
        replicate(&replica).await?;
        resource_syncing::attach(&person, acme.id.clone()).await?;
        save_copy(&acme, "Otwell").await?;
        assert_eq!(central_name().await?, "Otwell");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_tenant_just_detached_can_not_overwrite_the_resource() -> laravel::Result<()> {
    let (_directory, app, replica) = setup().await;
    app.scope(async || {
        let (acme, person) = acme_and_person().await?;
        let (tenant_id, resource_type) = (acme.id.clone(), Person::RESOURCE_TYPE);
        laravel::db::query!(
            "INSERT INTO tenant_resources (tenant_id, global_id, resource_type) VALUES ({tenant_id}, 'p-1', {resource_type})"
        )
        .statement()
        .await?;
        replicate(&replica).await?;
        resource_syncing::detach(&person, acme.id.clone()).await?;
        let saved = save_copy(&acme, "Mallory").await;
        assert_eq!(central_name().await?, "Taylor");
        assert_eq!(saved.unwrap_err().status(), 404);
        Ok(())
    })
    .await
}
