//! A tenant attached by another spelling of its key, which a case-insensitive collation (MySQL's
//! default) finds, can sync the resource.
#![cfg(feature = "database-sqlite")]
#![allow(missing_docs)]

use laravel::{
    Application,
    db::{Builder, Json},
    model::{Column, create, model, update},
};
use laravel_tenancy::{
    BelongsToTenant, TenancyConfig, Tenant, TenantId,
    resource_syncing::{self, SyncMaster, Syncable},
};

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

#[laravel::test]
async fn attaching_by_another_spelling_lets_the_tenant_sync() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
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
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .create();
    app.scope(async || {
        tables().await?;
        laravel::db::default_connection()?
            .transaction(async |tx| {
                tx.schema()
                    .create("tenants", |table| {
                        table.string("id").collation("nocase").primary();
                        table.json("data");
                        table.timestamp("pending_since").nullable();
                        table.timestamps();
                    })
                    .await
            })
            .await?;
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
        resource_syncing::attach(&person, "ACME".into()).await?;
        laravel_tenancy::run(&acme, async || {
            let mut copy = Member::scoped().first().await?.unwrap();
            update!(copy { name: "Otwell" }).await?;
            resource_syncing::tenant_saved(&copy).await
        })
        .await??;
        assert_eq!(Person::query().first().await?.unwrap().name, "Otwell");

        // Detaching by another spelling takes the access away.
        resource_syncing::detach(&person, "ACME".into()).await?;
        let attached = resource_syncing::tenants_of::<Person>("p-1").await?;
        assert_eq!(attached, Vec::<String>::new());
        let error = laravel_tenancy::run(&acme, async || {
            let copy = create!(Member {
                global_id: "p-1",
                name: "Mallory"
            })
            .await?;
            resource_syncing::tenant_saved(&copy).await
        })
        .await?
        .unwrap_err();
        assert_eq!(error.status(), 404);
        Ok(())
    })
    .await
}
