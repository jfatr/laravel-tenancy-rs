//! What one tenant, or a visitor, sends never reaches another tenant or gets past maintenance.
#![allow(missing_docs)]

use laravel::{
    Application,
    config::cache::StoreConfig,
    db::{Builder, Json},
    model::{Column, create, model, update},
    testing::prelude::*,
    time::ToSpan,
};
use laravel_tenancy::{
    BelongsToTenant, Domain, InitializeTenancy, Payload, TenancyConfig, Tenant,
    TenantAwareStoreSettings, TenantId,
    cache::{CacheTenancyBootstrapper, RedisTenancyBootstrapper, redis_key},
    maintenance::{CheckTenantForMaintenanceMode, MaintenanceMode, put_down},
    resolve,
    resource_syncing::{self, SyncMaster, Syncable},
};
use std::time::Duration;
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
    async fn create_central(&self) -> laravel::Result<Option<Person>> {
        create!(Person {
            global_id: self.global_id.clone(),
            name: self.name.clone()
        })
        .await
        .map(Some)
    }
}

async fn whoami() -> String {
    laravel_tenancy::tenant_id().unwrap_or_else(|| "central".into())
}

/// An application with the tenants `a` and `a_b`.
async fn setup() -> laravel::Result<(TempDir, Application, Tenant, Tenant)> {
    let directory = tempfile::tempdir()?;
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
            let mut tenancy = TenancyConfig::default()
                .central_domains(["support.test", "app.support.test"])
                .bootstrapper(CacheTenancyBootstrapper::default())
                .bootstrapper(RedisTenancyBootstrapper::default());
            tenancy.resolver_cache = Some(Duration::from_secs(60));
            config.set(tenancy);
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
            config.cache.prefix = String::new();
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_subdomain().universal())
                    .group(|route| {
                        route.get("/universal", whoami);
                    });
                route
                    .middleware(InitializeTenancy::by_subdomain())
                    .group(|route| {
                        route.get("/tenant", whoami);
                    });
                route
                    .middleware((
                        InitializeTenancy::by_request_data(),
                        CheckTenantForMaintenanceMode,
                    ))
                    .group(|route| {
                        route.get("/", whoami);
                        route.get("/data", whoami);
                    });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let (a, a_b) = app
        .scope(async || {
            let data = Json(serde_json::json!({}));
            let a = create!(Tenant {
                id: "a",
                data: data.clone()
            })
            .await?;
            let a_b = create!(Tenant { id: "a_b", data }).await?;
            Ok::<_, laravel::Error>((a, a_b))
        })
        .await?;
    Ok((directory, app, a, a_b))
}

#[laravel::test]
async fn a_central_domain_under_another_one_is_never_a_tenants() -> laravel::Result<()> {
    let (_directory, app, a, _) = setup().await?;
    app.scope(async || {
        Domain::create_for(a.id.clone(), "app").await?;
        Domain::create_for(a.id.clone(), "acme").await
    })
    .await?;
    app.get("http://app.support.test/universal")
        .await
        .assert_ok()
        .assert_see("central");
    app.get("http://app.support.test/tenant")
        .await
        .assert_not_found();
    app.get("http://acme.support.test/tenant")
        .await
        .assert_ok()
        .assert_see("a");
    Ok(())
}

#[laravel::test]
async fn an_empty_maintenance_secret_bypasses_nothing() -> laravel::Result<()> {
    let (_directory, app, a, _) = setup().await?;
    app.scope(async || {
        put_down(
            a.id.clone(),
            MaintenanceMode {
                secret: Some(String::new()),
                ..MaintenanceMode::default()
            },
        )
        .await
    })
    .await?;
    let home = app.get("/").header("x-tenant", "a").await;
    home.assert_status(503);
    app.get("/data")
        .header("x-tenant", "a")
        .with_cookies_from(&home)
        .await
        .assert_status(503);
    Ok(())
}

#[laravel::test]
async fn a_tenants_cache_keys_never_reach_a_tenant_whose_key_begins_with_its_own()
-> laravel::Result<()> {
    let (_directory, app, a, a_b) = setup().await?;
    app.scope(async || {
        laravel_tenancy::run(&a, async || {
            laravel::cache::store("tenant")?
                .put("b_role", "admin", 5.minutes())
                .await
        })
        .await??;
        let seen = laravel_tenancy::run(&a_b, async || {
            laravel::cache::store("tenant")?.get::<String>("role").await
        })
        .await??;
        assert_eq!(seen, None);
        let of_a = laravel_tenancy::run(&a, async || redis_key("b_role")).await?;
        let of_a_b = laravel_tenancy::run(&a_b, async || redis_key("role")).await?;
        assert_ne!(of_a, of_a_b);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_tenant_can_not_overwrite_a_resource_it_is_not_attached_to() -> laravel::Result<()> {
    let (_directory, app, a, a_b) = setup().await?;
    app.scope(async || {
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
            .await?;
        let person = create!(Person {
            global_id: "p-1",
            name: "Taylor"
        })
        .await?;
        resource_syncing::attach(&person, a.id.clone()).await?;

        let error = laravel_tenancy::run(&a_b, async || {
            let forged = create!(Member {
                global_id: "p-1",
                name: "Mallory"
            })
            .await?;
            resource_syncing::tenant_saved(&forged).await
        })
        .await?
        .unwrap_err();
        assert_eq!(error.status(), 404);
        assert_eq!(Person::query().first().await?.unwrap().name, "Taylor");
        let copy = Member::for_tenant(a.id.clone()).first().await?.unwrap();
        assert_eq!(copy.name, "Taylor");

        // The attached tenant still can.
        laravel_tenancy::run(&a, async || {
            let mut copy = Member::scoped().first().await?.unwrap();
            update!(copy { name: "Otwell" }).await?;
            resource_syncing::tenant_saved(&copy).await
        })
        .await??;
        assert_eq!(Person::query().first().await?.unwrap().name, "Otwell");

        // A copy with a new global id creates its central resource, attached to its tenant only.
        laravel_tenancy::run(&a_b, async || {
            let mut copy = create!(Member {
                global_id: "p-2",
                name: "Nuno"
            })
            .await?;
            resource_syncing::tenant_saved(&copy).await?;
            update!(copy { name: "Maduro" }).await?;
            resource_syncing::tenant_saved(&copy).await
        })
        .await??;
        let created = Person::query()
            .filter(Person::global_id.eq("p-2"))
            .get()
            .await?;
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].name, "Maduro");
        let attached = resource_syncing::tenants_of::<Person>("p-2").await?;
        assert_eq!(attached, std::slice::from_ref(&a_b.id));
        assert_eq!(Member::for_tenant(a.id.clone()).count().await?, 1);

        // An id whose resource is gone is not new while another tenant is attached to it.
        Person::query()
            .filter(Person::global_id.eq("p-1"))
            .delete()
            .await?;
        let error = laravel_tenancy::run(&a_b, async || {
            let forged = Member::scoped()
                .filter(Member::global_id.eq("p-1"))
                .first()
                .await?
                .unwrap();
            resource_syncing::tenant_saved(&forged).await
        })
        .await?
        .unwrap_err();
        assert_eq!(error.status(), 404);
        let copy = Member::for_tenant(a.id.clone()).first().await?.unwrap();
        assert_eq!(copy.name, "Otwell");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn spellings_of_a_tenant_key_share_one_resolver_entry() -> laravel::Result<()> {
    let (_directory, app, _, _) = setup().await?;
    app.scope(async || {
        for spelling in ["a", " a", "a ", "\ta\u{a0}"] {
            assert_eq!(resolve(&Payload::Key(spelling.into())).await?.id, "a");
        }
        for spelling in [" a", "a ", "\ta\u{a0}"] {
            let key = format!("_tenancy_resolver:key:{spelling}");
            assert!(!laravel::cache::has(&key).await?, "{spelling:?}");
        }
        assert!(laravel::cache::has("_tenancy_resolver:key:a").await?);
        Ok(())
    })
    .await
}
