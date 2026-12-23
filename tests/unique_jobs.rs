//! Unique jobs and tenants: laravel-rust's lock knows the job's type and `unique_id`, not its
//! tenant, and `dispatch` returns `None` for a job it skips.
#![allow(
    missing_docs,
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unused_self
)]

use laravel::{
    Application,
    config::cache::StoreConfig,
    container::Inject,
    db::Json,
    model::create,
    queue::{IntoMiddleware, Queueable, job},
    testing::prelude::*,
};
use laravel_tenancy::{
    InitializeTenancyForJob, TenancyConfig, Tenant, TenantAwareStoreSettings,
    cache::CacheTenancyBootstrapper,
};
use std::sync::Mutex;

laravel::db::migrations!(fn migrations = "tests/migrations");

/// The job that ran and its tenant, in order.
#[derive(Default)]
struct Ran(Mutex<Vec<(&'static str, Option<String>)>>);

/// One digest at a time per tenant, as the README recommends.
#[derive(Queueable)]
struct TenantDigest;

#[job(unique)]
impl TenantDigest {
    fn unique_id(&self) -> String {
        laravel_tenancy::tenant_id().unwrap_or_default()
    }

    fn middleware(&self) -> impl IntoMiddleware {
        InitializeTenancyForJob::new()
    }

    async fn handle(self, ran: Inject<Ran>) -> laravel::Result<()> {
        ran.0
            .lock()
            .unwrap()
            .push(("digest", laravel_tenancy::tenant_id()));
        Ok(())
    }
}

/// One at a time in the whole application, whatever the tenant.
#[derive(Queueable)]
struct SharedReport;

#[job(unique)]
impl SharedReport {
    async fn handle(self, ran: Inject<Ran>) -> laravel::Result<()> {
        ran.0
            .lock()
            .unwrap()
            .push(("report", laravel_tenancy::tenant_id()));
        Ok(())
    }
}

/// An application with the `tenant` cache store beside `memory`, as the README recommends, and
/// `default_store` as the default one.
async fn setup(default_store: &'static str) -> (tempfile::TempDir, Application) {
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
        .with_config(move |config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(CacheTenancyBootstrapper::default()),
            );
            config.queue.default = "database".into();
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
            config.cache.default = default_store.into();
        })
        .with_services(|services| {
            services.instance(Ran::default());
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app.scope(async || {
        laravel::db::default_connection()?
            .schema()
            .create("jobs", |table| {
                table.id();
                table.string("queue");
                table.long_text("payload");
                table.integer("attempts").default(0);
                table.timestamp("reserved_at").nullable();
                table.timestamp("available_at");
                table.timestamp("created_at");
                table.index(["queue", "id"]);
            })
            .await
    })
    .await
    .unwrap();
    (directory, app)
}

async fn tenant(id: &str) -> laravel::Result<Tenant> {
    let id = id.to_owned();
    create!(Tenant {
        id,
        data: Json(serde_json::json!({}))
    })
    .await
}

async fn work(app: &Application) -> Vec<(&'static str, Option<String>)> {
    app.command("queue:work --stop-when-empty")
        .await
        .assert_successful();
    std::mem::take(&mut *app.resolve::<Ran>().await.0.lock().unwrap())
}

#[laravel::test]
async fn a_skipped_dispatch_leaves_every_job_and_context_its_tenant() -> laravel::Result<()> {
    let (_directory, app) = setup("memory").await;
    let (acme, globex) = app
        .scope(async || Ok::<_, laravel::Error>((tenant("acme").await?, tenant("globex").await?)))
        .await?;
    // Twice: the worker releases each tenant's lock, although it runs outside any tenant.
    for round in 0..2 {
        app.scope(async || {
            for tenant in [&acme, &globex] {
                laravel_tenancy::run(tenant, async || {
                    assert!(TenantDigest.dispatch().await?.is_some(), "round {round}");
                    // Skipped: this tenant's digest is queued already.
                    assert!(TenantDigest.dispatch().await?.is_none());
                    assert!(
                        laravel::queue::chain((TenantDigest, TenantDigest))
                            .await?
                            .is_none()
                    );
                    let bulk = laravel::queue::bulk([TenantDigest, TenantDigest]).await?;
                    assert_eq!(bulk, [None, None]);
                    assert_eq!(laravel_tenancy::tenant_id(), Some(tenant.id.clone()));
                    Ok::<_, laravel::Error>(())
                })
                .await??;
            }
            assert_eq!(laravel_tenancy::tenant_id(), None);
            Ok::<_, laravel::Error>(())
        })
        .await?;
        assert_eq!(
            work(&app).await,
            [
                ("digest", Some("acme".to_owned())),
                ("digest", Some("globex".to_owned())),
            ]
        );
    }
    Ok(())
}

/// Without the tenant in `unique_id`, one tenant's queued job makes the framework skip the other
/// tenant's. The `None` is the only sign of it; the queued job stays the first tenant's.
#[laravel::test]
async fn without_the_tenant_in_unique_id_tenants_share_the_lock() -> laravel::Result<()> {
    let (_directory, app) = setup("memory").await;
    app.scope(async || {
        let (acme, globex) = (tenant("acme").await?, tenant("globex").await?);
        let first = laravel_tenancy::run(&acme, async || SharedReport.dispatch().await).await??;
        let second =
            laravel_tenancy::run(&globex, async || SharedReport.dispatch().await).await??;
        assert!(first.is_some());
        assert!(second.is_none());
        Ok::<_, laravel::Error>(())
    })
    .await?;
    assert_eq!(work(&app).await, [("report", Some("acme".to_owned()))]);
    Ok(())
}

/// The `tenancy` store can't lock, so as the default store it fails the dispatch of a unique job
/// instead of queueing it without its lock.
#[laravel::test]
async fn the_tenancy_store_as_the_default_fails_the_dispatch() -> laravel::Result<()> {
    let (_directory, app) = setup("tenant").await;
    app.scope(async || {
        let acme = tenant("acme").await?;
        let error = laravel_tenancy::run(&acme, async || TenantDigest.dispatch().await)
            .await?
            .unwrap_err();
        assert!(error.to_string().contains("no locks"), "{error}");
        Ok::<_, laravel::Error>(())
    })
    .await?;
    assert_eq!(work(&app).await, []);
    Ok(())
}
