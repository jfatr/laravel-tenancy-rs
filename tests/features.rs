//! Lifecycle, bootstrappers, identification options, resolver cache, maintenance mode,
//! sessions, cache, filesystem, routes and the smaller v4 features, on single-database SQLite.
#![allow(missing_docs)]

use laravel::{
    Application,
    config::cache::StoreConfig,
    container::Inject,
    db::Json,
    event::Event,
    http::{Request, Response, StatusCode},
    model::{create, model, update},
    testing::prelude::*,
    time::Timestamp,
};
use laravel_tenancy::{
    BelongsToPrimaryModel, BelongsToTenant, BootstrappingTenancy, BoxFuture, CurrentTenant, Domain,
    EndingTenancy, Error, InitializeTenancy, InitializingTenancy, OnFail,
    PreventAccessFromUnwantedDomains, RevertedToCentralContext, RevertingToCentralContext,
    ScopeSessions, TenancyBootstrapped, TenancyBootstrapper, TenancyConfig, TenancyEnded,
    TenancyInitialized, Tenant, TenantAwareStoreSettings, TenantId, TenantModel,
    cache::CacheTenancyBootstrapper,
    filesystem::{self, FilesystemTenancyBootstrapper},
    impersonation, maintenance,
};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use tempfile::TempDir;

laravel::db::migrations!(fn migrations = "tests/migrations");

#[model(hooks)]
pub struct Issue {
    pub id: i64,
    pub tenant_id: TenantId,
    pub title: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);

#[model]
pub struct Comment {
    pub id: i64,
    pub issue_id: i64,
    pub body: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
laravel_tenancy::belongs_to_primary_model!(Comment, issue_id, Issue);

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

/// Records its calls; `second` fails to bootstrap while the app's [`Fail`] switch is on.
struct Recorder(&'static str);

#[derive(Default)]
pub struct Fail(AtomicBool);

impl TenancyBootstrapper for Recorder {
    fn name(&self) -> &'static str {
        self.0
    }
    fn bootstrap<'a>(&'a self, _tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            if self.0 == "second" && laravel::resolve::<Fail>().await?.0.load(Ordering::SeqCst) {
                return Err(laravel::abort_with(500, "bootstrap failed"));
            }
            laravel::resolve::<Audit>()
                .await?
                .push(format!("bootstrap {}", self.0));
            Ok(())
        })
    }
    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async move {
            laravel::resolve::<Audit>()
                .await?
                .push(format!("revert {}", self.0));
            Ok(())
        })
    }
}

fn current() -> String {
    laravel_tenancy::tenant_id().unwrap_or_else(|| "central".to_owned())
}

async fn whoami() -> String {
    current()
}

async fn cached_value() -> laravel::Result<String> {
    Ok(laravel::cache::get::<String>("greeting")
        .await?
        .unwrap_or_else(|| "none".into()))
}

fn application(
    directory: &TempDir,
    ttl: Option<std::time::Duration>,
    store: &'static str,
) -> Application {
    let root = directory.path().join("storage").join("app");
    Application::configure()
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
            let mut tenancy = TenancyConfig::default()
                .central_domains(["support.test"])
                .bootstrapper(Recorder("first"))
                .bootstrapper(Recorder("second"))
                .bootstrapper(CacheTenancyBootstrapper::default())
                .bootstrapper(FilesystemTenancyBootstrapper::default());
            tenancy.resolver_cache = ttl;
            config.set(tenancy);
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
            config.cache.default = store.into();
            if let Some(laravel::config::filesystems::DiskConfig::Local(local)) =
                config.filesystems.disks.get_mut("local")
            {
                local.root = root.clone();
            }
        })
        .with_services(|services| {
            services.instance(Audit::default());
            services.instance(Fail::default());
        })
        .with_events(|events, _| {
            macro_rules! record {
                ($($event:ident),*) => {$(
                    events.listen(|_: Event<$event>, audit: Inject<Audit>| async move {
                        audit.push(stringify!($event));
                    });
                )*};
            }
            record!(
                InitializingTenancy,
                BootstrappingTenancy,
                TenancyBootstrapped,
                TenancyInitialized,
                EndingTenancy,
                RevertingToCentralContext,
                RevertedToCentralContext,
                TenancyEnded
            );
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(routes);
        })
        .create()
}

fn routes(route: &mut laravel::routing::Router) {
    route
        .middleware(InitializeTenancy::by_domain_or_subdomain().universal())
        .group(|route| {
            route.get("/universal", whoami);
        });
    route
        .middleware(InitializeTenancy::by_domain().on_fail(OnFail::Continue))
        .group(|route| {
            route.get("/lenient", whoami);
        });
    route
        .middleware(
            InitializeTenancy::by_domain().on_fail(OnFail::Respond(std::sync::Arc::new(
                |error: &Error, _: &Request| {
                    Ok(Response::new((StatusCode::IM_A_TEAPOT, error.to_string())))
                },
            ))),
        )
        .group(|route| {
            route.get("/teapot", whoami);
        });
    route
        .middleware(InitializeTenancy::by_origin_header())
        .group(|route| {
            route.get("/origin", whoami);
        });
    route
        .middleware((
            InitializeTenancy::by_request_data(),
            ScopeSessions,
            maintenance::CheckTenantForMaintenanceMode,
        ))
        .group(|route| {
            route.get("/data", whoami);
            route.get("/status", whoami);
            route.get("/letmein", whoami);
            route.get("/cache", cached_value);
        });
    route
        .middleware((
            PreventAccessFromUnwantedDomains::TenantRoutes,
            InitializeTenancy::by_domain(),
        ))
        .group(|route| {
            route.get("/tenant-only", whoami);
        });
    route
        .middleware(PreventAccessFromUnwantedDomains::CentralRoutes)
        .group(|route| {
            route.get("/central-only", whoami);
        });
    laravel_tenancy::routes::clone_routes_as_tenant(route, "tenant", |route| {
        route.get("/cloned", whoami);
    });
}

async fn setup(cache: bool) -> (TempDir, Application, Tenant, Tenant) {
    setup_with_ttl(
        cache.then_some(std::time::Duration::from_secs(60)),
        "tenant",
    )
    .await
}

async fn setup_with_ttl(
    ttl: Option<std::time::Duration>,
    store: &'static str,
) -> (TempDir, Application, Tenant, Tenant) {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, ttl, store);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let (acme, globex) = app
        .scope(async || {
            let acme = create!(Tenant {
                data: Json(serde_json::json!({ "name": "Acme" }))
            })
            .await?;
            let globex = create!(Tenant {
                data: Json(serde_json::json!({ "name": "Globex" }))
            })
            .await?;
            Domain::create_for(acme.id.clone(), "acme.com").await?;
            Domain::create_for(acme.id.clone(), "acme").await?;
            Domain::create_for(globex.id.clone(), "globex.com").await?;
            Ok::<_, laravel::Error>((acme, globex))
        })
        .await
        .unwrap();
    app.resolve::<Audit>().await.take();
    (directory, app, acme, globex)
}

#[laravel::test]
async fn lifecycle_events_wrap_bootstrappers_in_v4_order() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup(false).await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        assert_eq!(
            laravel_tenancy::bootstrapped(),
            ["first", "second", "cache", "filesystem"]
        );
        laravel_tenancy::reinitialize().await?;
        laravel_tenancy::end().await
    })
    .await?;
    let once = [
        "InitializingTenancy",
        "BootstrappingTenancy",
        "bootstrap first",
        "bootstrap second",
        "TenancyBootstrapped",
        "TenancyInitialized",
        "EndingTenancy",
        "RevertingToCentralContext",
        "revert second",
        "revert first",
        "RevertedToCentralContext",
        "TenancyEnded",
    ];
    assert_eq!(app.resolve::<Audit>().await.take(), [once, once].concat());
    Ok(())
}

#[laravel::test]
async fn a_failing_bootstrapper_reverts_the_others_and_stays_central() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup(false).await;
    app.resolve::<Fail>().await.0.store(true, Ordering::SeqCst);
    let result = app
        .scope(async || {
            let error = laravel_tenancy::initialize(&acme).await.unwrap_err();
            assert!(!laravel_tenancy::initialized());
            Ok::<_, laravel::Error>(error.to_string())
        })
        .await;
    assert!(result?.contains("bootstrap failed"));
    let audit = app.resolve::<Audit>().await.take();
    assert!(
        audit.contains(&"revert first".into()) && !audit.contains(&"revert second".into()),
        "{audit:?}"
    );
    Ok(())
}

#[laravel::test]
async fn helpers_initialize_by_id_and_run_for_many_tenants() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup(false).await;
    app.scope(async || {
        laravel_tenancy::initialize_by_id::<Tenant>(acme.id.clone()).await?;
        let tenant: Tenant = laravel_tenancy::tenant_or_fail()?;
        assert_eq!(tenant.get("name"), Some(&serde_json::json!("Acme")));
        let missing = laravel_tenancy::initialize_by_id::<Tenant>(laravel::str::uuid().to_string())
            .await
            .unwrap_err();
        assert!(matches!(
            missing.downcast_ref::<Error>(),
            Some(Error::TenantCouldNotBeIdentifiedById(_))
        ));
        laravel_tenancy::end().await?;
        assert!(laravel_tenancy::tenant_or_fail::<Tenant>().is_err());

        let seen = Mutex::new(Vec::new());
        laravel_tenancy::run_for_multiple([acme.clone(), globex.clone()], |tenant| {
            let seen = &seen;
            async move {
                create!(Issue {
                    title: "per tenant"
                })
                .await?;
                seen.lock().unwrap().push((tenant.id, current()));
                Ok(())
            }
        })
        .await?;
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (acme.id.clone(), acme.id.clone()),
                (globex.id.clone(), globex.id.clone())
            ]
        );
        assert!(!laravel_tenancy::initialized());
        assert_eq!(Issue::for_tenant(globex.id.clone()).count().await?, 1);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn identification_options_and_unwanted_domains() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup(false).await;
    let (a, g) = (acme.id.clone(), globex.id.clone());

    // Universal routes: central domains stay central, tenant domains are identified.
    app.get("http://support.test/universal")
        .await
        .assert_ok()
        .assert_see("central");
    app.get("http://acme.support.test/universal")
        .await
        .assert_see(&a);
    app.get("http://unknown.support.test/universal")
        .await
        .assert_not_found();
    // on_fail.
    app.get("http://unknown.com/lenient")
        .await
        .assert_ok()
        .assert_see("central");
    app.get("http://unknown.com/teapot")
        .await
        .assert_status(418);
    // Origin header.
    app.get("http://support.test/origin")
        .header("origin", "https://globex.com")
        .await
        .assert_see(&g);
    // Request data: header, query string, cookie.
    app.get("http://support.test/data")
        .header("x-tenant", &a)
        .await
        .assert_see(&a);
    app.get(format!("http://support.test/data?tenant={g}"))
        .await
        .assert_see(&g);
    // Unwanted domains.
    app.get("http://support.test/tenant-only")
        .await
        .assert_not_found();
    app.get("http://acme.com/tenant-only").await.assert_see(&a);
    app.get("http://acme.com/central-only")
        .await
        .assert_not_found();
    app.get("http://support.test/central-only")
        .await
        .assert_see("central");
    // Cloned routes.
    app.get("http://support.test/cloned")
        .await
        .assert_see("central");
    app.get(format!("http://support.test/{a}/cloned"))
        .await
        .assert_see(&a);
    Ok(())
}

#[laravel::test]
async fn sessions_stay_with_their_tenant() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup(false).await;
    let first = app
        .get("http://support.test/data")
        .header("x-tenant", acme.id.clone())
        .await;
    first.assert_ok();
    app.get("http://support.test/data")
        .header("x-tenant", acme.id.clone())
        .with_cookies_from(&first)
        .await
        .assert_ok();
    app.get("http://support.test/data")
        .header("x-tenant", globex.id.clone())
        .with_cookies_from(&first)
        .await
        .assert_forbidden();
    Ok(())
}

#[laravel::test]
async fn the_resolver_cache_is_invalidated_by_domain_changes() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup(true).await;
    let a = acme.id.clone();
    app.get("http://acme.com/tenant-only").await.assert_see(&a);
    // A query delete fires no events: the cached identification survives...
    app.scope(async || {
        Domain::query()
            .filter(Domain::domain.eq("acme.com"))
            .delete()
            .await
    })
    .await?;
    app.get("http://acme.com/tenant-only").await.assert_see(&a);
    // ...until it is invalidated, as model events do.
    app.scope(async || laravel_tenancy::invalidate_domain("acme.com").await)
        .await?;
    app.get("http://acme.com/tenant-only")
        .await
        .assert_not_found();

    // Deleting a domain model invalidates it automatically.
    app.get("http://support.test/universal").await.assert_ok();
    app.get("http://acme.support.test/universal")
        .await
        .assert_see(&a);
    app.scope(async || {
        let domain = Domain::find_by_domain("acme").await?.unwrap();
        domain.delete().await
    })
    .await?;
    app.get("http://acme.support.test/universal")
        .await
        .assert_not_found();
    Ok(())
}

#[laravel::test]
async fn maintenance_mode_answers_except_bypassed_paths() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup(false).await;
    let a = acme.id.clone();
    app.command(&format!(
        "tenants:down --tenants {a} --secret letmein --except /status --retry 60"
    ))
    .await
    .assert_successful();

    let down = app
        .get("http://support.test/data")
        .header("x-tenant", &a)
        .await;
    down.assert_status(503).assert_header("retry-after", "60");
    app.get("http://support.test/status")
        .header("x-tenant", &a)
        .await
        .assert_ok();
    let bypass = app
        .get("http://support.test/letmein")
        .header("x-tenant", &a)
        .await;
    bypass.assert_redirect();
    app.get("http://support.test/data")
        .header("x-tenant", &a)
        .with_cookies_from(&bypass)
        .await
        .assert_ok();

    app.command(&format!("tenants:up --tenants {a}"))
        .await
        .assert_successful();
    app.get("http://support.test/data")
        .header("x-tenant", &a)
        .await
        .assert_ok();
    Ok(())
}

#[laravel::test]
async fn cache_and_storage_are_scoped_per_tenant() -> laravel::Result<()> {
    let (directory, app, acme, globex) = setup(false).await;
    app.scope(async || {
        laravel::cache::put("greeting", "central", laravel::time::ToSpan::minutes(5)).await?;
        laravel_tenancy::run(&acme, async || {
            laravel::cache::put("greeting", "hello acme", laravel::time::ToSpan::minutes(5))
                .await?;
            filesystem::disk("local")?
                .put("notes.txt", "acme notes")
                .await
        })
        .await??;
        let globex_value = laravel_tenancy::run(&globex, async || {
            laravel::cache::get::<String>("greeting").await
        })
        .await??;
        assert_eq!(globex_value, None);
        assert_eq!(
            laravel::cache::get::<String>("greeting").await?.as_deref(),
            Some("central")
        );
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.get("http://support.test/cache")
        .header("x-tenant", acme.id.clone())
        .await
        .assert_see("hello acme");
    let file = directory
        .path()
        .join("storage")
        .join(format!("tenant{}", acme.id.clone()))
        .join("app/notes.txt");
    assert_eq!(std::fs::read_to_string(file)?, "acme notes");

    app.scope(async || {
        let current = acme.to_current()?;
        filesystem::create_tenant_storage(&current)?;
        assert!(
            filesystem::tenant_storage_path(&current)
                .join("app/public")
                .is_dir()
        );
        filesystem::create_storage_symlink(&current).await?;
        assert!(
            filesystem::storage_symlink_path(&current)
                .symlink_metadata()
                .is_ok()
        );
        filesystem::remove_storage_symlink(&current).await?;
        filesystem::delete_tenant_storage(&current)?;
        assert!(!filesystem::tenant_storage_path(&current).exists());
        // A deletion that finds only another one's tombstone removes it before succeeding.
        let path = filesystem::tenant_storage_path(&current);
        let tombstone = path.with_file_name(format!(".{}.deleting", current.id));
        std::fs::create_dir_all(tombstone.join("app"))?;
        std::fs::write(tombstone.join("app/left.txt"), "left")?;
        filesystem::delete_tenant_storage(&current)?;
        assert!(!tombstone.exists());
        Ok::<_, laravel::Error>(())
    })
    .await?;
    Ok(())
}

#[laravel::test]
async fn primary_models_scoped_rules_domains_and_urls() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup(false).await;
    app.scope(async || {
        let acme_issue =
            laravel_tenancy::run(&acme, async || create!(Issue { title: "a" }).await).await??;
        let globex_issue =
            laravel_tenancy::run(&globex, async || create!(Issue { title: "g" }).await).await??;
        create!(Comment {
            issue_id: acme_issue.id,
            body: "acme comment"
        })
        .await?;
        create!(Comment {
            issue_id: globex_issue.id,
            body: "globex comment"
        })
        .await?;

        let seen = laravel_tenancy::run(&acme, async || Comment::scoped().get().await).await??;
        assert_eq!(
            seen.iter().map(|c| c.body.as_str()).collect::<Vec<_>>(),
            ["acme comment"]
        );
        assert_eq!(
            Comment::scoped().count().await?,
            2,
            "central sees everything"
        );
        assert!(Comment::strict().is_err());

        let unique = laravel_tenancy::run(&acme, async || {
            Ok::<_, laravel::Error>((
                laravel_tenancy::scoped_unique(Issue::title, "g".to_owned()).await?,
                laravel_tenancy::scoped_exists(Issue::title, "a".to_owned()).await?,
            ))
        })
        .await??;
        assert_eq!(unique, (true, true));

        // Domains are lowercased and can't be taken twice.
        let domain = Domain::create_for(globex.id.clone(), "Globex.ORG").await?;
        assert_eq!(domain.domain, "globex.org");
        let taken = Domain::create_for(acme.id.clone(), "globex.org")
            .await
            .unwrap_err();
        assert!(matches!(
            taken.downcast_ref::<Error>(),
            Some(Error::DomainOccupiedByOtherTenant(_))
        ));
        let mut moved = Domain::find_by_domain("acme.com").await?.unwrap();
        let error = update!(moved {
            domain: "GLOBEX.org"
        })
        .await
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::DomainOccupiedByOtherTenant(_))
        ));

        assert_eq!(
            laravel_tenancy::routes::tenant_url("acme", "/issues"),
            "http://acme.support.test/issues"
        );
        assert_eq!(
            laravel_tenancy::routes::tenant_url("acme.com", "x"),
            "http://acme.com/x"
        );
        Ok::<_, laravel::Error>(())
    })
    .await?;
    Ok(())
}

#[laravel::test]
async fn impersonation_tokens_are_created_and_purged() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup(false).await;
    app.scope(async || {
        let token = impersonation::impersonate(acme.id.clone(), 42, "/dashboard", false).await?;
        assert_eq!(token.token.len(), 128);
        assert_eq!(token.user_id, "42");
        assert_eq!(
            impersonation::purge_expired(None).await?,
            0,
            "fresh tokens stay"
        );
        assert_eq!(impersonation::purge_expired(Some(-60)).await?, 1);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.command("tenants:purge-impersonation-tokens")
        .await
        .assert_successful();
    Ok(())
}

#[tokio::test]
async fn tenant_urls_follow_the_active_application_and_fallback_host() {
    use laravel_tenancy::routes::tenant_url;
    let fallback = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("APP_URL", "https://Central.Test:8443/base")
        .create();
    let configured = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("APP_URL", "http://unused.test")
        .with_config(|sections, _| {
            sections.set(TenancyConfig::default().central_domains(["first.test", "second.test"]));
        })
        .create();
    for _ in 0..2 {
        fallback
            .scope(async || {
                assert_eq!(
                    tenant_url("acme", "/home"),
                    "https://acme.central.test/home"
                );
                assert_eq!(
                    tenant_url("custom.test", "home"),
                    "https://custom.test/home"
                );
            })
            .await;
        configured
            .scope(async || {
                assert_eq!(tenant_url("acme", "home"), "http://acme.first.test/home");
            })
            .await;
    }
}

#[laravel::test]
async fn resolver_does_not_publish_a_rolled_back_domain() -> laravel::Result<()> {
    use laravel_tenancy::{Payload, resolve};
    let (_directory, app, acme, _) = setup(true).await;
    app.scope(async || {
        let domain = Payload::Domain("temporary.test".into());
        let result = laravel::db::default_connection()?
            .transaction(async |_| {
                Domain::create_for(acme.id.clone(), "temporary.test").await?;
                assert_eq!(resolve(&domain).await?.id, acme.id);
                Err::<(), _>(laravel::Error::msg("rollback"))
            })
            .await;
        assert_eq!(result.unwrap_err().to_string(), "rollback");
        assert!(Domain::find_by_domain("temporary.test").await?.is_none());
        let error = resolve(&domain).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::TenantCouldNotBeIdentified(_))
        ));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn resolver_sees_a_transactional_delete_even_when_the_domain_is_cached() -> laravel::Result<()>
{
    use laravel_tenancy::{Payload, resolve};
    let (_directory, app, acme, _) = setup(true).await;
    app.scope(async || {
        let domain = Payload::Domain("acme.com".into());
        assert_eq!(resolve(&domain).await?.id, acme.id);
        let result = laravel::db::default_connection()?
            .transaction(async |_| {
                Domain::find_by_domain("acme.com")
                    .await?
                    .unwrap()
                    .delete()
                    .await?;
                let error = resolve(&domain).await.unwrap_err();
                assert!(matches!(
                    error.downcast_ref::<Error>(),
                    Some(Error::TenantCouldNotBeIdentified(_))
                ));
                Err::<(), _>(laravel::Error::msg("rollback"))
            })
            .await;
        assert_eq!(result.unwrap_err().to_string(), "rollback");
        assert_eq!(resolve(&domain).await?.id, acme.id);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn resolver_invalidates_mixed_case_domain_payloads() -> laravel::Result<()> {
    use laravel_tenancy::{Payload, invalidate_domain, resolve};
    let (_directory, app, acme, _) = setup(true).await;
    app.scope(async || {
        let domain = Payload::Domain("Acme.COM".into());
        assert_eq!(resolve(&domain).await?.id, acme.id);
        Domain::query()
            .filter(Domain::domain.eq("acme.com"))
            .delete()
            .await?;
        invalidate_domain("acme.com").await?;
        let error = resolve(&domain).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::TenantCouldNotBeIdentified(_))
        ));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn resolver_honours_a_subsecond_cache_lifetime() -> laravel::Result<()> {
    use laravel_tenancy::{Payload, resolve};
    use std::time::Duration;
    // The `tenant` store, so the lifetime goes through `TenantAwareStore` as in an application.
    let (_directory, app, acme, _) =
        setup_with_ttl(Some(Duration::from_millis(900)), "tenant").await;
    // Stop the clock: the entry cannot expire before the assertions, and moving the clock checks
    // its exact lifetime.
    app.freeze_time();
    app.scope(async || {
        let domain = Payload::Domain("acme.com".into());
        assert_eq!(resolve(&domain).await?.id, acme.id);
        // Query deletes emit no invalidation events. The cached result should still be available.
        Domain::query()
            .filter(Domain::domain.eq("acme.com"))
            .delete()
            .await?;
        assert_eq!(resolve(&domain).await?.id, acme.id);
        app.travel(Duration::from_millis(899));
        assert_eq!(resolve(&domain).await?.id, acme.id);
        app.travel(Duration::from_millis(1));
        let error = resolve(&domain).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::TenantCouldNotBeIdentified(_))
        ));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn resolver_reloads_a_reassigned_domain_after_commit() -> laravel::Result<()> {
    use laravel_tenancy::{Payload, resolve};
    let (_directory, app, acme, globex) = setup(true).await;
    app.scope(async || {
        let domain = Payload::Domain("acme.com".into());
        assert_eq!(resolve(&domain).await?.id, acme.id);
        laravel::db::default_connection()?
            .transaction(async |_| {
                let mut row = Domain::find_by_domain("acme.com").await?.unwrap();
                update!(row {
                    tenant_id: globex.id.clone()
                })
                .await?;
                assert_eq!(resolve(&domain).await?.id, globex.id);
                Ok(())
            })
            .await?;
        assert_eq!(resolve(&domain).await?.id, globex.id);
        Ok(())
    })
    .await
}
