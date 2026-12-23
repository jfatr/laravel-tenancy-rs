//! The application's language (`laravel::lang`) lives beside the context's values and
//! `lang::set_locale` changes it for the whole context: a scoped block puts it back, so a language
//! chosen for one tenant never reaches the next one or the caller.
#![allow(missing_docs, clippy::unused_async, clippy::unused_async_trait_impl)]

use laravel::{
    Application,
    container::Inject,
    db::Json,
    lang,
    model::create,
    queue::{IntoMiddleware, Queueable, job},
    testing::prelude::*,
};
use laravel_tenancy::{
    BoxFuture, CurrentTenant, InitializeTenancyForJob, TenancyBootstrapper, TenancyConfig, Tenant,
    state,
};
use std::{panic::AssertUnwindSafe, sync::Mutex};

laravel::db::migrations!(fn migrations = "tests/migrations");

/// Speaks the tenant's `locale` attribute, as an application's own bootstrapper would.
struct SpeakTenantLanguage;

impl TenancyBootstrapper for SpeakTenantLanguage {
    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            state::set("app.locale", lang::locale());
            if let Some(locale) = tenant.get_str("locale") {
                lang::set_locale(locale);
            }
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            if let Some(locale) = state::get::<String>("app.locale") {
                lang::set_locale(locale);
            }
            Ok(())
        })
    }
}

/// The language each job ran in, with its tenant.
#[derive(Default)]
struct Heard(Mutex<Vec<(Option<String>, String)>>);

#[derive(Queueable)]
struct Speak {
    initialize: bool,
}

#[job]
impl Speak {
    fn middleware(&self) -> impl IntoMiddleware {
        self.initialize.then(InitializeTenancyForJob::new)
    }

    async fn handle(self, heard: Inject<Heard>) -> laravel::Result<()> {
        heard
            .0
            .lock()
            .unwrap()
            .push((laravel_tenancy::tenant_id(), lang::locale()));
        // Not seen by the dispatcher, nor by the next job.
        lang::set_locale("ja");
        Ok(())
    }
}

async fn setup(bootstrapper: bool) -> (tempfile::TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("APP_LOCALE", "en")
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
            let tenancy = TenancyConfig::default().central_domains(["support.test"]);
            config.set(if bootstrapper {
                tenancy.bootstrapper(SpeakTenantLanguage)
            } else {
                tenancy
            });
            config.queue.default = "sync".into();
        })
        .with_services(|services| {
            services.instance(Heard::default());
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

async fn tenant(id: &str, locale: Option<&str>) -> laravel::Result<Tenant> {
    let id = id.to_owned();
    create!(Tenant {
        id,
        data: Json(serde_json::json!({ "locale": locale }))
    })
    .await
}

#[laravel::test]
async fn a_language_set_for_a_tenant_ends_with_its_block() -> laravel::Result<()> {
    let (_directory, app) = setup(false).await;
    app.scope(async || {
        let acme = tenant("acme", None).await?;
        let globex = tenant("globex", None).await?;

        laravel_tenancy::run(&acme, async || lang::set_locale("es")).await?;
        assert_eq!(lang::locale(), "en", "after run");
        let seen = laravel_tenancy::run(&globex, async || lang::locale()).await?;
        assert_eq!(seen, "en", "the next tenant");

        // The caller's own choice reaches the block and survives it.
        lang::set_locale("fr");
        let (inside, central) = laravel_tenancy::run(&acme, async || {
            let inside = lang::locale();
            lang::set_locale("es");
            let central = laravel_tenancy::central(async || {
                let central = lang::locale();
                lang::set_locale("de");
                central
            })
            .await?;
            assert_eq!(lang::locale(), "es", "after central");
            laravel_tenancy::run(&globex, async || lang::set_locale("pt")).await?;
            assert_eq!(lang::locale(), "es", "after a nested run");
            Ok::<_, laravel::Error>((inside, central))
        })
        .await??;
        assert_eq!((inside.as_str(), central.as_str()), ("fr", "es"));
        assert_eq!(lang::locale(), "fr");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn each_tenant_of_run_for_multiple_starts_with_the_callers_language() -> laravel::Result<()> {
    let (_directory, app) = setup(false).await;
    app.scope(async || {
        let tenants = [tenant("acme", None).await?, tenant("globex", None).await?];
        let heard = Mutex::new(Vec::new());
        laravel_tenancy::run_for_multiple(tenants, async |tenant| {
            heard.lock().unwrap().push(lang::locale());
            lang::set_locale(format!("x-{}", tenant.id));
            Ok(())
        })
        .await?;
        assert_eq!(*heard.lock().unwrap(), ["en", "en"]);
        assert_eq!(lang::locale(), "en");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_panic_or_a_cancelled_block_puts_the_language_back() -> laravel::Result<()> {
    let (_directory, app) = setup(true).await;
    app.scope(async || {
        let acme = tenant("acme", Some("es")).await?;
        let mut block = Some(Box::pin(laravel_tenancy::run(&acme, async || {
            assert_eq!(lang::locale(), "es");
            lang::set_locale("de");
            panic!("the block panics")
        })));
        let panicked = std::future::poll_fn(|context| {
            let polled = std::panic::catch_unwind(AssertUnwindSafe(|| {
                block.as_mut().unwrap().as_mut().poll(context).map(|_| ())
            }));
            match polled {
                Ok(polled) => polled.map(Ok),
                Err(panic) => std::task::Poll::Ready(Err(panic)),
            }
        })
        .await;
        drop(block.take());
        assert!(panicked.is_err());
        assert_eq!(lang::locale(), "en", "after a panic");

        let cancelled = laravel::task::timeout(
            std::time::Duration::from_millis(50),
            laravel_tenancy::run(&acme, async || {
                lang::set_locale("de");
                std::future::pending::<()>().await;
            }),
        )
        .await;
        assert!(cancelled.is_err());
        assert_eq!(lang::locale(), "en", "after a cancelled block");
        assert_eq!(laravel_tenancy::tenant_id(), None);
        Ok(())
    })
    .await
}

/// A bootstrapper that saves the language it found must find the central one, not the language a
/// nested tenant's code left behind, or ending the outer tenant would restore that one.
#[laravel::test]
async fn a_bootstrapper_never_takes_another_tenants_language_for_the_central_one()
-> laravel::Result<()> {
    let (_directory, app) = setup(true).await;
    app.scope(async || {
        let acme = tenant("acme", Some("es")).await?;
        let globex = tenant("globex", Some("pt")).await?;
        let plain = tenant("plain", None).await?;

        laravel_tenancy::initialize(&acme).await?;
        assert_eq!(lang::locale(), "es");
        // The user of acme's page reads French.
        lang::set_locale("fr");
        let heard = laravel_tenancy::run(&globex, async || lang::locale()).await?;
        assert_eq!(heard, "pt");
        let heard = laravel_tenancy::run(&plain, async || {
            let heard = lang::locale();
            lang::set_locale("de");
            heard
        })
        .await?;
        assert_eq!(
            heard, "en",
            "a tenant without a language gets the central one"
        );
        assert_eq!(lang::locale(), "fr", "acme's page is still in French");
        laravel_tenancy::end().await?;
        assert_eq!(lang::locale(), "en");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn jobs_run_in_the_language_of_the_tenant_they_were_dispatched_for() -> laravel::Result<()> {
    let (_directory, app) = setup(true).await;
    app.scope(async || {
        let acme = tenant("acme", Some("es")).await?;
        let globex = tenant("globex", Some("pt")).await?;
        for tenant in [&acme, &globex] {
            for initialize in [false, true] {
                laravel_tenancy::run(tenant, async || Speak { initialize }.dispatch().await)
                    .await??;
            }
        }
        Speak { initialize: true }.dispatch().await?;
        assert_eq!(lang::locale(), "en");
        let heard = std::mem::take(&mut *laravel::resolve::<Heard>().await?.0.lock().unwrap());
        let expected = [
            (Some("acme"), "es"),
            (Some("acme"), "es"),
            (Some("globex"), "pt"),
            (Some("globex"), "pt"),
            (None, "en"),
        ]
        .map(|(tenant, locale)| (tenant.map(str::to_owned), locale.to_owned()));
        assert_eq!(heard, expected);
        Ok(())
    })
    .await
}
