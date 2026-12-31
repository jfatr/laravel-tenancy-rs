//! A tenant change that is cancelled halfway (a timeout around it, a dropped future) or panics never
//! leaves a tenant current without its bootstrappers, whose cache keys and queries would be shared.
#![allow(missing_docs)]

use laravel::{Application, event::Event, testing::prelude::*};
use laravel_tenancy::{
    BoxFuture, CurrentTenant, TenancyBootstrapper, TenancyConfig, TenancyEnded, TenantModel,
    cache::{CacheTenancyBootstrapper, prefix},
};
use std::{sync::Mutex, time::Duration};

laravel::db::migrations!(fn migrations = "tests/migrations");

/// The tenants whose next change of the kind hangs, as `boot:<key>`, `panic:<key>` or `end:<key>`.
static HANG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn hang(what: &str) {
    HANG.lock().unwrap().push(what.to_owned());
}

/// Whether `what` was asked to hang, once.
fn hangs(what: &str) -> bool {
    let mut hang = HANG.lock().unwrap();
    let before = hang.len();
    hang.retain(|asked| asked != what);
    hang.len() < before
}

/// Hangs or panics before the cache bootstrapper runs.
struct Slow;

impl TenancyBootstrapper for Slow {
    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            assert!(
                !hangs(&format!("panic:{}", tenant.id)),
                "bootstrap panicked"
            );
            if hangs(&format!("boot:{}", tenant.id)) {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

async fn setup() -> (tempfile::TempDir, Application) {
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
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(Slow)
                    .bootstrapper(CacheTenancyBootstrapper::default()),
            );
        })
        .with_events(|events, _| {
            events.listen(|event: Event<TenancyEnded>| async move {
                if hangs(&format!("end:{}", event.tenant_id())) {
                    std::future::pending::<()>().await;
                }
                Ok(())
            });
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

async fn tenant(id: &str) -> laravel::Result<laravel_tenancy::Tenant> {
    use laravel::{db::Json, model::create};
    create!(laravel_tenancy::Tenant {
        id: id,
        data: Json(serde_json::json!({}))
    })
    .await
}

/// Drop `future` while it hangs.
async fn cancel<F: Future>(future: F) {
    let outcome = laravel::task::timeout(Duration::from_millis(500), future).await;
    assert!(outcome.is_err(), "the change didn't hang");
}

/// The current tenant and the prefix its cache keys get.
fn state() -> (Option<String>, Option<String>) {
    (laravel_tenancy::tenant_id(), prefix())
}

fn whole(id: &str) -> (Option<String>, Option<String>) {
    (Some(id.to_owned()), Some(format!("tenant_{id}_")))
}

#[laravel::test]
async fn a_cancelled_initialize_leaves_the_context_central() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = tenant("init-acme").await?;
        hang("boot:init-acme");
        cancel(laravel_tenancy::initialize(&acme)).await;
        assert_eq!(state(), (None, None));

        // Trying again runs the bootstrappers instead of taking the tenant for current.
        laravel_tenancy::initialize(&acme).await?;
        assert_eq!(state(), whole("init-acme"));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_cancelled_end_leaves_the_context_central() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = tenant("end-acme").await?;
        laravel_tenancy::initialize(&acme).await?;
        hang("end:end-acme");
        cancel(laravel_tenancy::end()).await;
        assert_eq!(state(), (None, None));

        let inside = laravel_tenancy::run(&acme, async || state()).await?;
        assert_eq!(inside, whole("end-acme"));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_run_cancelled_while_it_restores_keeps_the_previous_tenant_whole() -> laravel::Result<()>
{
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = tenant("run-acme").await?;
        let globex = tenant("run-globex").await?;
        laravel_tenancy::initialize(&acme).await?;

        cancel(laravel_tenancy::run(&globex, async || {
            hang("boot:run-acme");
        }))
        .await;
        assert_eq!(state(), whole("run-acme"));

        cancel(laravel_tenancy::central(async || hang("boot:run-acme"))).await;
        assert_eq!(state(), whole("run-acme"));

        hang("boot:run-acme");
        cancel(laravel_tenancy::reinitialize()).await;
        assert_eq!(state(), whole("run-acme"));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn a_bootstrapper_that_panics_leaves_the_context_central() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let acme = tenant("panic-acme").await?.to_current()?;
        hang("panic:panic-acme");
        let outcome = CatchPanic(Box::pin(laravel_tenancy::initialize_current(acme.clone()))).await;
        assert!(outcome.is_err(), "the bootstrapper didn't panic");
        assert_eq!(state(), (None, None));

        laravel_tenancy::initialize_current(acme).await?;
        assert_eq!(state(), whole("panic-acme"));
        Ok::<_, laravel::Error>(())
    })
    .await
}

/// Resolves to `Err` when the future panics, dropping it, as an application's `catch_unwind` does.
struct CatchPanic<'a, T>(BoxFuture<'a, T>);

impl<T> Future for CatchPanic<'_, T> {
    type Output = Result<T, ()>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let future = &mut self.0;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            future.as_mut().poll(context)
        })) {
            Ok(poll) => poll.map(Ok),
            Err(_) => std::task::Poll::Ready(Err(())),
        }
    }
}
