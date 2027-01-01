//! A job that work left running by a tenant's request dispatches belongs to that tenant, also while
//! the middleware around the identification middleware still runs.
#![allow(missing_docs)]

mod support;

use laravel::{
    Application,
    container::Inject,
    http::{Middleware, Next, Request, Response},
    testing::prelude::*,
};
use laravel_tenancy::{InitializeTenancy, TenancyConfig};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use support::{Audit, CENTRAL, CountIssues, audit, migrations, world};

/// Orders the task and the outer middleware.
#[derive(Default)]
struct Steps {
    tenancy_ended: AtomicBool,
    dispatched: AtomicBool,
}

async fn reached(step: &AtomicBool) {
    for _ in 0..1000 {
        if step.load(Ordering::SeqCst) {
            return;
        }
        laravel::task::sleep(Duration::from_millis(5)).await;
    }
    panic!("the step was never reached");
}

/// Central middleware that is still running when the task dispatches its jobs.
struct Around;

impl Middleware for Around {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let response = next.run(request).await;
        let steps = laravel::resolve::<Steps>().await?;
        steps.tenancy_ended.store(true, Ordering::SeqCst);
        reached(&steps.dispatched).await;
        Ok(response)
    }
}

async fn background(steps: Inject<Steps>) -> laravel::Result<&'static str> {
    laravel::task::background(async move {
        reached(&steps.tenancy_ended).await;
        for (label, reinitialize) in [("plain", false), ("reinitialized", true)] {
            CountIssues {
                label: label.into(),
                reinitialize,
            }
            .dispatch()
            .await?;
        }
        steps.dispatched.store(true, Ordering::SeqCst);
        Ok(())
    })?;
    Ok("started")
}

#[laravel::test]
async fn a_job_of_left_over_work_stays_the_tenants() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", format!("http://{CENTRAL}"))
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
            config.set(TenancyConfig::default().central_domains([CENTRAL]));
            config.queue.default = "sync".into();
        })
        .with_services(|services| {
            services.instance(Audit::default());
            services.instance(Steps::default());
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(Around)
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/background", background);
                    });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let acme = world(&app).await.acme.id;
    app.get(format!("/{acme}/background")).await.assert_ok();
    assert_eq!(
        audit(&app).await,
        [
            format!("plain job {acme} sees 2"),
            format!("reinitialized job {acme} sees 2")
        ]
    );
    Ok(())
}
