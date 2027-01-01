//! Work a tenant's request started and left running (a streamed body, a background or spawned task)
//! stays the tenant's once the identification middleware ended tenancy, while the middleware around
//! it, and the jobs it dispatches in a central block, are central.
#![allow(missing_docs)]

mod support;

use laravel::{
    Application,
    container::Inject,
    http::{Middleware, Next, Request, Response, Streamed},
    testing::prelude::*,
};
use laravel_tenancy::{BelongsToTenant, InitializeTenancy, TenancyConfig, cache};
use std::time::Duration;
use support::{Audit, CENTRAL, CountIssues, Issue, World, audit, migrations, world};

fn wait(milliseconds: u64) -> impl Future<Output = ()> + Send {
    laravel::task::sleep(Duration::from_millis(milliseconds))
}

/// The current tenant, how many issues its scope finds and its cache prefix.
async fn seen() -> laravel::Result<String> {
    let count = Issue::scoped().count().await?;
    Ok(format!(
        "{} {count} {}\n",
        laravel_tenancy::tenant_id().unwrap_or_else(|| "central".into()),
        cache::prefix().unwrap_or_default()
    ))
}

/// Central middleware around the tenant's route, busy for a while after it.
struct Around;

impl Middleware for Around {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let response = next.run(request).await;
        let audit = laravel::resolve::<Audit>().await?;
        audit.push(format!("around {}", seen().await?));
        for reinitialize in [false, true] {
            let job = |label: &str| CountIssues {
                label: label.into(),
                reinitialize,
            };
            // Nothing tells this job from one that the work left behind dispatched.
            job("around").dispatch().await?;
            laravel_tenancy::central(async || job("central").dispatch().await).await??;
        }
        wait(200).await;
        audit.push(format!("around {}", seen().await?));
        Ok(response)
    }
}

/// Reads while `Around` still runs, then after the whole request.
async fn channel() -> Streamed {
    Streamed::channel(|sender| async move {
        for _ in 0..2 {
            wait(100).await;
            sender.send(seen().await?).await?;
            wait(300).await;
        }
        let central = laravel_tenancy::central(async || seen().await).await??;
        sender.send(central).await?;
        sender.send(seen().await?).await?;
        Ok(())
    })
}

async fn pulled() -> Streamed {
    Streamed::new(laravel::stream::stream! {
        wait(10).await;
        yield seen().await.unwrap();
    })
}

async fn background(audit: Inject<Audit>) -> laravel::Result<&'static str> {
    laravel::task::background(async move {
        for _ in 0..2 {
            wait(100).await;
            audit.push(format!("background {}", seen().await?));
            wait(300).await;
        }
        Ok(())
    })?;
    Ok("started")
}

async fn on_finish(audit: Inject<Audit>) -> &'static str {
    laravel::context::on_finish(async move || {
        audit.push(format!("finish {}", seen().await?));
        Ok(())
    });
    "registered"
}

async fn setup() -> (tempfile::TempDir, Application, World) {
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
            config.set(
                TenancyConfig::default()
                    .central_domains([CENTRAL])
                    .bootstrapper(cache::CacheTenancyBootstrapper::default()),
            );
            config.queue.default = "sync".into();
        })
        .with_services(|services| {
            services.instance(Audit::default());
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(Around)
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/channel", channel);
                        route.get("/{tenant}/background", background);
                    });
                route
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/pulled", pulled);
                        route.get("/{tenant}/finish", on_finish);
                    });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let world = world(&app).await;
    (directory, app, world)
}

/// What [`seen`] returns for a tenant with `count` issues.
fn whole(id: &str, count: usize) -> String {
    format!("{id} {count} tenant_{id}_\n")
}

#[laravel::test]
async fn a_streamed_response_stays_the_tenants() -> laravel::Result<()> {
    let (_directory, app, World { acme, .. }) = setup().await;
    let acme = whole(&acme.id, 2);
    let id = acme.split(' ').next().unwrap();
    let response = app.get(format!("/{id}/channel")).await;
    response.assert_ok();
    assert_eq!(
        response.text(),
        format!("{acme}{acme}central 3 \n{acme}"),
        "the producer left its tenant"
    );
    // The request's own middleware is central, whatever the producer reads, and so are the jobs it
    // dispatches in a central block.
    assert_eq!(
        audit(&app).await,
        [
            "around central 3 \n".to_owned(),
            format!("around job {id} sees 2"),
            "central job central sees 3".to_owned(),
            format!("around job {id} sees 2"),
            "central job central sees 3".to_owned(),
            "around central 3 \n".to_owned(),
        ]
    );
    let response = app.get(format!("/{id}/pulled")).await;
    assert_eq!(response.text(), acme);
    Ok(())
}

#[laravel::test]
async fn work_left_by_a_request_stays_the_tenants() -> laravel::Result<()> {
    let (_directory, app, World { globex, .. }) = setup().await;
    let seen = whole(&globex.id, 1);
    app.get(format!("/{}/background", globex.id))
        .await
        .assert_ok();
    wait(800).await;
    let background: Vec<String> = audit(&app)
        .await
        .into_iter()
        .filter(|entry| entry.starts_with("background"))
        .collect();
    assert_eq!(
        background,
        [format!("background {seen}"), format!("background {seen}")]
    );
    app.get(format!("/{}/finish", globex.id)).await.assert_ok();
    assert_eq!(audit(&app).await, [format!("finish {seen}")]);
    Ok(())
}
