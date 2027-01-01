//! Work a tenant's request started and left running (a streamed body, a background or spawned task)
//! stays the tenant's once the identification middleware ended tenancy, and so does the middleware
//! around it, except in a central block.
#![allow(missing_docs)]

mod support;

use laravel::{
    Application,
    container::Inject,
    db::Json,
    http::{Middleware, Next, Request, Response, Streamed},
    model::create,
    testing::prelude::*,
};
use laravel_tenancy::{
    BelongsToTenant, InitializeTenancy, TenancyConfig, Tenant, TenantId, TenantModel, cache,
    maintenance::MaintenanceMode,
};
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

/// Middleware around the tenant's route, busy for a while after it.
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
            job("around").dispatch().await?;
            laravel_tenancy::central(async || job("central").dispatch().await).await??;
        }
        wait(200).await;
        audit.push(format!("around {}", seen().await?));
        Ok(response)
    }
}

/// Middleware around the tenant's route that stays in central and other tenants' blocks while the work
/// the route left behind reads.
struct Blocks(TenantId);

impl Middleware for Blocks {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let response = next.run(request).await;
        let audit = laravel::resolve::<Audit>().await?;
        let slowly = async || {
            let before = seen().await?;
            wait(150).await;
            assert_eq!(seen().await?, before);
            Ok::<_, laravel::Error>(before)
        };
        audit.push(format!(
            "central {}",
            laravel_tenancy::central(slowly).await??
        ));
        let current = laravel_tenancy::current().unwrap();
        let same = laravel_tenancy::run_current(current, seen).await??;
        audit.push(format!("same {same}"));
        let other = Tenant::find_tenant(self.0.clone()).await?.unwrap();
        let other = laravel_tenancy::run(&other, slowly).await??;
        audit.push(format!("other {other}"));
        audit.push(format!("around {}", seen().await?));
        // Writes reach the tenant the rest of the request sees.
        laravel_tenancy::state::set("note", 1);
        let note = laravel_tenancy::state::get::<u8>("note");
        let id = laravel_tenancy::tenant_id().unwrap();
        laravel_tenancy::maintenance::put_down(id, MaintenanceMode::default()).await?;
        let down = laravel_tenancy::current()
            .unwrap()
            .get("maintenance_mode")
            .is_some();
        let state =
            laravel_tenancy::central(async || laravel_tenancy::state::get::<u8>("note")).await?;
        audit.push(format!("note {note:?} {state:?} down {down}"));
        laravel_tenancy::end().await?;
        audit.push(format!("ended {}", seen().await?));
        Ok(response)
    }
}

/// Reads many times while [`Blocks`] runs.
async fn watched(audit: Inject<Audit>) -> laravel::Result<&'static str> {
    laravel::task::background(async move {
        for _ in 0..16 {
            wait(25).await;
            audit.push(format!("background {}", seen().await?));
        }
        Ok(())
    })?;
    Ok("started")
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
                    .middleware(Blocks("other".into()))
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/watched", watched);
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
    // The rest of the request is the tenant's too, and the jobs of a central block are central.
    assert_eq!(
        audit(&app).await,
        [
            format!("around {acme}"),
            format!("around job {id} sees 2"),
            "central job central sees 3".to_owned(),
            format!("around job {id} sees 2"),
            "central job central sees 3".to_owned(),
            format!("around {acme}"),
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

#[laravel::test]
async fn blocks_around_the_route_leave_its_work_alone() -> laravel::Result<()> {
    let (_directory, app, World { acme, .. }) = setup().await;
    app.scope(async || {
        create!(Tenant {
            id: "other",
            data: Json(serde_json::json!({}))
        })
        .await
    })
    .await?;
    let acme = whole(&acme.id, 2);
    let id = acme.split(' ').next().unwrap();
    app.get(format!("/{id}/watched")).await.assert_ok();
    wait(700).await;
    let (background, around): (Vec<String>, Vec<String>) = audit(&app)
        .await
        .into_iter()
        .partition(|entry| entry.starts_with("background"));
    assert_eq!(background, vec![format!("background {acme}"); 16]);
    assert_eq!(
        around,
        [
            "central central 3 \n".to_owned(),
            format!("same {acme}"),
            format!("other {}", whole("other", 0)),
            format!("around {acme}"),
            "note Some(1) None down true".to_owned(),
            "ended central 3 \n".to_owned(),
        ]
    );
    Ok(())
}
