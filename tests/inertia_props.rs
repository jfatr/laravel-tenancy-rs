//! Inertia's middleware computes lazy and shared props after the route's middleware ended. In the
//! `web` group it is outside the identification middleware, and the props are still the tenant's;
//! after the identification middleware, they also run on the tenant's connection.
#![cfg(feature = "database-sqlite")]
#![allow(missing_docs)]

mod support;

use laravel::{
    Application,
    db::Json,
    http::Request,
    inertia::{self, Page, Props, RootPage, props},
    model::create,
    testing::prelude::*,
    view::Html,
};
use laravel_tenancy::{
    BelongsToTenant, InitializeTenancy, TenancyConfig, Tenant, cache,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::{PipelineStep, Pipelines},
};
use std::future::ready;
use support::{Audit, CENTRAL, Issue, World, migrations, world};

struct Handle;

impl inertia::Middleware for Handle {
    fn root_view(&self, page: &RootPage<'_>) -> laravel::Result<Html> {
        Ok(Html::raw(page.body().to_string()))
    }

    fn share(&self, _request: &Request) -> impl Future<Output = laravel::Result<Props>> {
        ready(Ok(
            props! { shared => inertia::lazy(async || seen().await.unwrap()) },
        ))
    }
}

/// Shares which database a shared prop reads.
struct Database;

impl inertia::Middleware for Database {
    fn root_view(&self, page: &RootPage<'_>) -> laravel::Result<Html> {
        Ok(Html::raw(page.body().to_string()))
    }

    fn share(&self, _request: &Request) -> impl Future<Output = laravel::Result<Props>> {
        ready(Ok(
            props! { shared => inertia::lazy(async || database_file().await) },
        ))
    }
}

/// The current tenant, how many issues its scope finds and its cache prefix.
async fn seen() -> laravel::Result<String> {
    Ok(format!(
        "{} {} {}",
        laravel_tenancy::tenant_id().unwrap_or_else(|| "central".into()),
        Issue::scoped().count().await?,
        cache::prefix().unwrap_or_default()
    ))
}

async fn page() -> Page {
    inertia::render(
        "Issues",
        props! { own => inertia::lazy(async || seen().await.unwrap()) },
    )
}

fn configure(directory: &tempfile::TempDir) -> laravel::foundation::ApplicationBuilder {
    Application::configure()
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
        .with_services(|services| {
            services.instance(Audit::default());
        })
}

#[laravel::test]
async fn props_of_the_web_groups_middleware_are_the_tenants() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = configure(&directory)
        .with_config(|config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains([CENTRAL])
                    .bootstrapper(cache::CacheTenancyBootstrapper::default()),
            );
        })
        .with_middleware(|middleware, _| {
            middleware.web(|web| {
                web.append(inertia::middleware(Handle));
            });
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/page", page);
                    });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let World { acme, .. } = world(&app).await;
    let response = app
        .get(format!("/{}/page", acme.id))
        .header("X-Inertia", "true")
        .await;
    response.assert_ok();
    let page: serde_json::Value = serde_json::from_str(&response.text()).unwrap();
    let whole = format!("{0} 2 tenant_{0}_", acme.id);
    assert_eq!(page["props"]["own"], whole.as_str());
    assert_eq!(page["props"]["shared"], whole.as_str());
    Ok(())
}

/// The file of the database the default connection uses.
async fn database_file() -> String {
    laravel::db::query!("SELECT file FROM pragma_database_list WHERE name = 'main'")
        .scalar::<String>()
        .await
        .unwrap()
        .unwrap()
}

#[laravel::test]
async fn props_after_the_identification_use_the_tenants_database() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let tenants = directory.path().join("tenants");
    let app = configure(&directory)
        .with_config(move |config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains([CENTRAL])
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(tenants.clone()),
                        ..DatabaseTenancyConfig::default()
                    })
                    .pipelines(Pipelines {
                        created: vec![PipelineStep::CreateDatabase],
                        ..Pipelines::default()
                    }),
            );
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_path())
                    .middleware(inertia::middleware(Database))
                    .group(|route| {
                        route.get("/{tenant}/page", async || {
                            // Both props would open the new file's first connection at once.
                            database_file().await;
                            inertia::render(
                                "Issues",
                                props! { own => inertia::lazy(async || database_file().await) },
                            )
                        });
                    });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app.scope(async || {
        create!(Tenant {
            id: "acme",
            data: Json(serde_json::json!({}))
        })
        .await
    })
    .await?;
    let response = app.get("/acme/page").header("X-Inertia", "true").await;
    response.assert_ok();
    let page: serde_json::Value = serde_json::from_str(&response.text()).unwrap();
    for prop in ["own", "shared"] {
        let file = page["props"][prop].as_str().unwrap();
        assert!(file.contains("/tenants/"), "{prop} read {file}");
    }
    Ok(())
}
