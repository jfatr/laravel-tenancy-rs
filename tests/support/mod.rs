#![allow(dead_code)]

use laravel::{
    Application,
    container::Inject,
    db::{Builder, Json},
    event::Event,
    http::{self, Request},
    model::{create, model},
    queue::{IntoMiddleware, Queueable, job},
    testing::MakesConsoleRequests,
    time::Timestamp,
};
use laravel_tenancy::{
    BelongsToTenant, Domain, InitializeTenancy, InitializeTenancyForJob, TenancyConfig,
    TenancyEnded, TenancyInitialized, Tenant, TenantId, TenantModel,
};
use serde::Deserialize;
use std::sync::Mutex;
use tempfile::TempDir;

laravel::db::migrations!(pub fn migrations = "tests/migrations");

pub const CENTRAL: &str = "support.test";

#[model(hooks)]
pub struct Issue {
    pub id: i64,
    pub tenant_id: TenantId,
    pub title: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);

/// An application-owned tenant model, as Support's `Customer`.
#[model(table = "customers")]
#[derive(Deserialize)]
pub struct Customer {
    pub id: TenantId,
    pub name: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl TenantModel for Customer {
    fn query() -> Builder<Self> {
        Self::query()
    }
}

/// Everything listeners, handlers and jobs observed, in order.
#[derive(Default)]
pub struct Audit(pub Mutex<Vec<String>>);

impl Audit {
    pub fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    pub fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

pub async fn audit(app: &Application) -> Vec<String> {
    app.resolve::<Audit>().await.take()
}

fn current() -> String {
    laravel_tenancy::tenant_id().unwrap_or_else(|| "central".to_owned())
}

async fn titles() -> laravel::Result<http::Json<Vec<String>>> {
    let issues = Issue::scoped().order_by(Issue::title).get().await?;
    Ok(http::Json(
        issues.into_iter().map(|issue| issue.title).collect(),
    ))
}

async fn tenant_name() -> String {
    laravel_tenancy::tenant::<Customer>()
        .map_or_else(|| "none".to_owned(), |customer| customer.name)
}

#[laravel::input]
struct NewIssue {
    #[validate(required, max_length(255))]
    title: String,
}

async fn store(request: Request) -> laravel::Result<http::Json<Issue>> {
    let input: NewIssue = request.json()?;
    Ok(http::Json(create!(Issue { title: input.title }).await?))
}

/// Counts the issues of the tenant the job was dispatched for.
#[derive(Queueable)]
pub struct CountIssues {
    pub label: String,
    pub reinitialize: bool,
}

#[job]
impl CountIssues {
    fn middleware(&self) -> impl IntoMiddleware {
        self.reinitialize.then(InitializeTenancyForJob::new)
    }

    async fn handle(self, audit: Inject<Audit>) -> laravel::Result<()> {
        let count = Issue::scoped().count().await?;
        audit.push(format!("{} job {} sees {count}", self.label, current()));
        Ok(())
    }
}

pub fn application(directory: &TempDir) -> Application {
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
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains([CENTRAL]));
            config.queue.default = "sync".into();
        })
        .with_services(|services| {
            services.instance(Audit::default());
        })
        .with_events(|events, _| {
            events.listen(
                |event: Event<TenancyInitialized>, audit: Inject<Audit>| async move {
                    audit.push(format!("initialized {}", event.tenant_id()));
                },
            );
            events.listen(
                |event: Event<TenancyEnded>, audit: Inject<Audit>| async move {
                    audit.push(format!("ended {}", event.tenant_id()));
                },
            );
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_domain())
                    .group(|route| {
                        route.get("/domain/issues", titles);
                    });
                route
                    .middleware(InitializeTenancy::by_subdomain())
                    .group(|route| {
                        route.get("/subdomain/issues", titles);
                    });
                route
                    .middleware(InitializeTenancy::by_domain_or_subdomain())
                    .group(|route| {
                        route.get("/either/issues", titles);
                    });
                route
                    .middleware(InitializeTenancy::by_path())
                    .group(|route| {
                        route.get("/{tenant}/issues", titles);
                        route.post("/{tenant}/issues", store);
                    });
                route
                    .middleware(InitializeTenancy::by_request_data())
                    .group(|route| {
                        route.get("/header/issues", titles);
                    });
                route
                    .middleware(InitializeTenancy::by_path().model::<Customer>())
                    .group(|route| {
                        route.get("/customers/{tenant}/name", tenant_name);
                    });
                route.get("/central/issues", titles);
            });
        })
        .create()
}

pub async fn setup() -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

pub struct World {
    pub acme: Tenant,
    pub globex: Tenant,
}

/// Two tenants with domains and issues of their own.
pub async fn world(app: &Application) -> World {
    let world = app
        .scope(async || {
            let acme = create!(Tenant {
                data: Json(serde_json::json!({ "name": "Acme" }))
            })
            .await?;
            let globex = create!(Tenant {
                data: Json(serde_json::json!({ "name": "Globex" }))
            })
            .await?;
            for (tenant, domain, subdomain) in [
                (&acme, "acme.com", "acme"),
                (&globex, "globex.com", "globex"),
            ] {
                create!(Domain {
                    domain,
                    tenant_id: tenant.id.clone()
                })
                .await?;
                create!(Domain {
                    domain: subdomain,
                    tenant_id: tenant.id.clone()
                })
                .await?;
            }
            laravel_tenancy::run(&acme, async || {
                create!(Issue {
                    title: "acme: login broken"
                })
                .await?;
                create!(Issue {
                    title: "acme: slow search"
                })
                .await?;
                Ok::<_, laravel::Error>(())
            })
            .await??;
            laravel_tenancy::run(&globex, async || {
                create!(Issue {
                    title: "globex: invoice missing"
                })
                .await?;
                Ok::<_, laravel::Error>(())
            })
            .await??;
            Ok::<_, laravel::Error>(World { acme, globex })
        })
        .await
        .unwrap();
    audit(app).await;
    world
}

/// The first two addresses `localhost` resolves to that a listener can bind, in the order the
/// resolver gives them. `None`, with a note on stderr, where there aren't two (an `/etc/hosts`
/// with `127.0.0.1` only, or `::1` listed with IPv6 turned off): a test that needs two addresses
/// is skipped there rather than failing for the environment.
pub async fn two_localhost_addresses() -> Option<[std::net::SocketAddr; 2]> {
    let mut usable = Vec::new();
    let resolved: Vec<_> = tokio::net::lookup_host(("localhost", 0))
        .await
        .map_or_else(|_| Vec::new(), Iterator::collect);
    for address in &resolved {
        if tokio::net::TcpListener::bind(address).await.is_ok() {
            usable.push(*address);
        }
        if let [first, second] = usable[..] {
            return Some([first, second]);
        }
    }
    eprintln!(
        "skipped: localhost needs two addresses a listener can bind, it has {usable:?} of {resolved:?}"
    );
    None
}
