# laravel-tenancy

Multi-tenancy for [Laravel for Rust](https://github.com/laravel/rust-framework) (`laravel-rust` 0.1),
inspired by [stancl/tenancy](https://tenancyforlaravel.com) v4.

It covers **single-database tenancy**: every tenant shares one database, and the rows of each
tenant are separated by a `tenant_id` column.

- `Tenant` and `Domain` models with migrations (UUID keys), or your own tenant model.
- The current tenant lives in Laravel's **context**: `initialize`, `end`, `run` (`Tenant::run`),
  `central`, `tenant()`, `tenant_id()`, `initialized()`.
- Identification middleware by **domain**, **subdomain**, **domain or subdomain**, **path** and the
  `X-Tenant` **header**, with central domains.
- `BelongsToTenant`: tenant-scoped queries and a `creating` hook that fills `tenant_id`.
- **Queued jobs** run for the tenant they were dispatched for, plus a job middleware that
  re-initializes it (`QueueTenancyBootstrapper`).
- `TenancyInitialized` / `TenancyEnded` events.

## Installation

```toml
[dependencies]
laravel = { package = "laravel-rust", version = "0.1", features = ["database-postgres"] }
laravel-tenancy = { git = "…", default-features = false, features = ["database-postgres"] }
```

The crate enables `database-sqlite` by default. Pick the same driver feature as your application
(`database-sqlite`, `database-postgres` or `database-mysql`). It depends on `laravel-rust` with a
caret requirement (`0.1`), so it combines with any 0.1.x application.

## Usage

```rust,ignore
use laravel::model::{create, model};
use laravel::time::Timestamp;
use laravel_tenancy::{BelongsToTenant, InitializeTenancy, TenancyConfig, Tenant, TenantId};

// 1. A migration file included by `laravel::db::migrations!("database/migrations")`.
pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
    laravel_tenancy::migrate(tx).await?; // tenants + domains
    tx.schema().create("issues", |table| {
        table.id();
        laravel_tenancy::tenant_id_column(table, "tenants");
        table.string("title");
        table.timestamps();
    }).await
}

// 2. A model that belongs to a tenant. `hooks` lets the macro fill `tenant_id` on create.
#[model(hooks)]
pub struct Issue {
    pub id: i64,
    pub tenant_id: TenantId,
    pub title: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);

async fn index() -> laravel::Result<laravel::http::Json<Vec<Issue>>> {
    // Only the current tenant's issues.
    Ok(laravel::http::Json(Issue::scoped().get().await?))
}

// 3. The application.
fn main() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                // acme.support.test/issues
                route.middleware(InitializeTenancy::by_subdomain()).group(|route| {
                    route.get("/issues", index);
                });
                // support.test/{tenant}/issues
                route.middleware(InitializeTenancy::by_path()).group(|route| {
                    route.get("/{tenant}/issues", index);
                });
            });
        })
        .run()
}

// 4. Anywhere in the application (requests, commands, jobs, `Application::scope`).
async fn report(tenant: &Tenant) -> laravel::Result<u64> {
    laravel_tenancy::run(tenant, async || Issue::scoped().count().await).await?
}
```

### Your own tenant model

Support's tenant is a `Customer`. Any model with a `Uuid` key that derives `Deserialize` works:

```rust,ignore
#[model(table = "customers")]
#[derive(serde::Deserialize)]
pub struct Customer { pub id: TenantId, pub name: String }

impl laravel_tenancy::TenantModel for Customer {
    fn query() -> laravel::db::Builder<Self> { Self::query() }
}

route.middleware(InitializeTenancy::by_domain().model::<Customer>());
let customer: Option<Customer> = laravel_tenancy::tenant();
```

Create its tables with `migrate_domains(tx, "customers")` and `tenant_id_column(table, "customers")`.

### Scoping

Laravel for Rust has no global scopes, so the scope is an explicit query entry point:

| stancl/tenancy | laravel-tenancy |
| --- | --- |
| `Issue::query()` with `TenantScope` | `Issue::scoped()` (filters only while a tenant is current, as `TenantScope`) |
| — | `Issue::strict()?` (fails with `Error::NotInitialized` in the central context) |
| `Issue::withoutTenancy()` | `Issue::central()` |
| `Issue::where('tenant_id', $id)` | `Issue::for_tenant(id)` |
| `creating` fills `tenant_id` | `belongs_to_tenant!` (or `fill_tenant` in your own `Hooks`) |

`Issue::query()`, `Issue::find(..)` and relations stay unscoped: read tenant-owned models through
`scoped()`/`strict()`. While a tenant is current, updates can't change `tenant_id`
(`Error::TenantChanged`); central code can.

### Queued jobs

Laravel stores the dispatcher's context in every job payload, so a job dispatched while a tenant
is current runs with that tenant's key and `scoped()` queries just work. Add the middleware to
reload the tenant from the database and dispatch the tenancy events around the job:

```rust,ignore
#[job]
impl SendDigest {
    fn middleware(&self) -> impl IntoMiddleware {
        laravel_tenancy::InitializeTenancyForJob::<Customer>::using()
    }
    async fn handle(self) -> laravel::Result<()> { /* … */ Ok(()) }
}
```

Dispatch inside `laravel_tenancy::central(..)` to queue a job without a tenant.

### Events

`TenancyInitialized { tenant_id }` and `TenancyEnded { tenant_id }`, listened as any Laravel event
(`events.listen(|event: Event<TenancyInitialized>| async move { … })`).

### Configuration

`TenancyConfig { central_domains, path_parameter }`, set with `with_config` or read by
`service_provider()` from `TENANCY_CENTRAL_DOMAINS` (comma separated) and
`TENANCY_PATH_PARAMETER` (default `tenant`). With no central domains, the host of `APP_URL` is
the central domain.

## Compared with stancl/tenancy

Covered: tenant and domain models, `initialize`/`end`/`run`/`central`, identification by domain,
subdomain, domain-or-subdomain, path and header with central domains, `BelongsToTenant` with
`tenant_id` auto-fill, queue tenancy, `TenancyInitialized`/`TenancyEnded`.

Not yet:

- Multi-database tenancy: `DatabaseTenancyBootstrapper`, tenant database creation/migration,
  `tenants:migrate` and other commands.
- Cache, filesystem, Redis and URL bootstrappers.
- Identification by request data from the query string or cookie, and by `Origin` header;
  resolver caching; `PreventAccessFromUnwantedDomains`; `onFail` customisation (failures are `404`).
- The rest of the events (`TenantCreated`, `InitializingTenancy`, `BootstrappingTenancy`, …) and
  the job pipelines that react to them.
- Global scopes (the framework has none): `scoped()` must be called explicitly, relation queries
  and `find` are unscoped. `BelongsToPrimaryModel` / nested scoping.
- Virtual columns (`data` is a plain JSON column), `HasInternalKeys`, impersonation tokens,
  `tenant_id` of a type other than UUID, nullable `tenant_id` columns.
- Row-level security (`RLS`) and user impersonation.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## License

MIT
