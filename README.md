# laravel-tenancy

Multi-tenancy for [Laravel for Rust](https://github.com/laravel/rust-framework) (`laravel-rust` 0.7),
a port of [stancl/tenancy](https://tenancyforlaravel.com) **v4** (the unreleased `dev-master`).

- **Single-database tenancy**: `tenant_id` columns, scoped queries, PostgreSQL row-level security.
- **Multi-database tenancy**: a database (or schema) per tenant on SQLite, PostgreSQL and
  MySQL/MariaDB, with tenant migrations, seeders, pipelines and `tenants:*` commands.
- The v4 lifecycle: `initialize`/`end`/`run`/`central`, bootstrappers and their events.
- Identification by domain, subdomain, path, request data and `Origin`, with a resolver cache.
- Queues, cache, storage, sessions, maintenance mode, pending tenants, impersonation and
  resource syncing.

## Installation

```toml
[dependencies]
laravel = { package = "laravel-rust", version = "0.7", features = ["database-postgres"] }
laravel-tenancy = { package = "laravel-tenancy-rs", version = "0.9", default-features = false, features = ["database-postgres"] }
```

The crate enables `database-sqlite` by default; select the driver features your application
uses (`database-sqlite`, `database-postgres`, `database-mysql`), and `mail-smtp` to send tenants'
mail over SMTP. `laravel-rust` is a caret
dependency (`0.7`), so the crate combines with any 0.7.x application.

## Upgrading from 0.8

0.9.0 fixes ways for a tenant to reach other tenants' data; see [CHANGELOG.md](CHANGELOG.md). An
existing installation also needs these steps:

- **MySQL, a user per tenant**: unless `partial_revokes` is on, revoke each user's grant and grant it
  again with every `_` of the database name written `\_`.
- **PostgreSQL, a user per tenant**: run `REVOKE CONNECT ON DATABASE "<name>" FROM PUBLIC` on each
  tenant database, and consider it for the central one. Grant `CONNECT` to other roles that need it.
- **PostgreSQL names over 63 bytes**: PostgreSQL cut them. Set the tenant's `tenancy_db_name` to the
  name the database really has, once you know no other tenant shares it.
- **Row-level security**: run `tenants:rls` again.
- **Cache and Redis**: tenants whose key has `%` or the character after `%tenant%` in the prefix (`_`
  by default) get a new prefix, and so does every tenant under a prefix where nothing, or a `%`,
  follows `%tenant%`. Cached values are computed again; rename Redis keys you keep.
- **Inertia**: with a database per tenant or row-level security, attach its middleware after the
  identification middleware. See [After the route](#after-the-route).
- **Middleware around tenant routes**: what it does after the route is the tenant's now; wrap central
  work in `central(..)`.
- **Resource syncing**: `attach` each central resource to the tenants that share it. A tenant's copy
  with a new global id can create its central resource with `Syncable::create_central`.

Validate the tenant keys users choose (letters, digits, `-` and `_`, short enough for the database
name), and never fill a tenant's `data` with unfiltered input: its `tenancy_*` keys choose the
database and its credentials.

## Upgrading from 0.7

Upgrade your application to Laravel Rust 0.7 before using Tenancy 0.8.

## Upgrading from 0.6

0.7.0 requires laravel-rust 0.5: follow its upgrade guide. The crate's API is unchanged.
`run(..)`, `run_for_multiple(..)` and `central(..)` now put the application's language back when
they end (see [Language](#language)): code that relied on a `lang::set_locale` inside such a block
lasting after it has to set the language outside. See [CHANGELOG.md](CHANGELOG.md).

## Upgrading from 0.5

0.6.0 requires laravel-rust 0.4: follow its upgrade guide. The crate's API is unchanged.
A tenant connection derived with its own credentials no longer inherits the template's
`password_provider`. On SQLite, a transaction on a writable connection now holds the write lock
from its start, so a second writable connection to the central database file blocks central
writes while its transaction is open; see [CHANGELOG.md](CHANGELOG.md).

## Upgrading from 0.4

0.5.0 requires laravel-rust 0.3: follow its upgrade guide (`AnyTransaction` → `Transaction`,
`AnyConnection` → `Connection`, `db::sqlx::AssertSqlSafe` → `db::AssertSqlSafe`, …). Tenant
migrations take `&mut laravel::db::Transaction<'_>`, and the crate's functions that took or
returned `AnyConnection`/`AnyTransaction` now use `Connection`/`Transaction`.

## Upgrading from 0.3

0.4.0 breaks a few struct literals and exhaustive matches (the full list is in
[CHANGELOG.md](CHANGELOG.md)):

- `CurrentTenant { id, attributes }` → `CurrentTenant::new(id, attributes)`, or
  `tenant.to_current()`, which also records the tenant's model.
- `TenantOptions { … }` → `TenantOptions::default()`, then set its fields.
- `DatabaseTenancyConfig { … }` and `TenancyConfig { … }` literals need `..Default::default()`.
- `match` on `Error` or `PipelineStep` needs a `_` arm: both are `#[non_exhaustive]` now.

## Quick start (single database)

```rust,ignore
use laravel::model::{create, model};
use laravel::time::Timestamp;
use laravel_tenancy::{BelongsToTenant, InitializeTenancy, TenancyConfig, Tenant, TenantId};

// A central migration (included by `laravel::db::migrations!`).
pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    laravel_tenancy::migrate(tx).await?; // tenants + domains
    tx.schema().create("issues", |table| {
        table.id();
        laravel_tenancy::tenant_id_column(table, "tenants");
        table.string("title");
        table.timestamps();
    }).await
}

#[model(hooks)]
pub struct Issue {
    pub id: i64,
    pub tenant_id: TenantId,
    pub title: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
// BelongsToTenant + a `creating` hook that fills tenant_id + an `updating` guard.
laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);

async fn index() -> laravel::Result<laravel::http::Json<Vec<Issue>>> {
    Ok(laravel::http::Json(Issue::scoped().get().await?)) // the current tenant's issues
}

fn main() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| { providers.add(laravel_tenancy::service_provider()); })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.middleware(InitializeTenancy::by_subdomain()).group(|route| {
                    route.get("/issues", index); // acme.support.test/issues
                });
            });
        })
        .run()
}

// Anywhere (requests, commands, jobs, `Application::scope`):
async fn open_issues(tenant: &Tenant) -> laravel::Result<u64> {
    laravel_tenancy::run(tenant, async || Issue::scoped().count().await).await?
}
```

## Tenants

`Tenant` (`tenants` table) has a string key (a UUID v7 when none is given), a `data` JSON column for virtual columns and internal
keys (`tenancy_db_name`, …) and a `pending_since` column. Storage directories, public symlinks
and log directories are named after the key, so they refuse a key that is empty, starts with a
dot, or holds a path separator or a NUL. On a case-insensitive file system (macOS's and
Windows's defaults) two keys that differ only in case, such as `acme` and `ACME`, name the same
directories and share their files: keep keys distinct beyond case there, for example lowercase.
`CurrentTenant`, the copy the context stores, also records the model it was read through
(`CurrentTenant::model()`), so two models' tenants that share a key stay apart. Since 0.4.0, its
fields aren't all public, so build one with `CurrentTenant::new(id, attributes)` (a copy of no
known model) or `TenantModel::to_current()`.
Use your own model — Support's `Customer` — by
implementing [`TenantModel`]:

```rust,ignore
#[model(table = "customers")]
#[derive(serde::Deserialize)]
pub struct Customer { pub id: TenantId, pub name: String, /* … */ }

impl laravel_tenancy::TenantModel for Customer {
    fn query() -> laravel::db::Builder<Self> { Self::query() }
    // Only needed for multi-database credentials and maintenance mode:
    // async fn write_internal(&mut self, values: serde_json::Map<String, Value>) -> laravel::Result<()>
}

// Register it: the provider listens to its model events, the config resolves it.
providers.add(laravel_tenancy::TenancyServiceProvider::<Customer>::for_model());
config.set(TenancyConfig::default().model::<Customer>());
```

Tenant queries (`TenantModel::central_query`, `Domain::central_query`) always use the central
connection (`CentralConnection`). A model that overrides `find_tenant` (or whose `query()` reads
other rows, another table, view or connection) must also override `find_tenant_fresh` and
`find_tenant_committed`, reading the same rows on the writer (`use_write_connection()`):
writes through the crate are published with `find_tenant_fresh` once they commit, and `central`,
`run` and `reinitialize` reload the tenant they restore with `find_tenant_committed`, which also
reads outside any open transaction (`outside_transaction()` on the central connection), so a
restore never picks up rows that may still roll back.
Domains are lowercased and can't be taken twice;
`Domain::create_for(tenant, "acme.com")` and `Domain::of_tenant(tenant)` replace `HasDomains`.
Single-domain tenants (`SingleDomainTenant`) use `TenancyConfig::single_domain_column`.

## Lifecycle, bootstrappers and events

| Function | v4 |
| --- | --- |
| `initialize(&tenant)`, `initialize_by_id::<T>(id)` | `tenancy()->initialize()` |
| `end()`, `reinitialize()` | `end()`, `reinitialize()` |
| `run(&tenant, async \|\| …)`, `central(async \|\| …)` | `$tenant->run()`, `tenancy()->central()` |
| `run_for_multiple(tenants, \|t\| …)` | `runForMultiple()` |
| `tenant::<T>()`, `tenant_or_fail::<T>()`, `tenant_id()`, `current()`, `initialized()` | `tenant()`, `Tenant::currentOrFail()` |

The tenant lives in Laravel's context, so it is per request/command/job and appears on every
log line (`tenant_id`). Events follow v4's order: `InitializingTenancy` → `BootstrappingTenancy`
→ bootstrappers → `TenancyBootstrapped` → `TenancyInitialized`, and `EndingTenancy` →
`RevertingToCentralContext` → bootstrappers revert (reverse order, only those that ran) →
`RevertedToCentralContext` → `TenancyEnded`. A failing bootstrapper reverts the others and leaves
the context central.

Write a bootstrapper by implementing `TenancyBootstrapper` and add it with
`TenancyConfig::bootstrapper(..)`. Bundled:

| Bootstrapper | Effect |
| --- | --- |
| `database::DatabaseTenancyBootstrapper` (`.harden()`) | tenant database connection |
| `rls::PostgresRlsBootstrapper` | RLS role + `SET my.current_tenant` per pooled connection |
| `cache::CacheTenancyBootstrapper` | tenant prefix in the `tenancy` cache store |
| `filesystem::FilesystemTenancyBootstrapper` | tenant root for `filesystem::disk(..)` |
| `cache::RedisTenancyBootstrapper` | tenant prefix for `cache::redis_key(..)` |

Queues need no bootstrapper (see below).

### Language

`lang::set_locale` changes the language of the whole request, command or job, not of the tenant.
`run(..)`, `run_for_multiple(..)` and `central(..)` put back the language they found, also after an
error, a panic or a cancelled future, and each block (each tenant of `run_for_multiple`) starts with
its caller's language, less what the bootstrappers of the caller's tenant revert. `initialize(..)`, `end()` and the identification middleware leave the language
alone, so a response rendered after the tenant's routes keeps the one the request chose.

To give each tenant a language, write a bootstrapper that saves `lang::locale()` with `state::set`,
calls `lang::set_locale` with the tenant's, and sets the saved one again in `revert`. A job
dispatched for a tenant then runs in its language, which laravel-rust copies into the job. In a
`tenants:run` subprocess the bootstrappers run at boot and only their `state` reaches the command's
context, so there the command sets the language itself.

## Identification

```rust,ignore
InitializeTenancy::by_domain()               // acme.com
InitializeTenancy::by_subdomain()            // acme.support.test
InitializeTenancy::by_domain_or_subdomain()
InitializeTenancy::by_path()                 // /{tenant}/…  (TenancyConfig::path_parameter)
InitializeTenancy::by_request_data()         // X-Tenant header, ?tenant=, tenant cookie
InitializeTenancy::by_origin_header()
    .model::<Customer>()                     // the tenant model
    .on_fail(OnFail::Continue)               // or OnFail::Respond(..); default: 404 error
    .universal()                             // no tenant named → serve centrally
```

- `TenancyConfig::tenant_column` matches path/request data against another column (a slug).
- `TenancyConfig::resolver_cache = Some(duration)` caches identifications; model events of
  tenants and domains invalidate them (`invalidate_tenant`, `invalidate_domain`).
  On a cache miss the resolver reads the domain and tenant from the central writer so
  a lagging replica cannot refill an invalidated entry with stale data. With the cache
  disabled, lookups keep the configured read connection.
  During a database transaction the resolver reads the database directly and leaves the
  shared cache untouched. Domain lookups and invalidation use the same lowercase key.
- `PreventAccessFromUnwantedDomains::{TenantRoutes, CentralRoutes}`,
  `maintenance::CheckTenantForMaintenanceMode` and `ScopeSessions` are route middleware.
- `routes::clone_routes_as_tenant(route, "tenant", |r| …)` registers routes centrally and under
  `/{tenant}`; `routes::tenant_url` / `redirect_to_domain` replace `CrossDomainRedirect`.

### After the route

The tenant stays current until the request ends. The middleware around the identification middleware is
the tenant's too, once the route returned, and so are the jobs it dispatches: use `central(..)` for
central work. Only the default connection is central again there.

**Inertia** computes lazy and deferred props, lazy shared ones included, in its own middleware, after the
route's. With a database per tenant or row-level security, attach it after the identification middleware instead of in
the `web` group, or those props query the central connection, where row-level security doesn't apply:

```rust,ignore
route
    .middleware(InitializeTenancy::by_subdomain())
    .middleware(inertia::middleware(HandleInertiaRequests))
    .group(|route| { /* tenant pages */ });
```

With a single database, `scoped()` filters those props by the tenant wherever Inertia's middleware is.
In the `web` group, a value `share` computes directly, without `inertia::lazy`, has no tenant: `share`
runs before the identification middleware there. Make it lazy, or attach Inertia's middleware after.

Don't call `central(..)`, `run(..)` or `initialize(..)` **inside** a lazy or deferred prop. Inertia
computes a page's props at the same time in one context, so the other props would read every tenant's
rows, or the other tenant's. Use `Model::central()`, `Model::for_tenant(id)` or
`database::on_central(..)` there, or compute the value in the handler.

**Streamed bodies and background tasks** (`task::background`, `task::spawn`) keep the request's tenant.
They share the request's context, so don't call `run(..)`, `central(..)` or `initialize(..)` in them
while the request is still running, nor in the handler or the middleware inside the identification
middleware while they run. A `central(..)` or `run(..)` block of the middleware around the route
changes nothing for what they read, but decides for the jobs they dispatch at that very moment; there,
prefer a block to `initialize(..)` or `end()`, which decide for those jobs until the request ends. For
work that must not depend on the request, dispatch a queued job from the handler, or pass the tenant's
key explicitly (`Model::for_tenant(id)`).

A body that is pulled lazily (`Streamed::new`, `JsonStream`) runs on the central default connection:
with a database per tenant or row-level security, wrap its queries in `database::scoped(..)` or use
`Streamed::channel`.

## Single-database scoping

laravel-rust has no global scopes, so the scope is an explicit entry point:

| v4 | laravel-tenancy |
| --- | --- |
| `Issue::query()` with `TenantScope` | `Issue::scoped()` — filters while a tenant is current |
| — | `Issue::strict()?` — fails in the central context |
| `withoutTenancy()` | `Issue::central()` |
| `BelongsToPrimaryModel` + `ParentModelScope` | `belongs_to_primary_model!(Comment, issue_id, Issue)` |
| `HasScopedValidationRules` | `scoped_unique(Issue::title, v)`, `scoped_exists(..)` |
| `FillsCurrentTenant` | `belongs_to_tenant!` / `fill_tenant` in your own `Hooks` |

`Model::query()`, `find` and relations stay unscoped. For enforcement in the database itself,
use PostgreSQL RLS: configure `TenancyConfig::rls` (`RlsManager::Table` derives policies from
foreign keys and `rls`/`no-rls` column comments, `RlsManager::Models` from a list), run
`tenants:rls` (it works on `RlsConfig::schema`, `public` by default, and grants the RLS role
access only to tables with a policy and to `RlsConfig::shared_tables`), and add
`PostgresRlsBootstrapper`.

## Multi-database tenancy

```rust,ignore
use laravel_tenancy::{database::*, lifecycle::Pipelines};

config.set(
    TenancyConfig::default()
        .bootstrapper(DatabaseTenancyBootstrapper::default())
        .database(
            DatabaseTenancyConfig::default()   // prefix "tenant", SQLite/PostgreSQL/MySQL managers
                .migrations(laravel_tenancy::tenant_migrations! {
                    "2026_12_01_000000_create_notes" => tenant::create_notes, down = tenant::drop_notes;
                })
                .seeder(|| async { /* … */ Ok(()) }),
        )
        // TenantCreated → CreateDatabase, MigrateDatabase; TenantDeleted → DeleteDomains, DeleteDatabase
        .pipelines(Pipelines::multi_database()),
);
```

- Managers: `SqliteDatabaseManager` (a file per tenant, `:memory:`), `PostgresDatabaseManager`,
  `PostgresSchemaManager` (`search_path`), `MySqlDatabaseManager`, and the permission-controlled
  PostgreSQL/MySQL managers that create a user per tenant. Implement `TenantDatabaseManager` for
  others. Credentials and names are stored as internal tenant attributes.
- Each tenant gets a registered connection `tenant_{key}`. laravel-rust switches the default
  connection per *future*, so `run`, `central`, the middleware and the job middleware run their
  work on the tenant connection; after a bare `initialize`, wrap work in `database::scoped(..)`.
- Pipelines run synchronously or queued (`Pipelines::queued()`); custom steps with
  `Pipelines::step(name, |tenant| …)`.
- A queue worker must know the model of the tenants its jobs carry. `TenancyServiceProvider` takes
  care of its own model; for another tenant model without one, call
  `TenantModelHandle::of::<Model>()` in a service provider of the application.
- A queued pipeline's job carries the tenant as it was, its `data` included, so protect the queue's
  storage as you protect the tenants table: both hold the tenants' database credentials. A queued
  deletion acts on the names it carries, so let it finish before you create a tenant with the same
  key. A tenant's `Debug` output also shows its `data`: don't log it.
- Tenant connections are re-registered when their configuration changes (template, database,
  credentials). In-memory SQLite tenant databases are the exception: while their source stays
  the same they keep their connection, and so their previous pool settings, because replacing it
  would destroy the database. This works for every form laravel-rust opens in memory: `:memory:`
  (also percent-encoded), an empty file name, `?mode=memory`, and typed options flagged as
  in-memory. laravel-rust opens a shared-cache (`cache=shared`) in-memory source as one database
  for the whole process, which tenants would share, so a tenant connection whose manager returns
  one (the built-in manager or your own) is refused with `InvalidDatabaseParameter`, as is a
  read or write endpoint that is an in-memory SQLite database, or any read or write endpoint of an
  in-memory tenant database (laravel-rust opens each endpoint in a pool of its own, and an
  in-memory replica is a database of its own); the built-in
  `:memory:` tenant database is a private `sqlite::memory:` database. A private in-memory
  database lives in its physical connection, so every in-memory tenant connection keeps a single
  connection that never expires (`max_connections = 1`, no idle timeout or maximum lifetime),
  whatever pool settings the manager returned. A source laravel-rust opens in memory by its
  `:memory:` file name alone (`sqlite://%3Amemory%3A`, typed options without `in_memory`) also
  gets the `in_memory` flag, which laravel-rust's pool needs to keep that connection when a
  transaction is dropped uncommitted. A relative `file:` filename (`file::memory:`,
  `file:t?vfs=memdb`) is a URI
  only under an empty base path (laravel-rust puts the database manager's base path in front of
  every relative filename, which makes it a file on disk), and that base path can't be read, so
  such a name is always treated as in-memory. Known limitation: under a non-empty base path it
  is a file on disk that is still kept like an in-memory database, and so stays out of the
  connection cap below. Under an empty base path such a URI database can't carry the
  `in_memory` flag (it would turn the file names of other base paths into memory), so a
  transaction dropped uncommitted closes its connection and the database with it.
- Tenant connections stay registered (each with its own pool) until their configuration
  changes, so by default every tenant served keeps one. laravel-rust runs a query once more when
  its connection is lost, on a new connection of the same pool: the same tenant's database,
  `search_path`, or row-level security role and session variable. Session settings you change with a
  query of your own don't survive that; set them with `ConnectionConfig::initialize`. A write
  outside a transaction may be applied twice. To bound them, set
  `DatabaseTenancyConfig::max_open_connections(Some(n))` (or `TENANCY_MAX_OPEN_CONNECTIONS`;
  off by default, which keeps the previous behaviour). Beyond `n`, registering a tenant
  connection closes the least recently used one that no scope is using and dispatches
  `database::TenantConnectionEvicted` (in the background). `run`, `scoped`, the identification
  and job middleware and the database jobs hold a `ConnectionLease` while they run, so a
  running scope never loses its connection; an evicted connection is registered again the
  next time a scope or `tenant_connection()` needs it. When every open connection is busy, the
  cap is exceeded temporarily rather than waiting (which could deadlock nested scopes) or
  failing; a connection whose scope just ended stays open until the next registration or scope
  end of another connection closes it as the least recently used idle one, so the overshoot is
  at most the busy connections plus one. In-memory SQLite tenant
  connections (including the relative `file:` names above) are never evicted and don't count
  against the cap. Outside those scopes, hold
  `database::lease_connection(name)` while using a tenant connection directly.
- Tenant migrations have their own runner (laravel-rust's migrator only runs forward and records
  in a fixed `migrations` table): `tenant_migrations` table, one transaction per migration,
  reversible steps.

## Queues

Laravel copies the dispatcher's context into each job, so a job dispatched in a tenant context
runs with that tenant and `scoped()` queries just work. Add `InitializeTenancyForJob::<T>::using()`
to a job's middleware to reload the tenant, run its bootstrappers (the database connection) and
dispatch the events. Dispatch inside `central(..)` for a central job.

laravel-rust's lock for a unique job (`#[job(unique)]`) knows the job and its `unique_id`, not the
tenant: while one tenant's job is queued, another tenant's is skipped, and `dispatch` returns `None`.
Unless the job is unique across tenants, put the tenant in the ID. It is read in the context of the
dispatch:

```rust,ignore
#[job(unique)]
impl SendDigest {
    fn unique_id(&self) -> String {
        laravel_tenancy::tenant_id().unwrap_or_default()
    }
    // …
}
```

The lock is taken in the default cache store, which can't be the `tenancy` one (see
[Cache, storage, Redis](#cache-storage-redis)).

The middleware scopes the handler only. laravel-rust restores a job's model fields before any job
middleware, on the worker's default connection, and runs `failed` hooks and a chain's `catch`
callbacks outside it: a job whose models live in another database than the worker's default
carries their keys and loads them in the handler.

## Mail

`MailConfigBootstrapper` rewrites the mailer's configuration per tenant; laravel-rust builds its
mailers at boot, so the service provider registers a `tenant` mail driver instead. Its transport
sends with the current tenant's mail server and refuses the email when no tenant is current or the
tenant has none, so a failover mailer falls through to the application's mailer:

```rust,ignore
use laravel_tenancy::mail::{self, MailSettings, TenantMailer};

// In `with_config`: adds the `tenant` mailer and a `tenancy` failover (`tenant`, then `resend`),
// and makes `tenancy` the default mailer.
TenantMailer::smtp().register(&mut config.mail, "resend");

// Stored encrypted in the tenant's internal `tenancy_mail` attribute.
mail::set_mail(tenant.id, &MailSettings::new("smtp.acme.test", 587).credentials("acme", "secret")).await?;
mail::mail(tenant.id).await?;        // Option<MailSettings>
mail::forget_mail(tenant.id).await?; // back to the fallback mailer
```

- Settings are read from the tenant's row in `TenancyConfig::model` on every send, so changes
  apply at once. A tenant that model doesn't have (deleted since its mail was queued, or
  identified with another model, such as a route's `.model::<Customer>()`, even one sharing a
  key with a row of that model) has no mail server:
  its mail goes to the fallback. A `CurrentTenant` remembers the model it was made from
  (`to_current()`, every tenant the crate reads), so `initialize_current`, `run_current` and the
  database helpers keep it; only a copy built with `CurrentTenant::new` (or `fake_tenant`) is
  taken as a row of `TenancyConfig::model`. Queued mail carries the dispatcher's context, so the
  worker sends with the tenant that queued it.
- `send_background` shares the live context: an unpinned background email uses whichever tenant
  is current when its transport runs, possibly the central context or another tenant after a
  nested `run(..)` restores it. Wrap such mailables in `mail::pinned(..)`, which fixes the tenant
  while the email is rendered:
  `mail::to(to).send_background(laravel_tenancy::mail::pinned(message))?`.
- `set_mail` checks only what needs no network (host, port, credentials). The transport's own
  rules, such as `Smtp`'s ports and private-host checks, apply when sending: settings it refuses
  make that tenant's mail fall through to the fallback, with the reason in the failover's warning.
- SMTP needs the `mail-smtp` feature (`lettre` over rustls). `Smtp` refuses private or local
  hosts, ports other than 25/465/587/2525 and unencrypted connections unless built with
  `Smtp::default().allow_private_hosts()` (for Mailpit and the like). It tries the host's
  checked addresses one at a time, in order. The server may stay silent, or stop taking data,
  for at most `Smtp::timeout` (twenty seconds by default; an address that doesn't answer makes
  way for the next), so a slow transfer that keeps moving is never cut, and
  `Smtp::max_duration` (45 seconds) caps the whole send, up to the server's answer to the
  message, below the queue worker's 60-second job timeout, so a queued email the server took is
  never cut and sent again. Certificates are checked as `lettre` checks them, for `STARTTLS` and implicit TLS
  alike; `Smtp::add_root_certificate(pem)?` also trusts a private CA. Any other sender, or a
  recording one in tests, implements `TenantTransport` and goes
  in `TenantMailer::new(..)`; a `tenant` mailer configured by hand takes `TenantMailer` or `Smtp`
  settings.
- The email keeps its rendered sender (`MAIL_FROM_ADDRESS` or `Message::from`). The failover logs
  a warning each time the `tenant` mailer passes an email on, including central mail. A tenant
  server that refuses an email, or fails before the whole message is sent, falls through to the
  fallback. With `Smtp`, a lost connection or a missing reply after the message was sent is
  reported to the error handler and counts as sent, so the email is never sent twice; a
  `TenantTransport` of your own should do the same, since any error makes the failover try the
  next mailer.

## Cache, storage, Redis

- Cache: register the `tenancy` cache store; with `CacheTenancyBootstrapper` its keys are
  prefixed per tenant:
  `config.cache.add_store("tenant", StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings { store: "redis".into() }))`.
  Use it by name, `laravel::cache::store("tenant")?`, or make it the default store if the
  application needs none of the following.
- Don't call `.memo()` on the `tenancy` store where one request, command or job visits several tenants:
  the framework memoizes under the key without the tenant's prefix, so a tenant would get another
  one's value.
- Locks and rate limits: the `tenancy` store has neither, whatever store it wraps, because
  laravel-rust 0.5 has no public way to take the wrapped store's locks for a given owner or to
  compare and swap in it. While it is the default store, everything that locks or limits through the
  default store fails: `cache::lock`, unique jobs, `rate_limit`, the `Throttle` middleware, login
  throttling, isolated commands, search syncing, and scheduled tasks that run on one server or
  without overlapping, unless they name another store. `flexible` on the `tenancy` store returns
  the stale value but can't refresh it in the background. An application that uses any of them
  keeps a plain store as the default. `cache::put` and the other functions of the default store then
  aren't prefixed: cache a tenant's data through `cache::store("tenant")?`, and put the tenant's key
  in the name of a lock, a limit or a `unique_id` that each tenant should have for itself.
- Storage: `filesystem::disk("local")` is rooted in `{root}/tenant{key}` while the bootstrapper
  is active; `create_tenant_storage`, `delete_tenant_storage`, storage symlinks and the
  `tenant_asset` handler mirror v4.
- Redis: `cache::redis_key(key)` prefixes keys with `RedisTenancyBootstrapper`.
- In both prefixes, `%` and the character after `%tenant%` are percent-encoded in the tenant's key,
  so no tenant's prefix begins with another's. A format where nothing, or a `%`, follows `%tenant%`
  gets a `_` there.

## Logs

Every log line written while a tenant is current carries `tenant_id` in its context, except between
the end of its route and the end of the request. Log channels are fixed at boot, so instead of v4's `LogChannelBootstrapper` the `logs` module adds an
opt-in `tracing` layer that also copies tenant lines into one JSON-lines file per tenant and day;
the application's channels still get every line, and central lines go only to them:

```rust,ignore
use laravel_tenancy::logs::TenantLogs;

Application::configure().with_logging(|logging, config| {
    // {base_path}/storage/logs/tenants/{tenant id}/{YYYY-MM-DD}.log (UTC dates)
    logging.layer(TenantLogs::from_config(config).layer());
    // or TenantLogs::new(dir), or TenantLogs::in_tenant_storage(config) for
    // {base_path}/storage/tenant{id}/logs/, with .level(LevelFilter::DEBUG) and .max_open_files(n)
});
```

A background thread writes the lines, keeping the most recently used files open. It lives as
long as the process, so call `logs::flush()` once the application has stopped, or the last lines
are lost:

```rust,ignore
fn main() -> std::process::ExitCode {
    let code = application().run();
    if let Err(error) = laravel_tenancy::logs::flush() {
        eprintln!("tenant logs couldn't be flushed: {error}");
    }
    code
}
```

Add `PipelineStep::DeleteLogs` to the `deleted` pipeline to delete a tenant's log files with it;
the process running the pipeline (the queue worker too, when it's queued) needs the `TenantLogs`
layer, or the step fails rather than leave the files behind.
`DeleteStorage` closes the files kept in the tenant's storage, and the log writers wait only
while it renames the directory aside before removing it. Lines a tenant logs after its logs were deleted (requests still running)
start new files. Both steps only reach the files open in the process running them: lines that
other processes still running for the tenant (a `tenants:run` child, a queue worker) write to a
file they already opened are lost, so stop those first.
In a `tenants:run` subprocess, lines go to the process tenant's files from the start, as its
accessors report it, and lines inside `central(..)` stay central.
Tenancy opens no `tenant` span itself, because the context field already marks the lines; to
export the tenant with OpenTelemetry spans, or to route a task spawned outside the application's
context, instrument it with `logs::span()`.

## More features

- **Pending tenants**: `Tenant::create_pending`, `Tenant::pull_pending_or_create`,
  `pending::pull_pending::<T>()`, `pending::clear_pending::<T>()` (`HasPending`).
- **Maintenance mode**: `maintenance::put_down(id, MaintenanceMode { secret, except, … })`,
  `bring_up(id)` and the `CheckTenantForMaintenanceMode` middleware.
- **Impersonation**: `impersonation::impersonate(tenant, user_id, redirect, remember)` and
  `make_response(token, ttl, &auth, &session, find_user)` on a tenant route.
- **Resource syncing**: `resource_syncing::{SyncMaster, Syncable}` with `attach`, `detach`,
  `central_saved`, `tenant_saved` and `central_deleted` over the `tenant_resources` pivot. A
  tenant changes only the resources attached to it, and creates new ones when the application
  implements `Syncable::create_central`.
- **Events**: tenancy lifecycle, `TenantCreated/Updated/Deleted`, `DomainChanged`, database
  (`DatabaseCreated`, `DatabaseMigrated`, …), pending, maintenance, storage symlinks, syncing.

## Tenant configuration

v4's `TenantConfigBootstrapper` writes tenant attributes into `config()`. In laravel-rust
`config()` is shared and fixed at boot, so tenant configuration is an explicit read API
instead: `tenant_config::config::<S>()` returns the application's section `S` with the current
tenant's values laid over it (and the section unchanged in the central context). `config()`
itself never changes. The application's own sections take part; they implement `TenantSection`
and derive `Serialize` and `Deserialize`.

```rust,ignore
use laravel_tenancy::tenant_config::{self, TenantSection};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Billing { pub stripe_key: String, pub currency: String, pub from: Sender }

impl TenantSection for Billing {
    const KEY: &'static str = "billing"; // stored in the tenant's `tenancy_config_billing`
    const ENCRYPTED: bool = true;        // overrides are encrypted with APP_KEY
}

// 1. Tenant attributes mapped to fields, as v4's `tenancy.tenant_config`:
config.set(TenancyConfig::default().tenant_config::<Billing>([("from.address", "contact_email")]));

// 2. Overrides stored on a tenant (a partial section; replaces its previous overrides):
tenant_config::set_config::<Billing>(tenant.id, json!({ "stripe_key": "sk_acme" })).await?;
tenant_config::forget_config::<Billing>(tenant.id).await?;

// Reading: the app's section, then mapped attributes, then stored overrides.
let billing = tenant_config::config::<Billing>()?;
let other = tenant_config::config_for::<Billing>(&some_current_tenant)?;
```

Objects merge field by field, other values replace the application's, and `null` keeps it.
Without tenant values the section is returned as the application set it; with them it goes
through JSON, so a field serde skips takes its default. `set_config` checks the overrides the
way a later read combines them (with the tenant's mapped attributes) before storing them, and
the current tenant, or the one a running `run`/`central` will restore, sees them at once.
Serde ignores unknown keys by default, so put `#[serde(deny_unknown_fields)]` on the section
(and on each struct nested in it) for `set_config` to reject a misspelled key with
`Error::InvalidTenantConfig`.
Errors never quote the values of an encrypted section. Reading a section the application
doesn't set returns `Error::ConfigSectionNotSet`; stored values that no longer fit it return
`Error::TenantConfigMismatch`.

## Commands

`tenants:list`, `tenants:migrate`, `tenants:migrate-fresh`, `tenants:rollback [--step]`,
`tenants:seed`, `tenants:down`, `tenants:up`, `tenants:pending-create`, `tenants:pending-clear`,
`tenants:rls`, `tenants:purge-impersonation-tokens`, `tenants:run`, with `--tenants`,
`--skip-tenants`, `--with-pending` and `--skip-failing`.

### `tenants:run`

```sh
app tenants:run --tenants <id> --skip-failing -- reports:send --since "last monday"
```

Runs any command once per tenant and reports each tenant's exit status. Put `--` before the
command when it follows `--tenants` or `--skip-tenants`. The arguments are passed on as given,
never re-split. Without `--skip-failing` the first failing tenant stops the run with its status.

laravel-rust gives every command a fresh context and has no public way to call one command from
another, so there are two modes:

- **Subprocess (any command).** For each tenant, `tenants:run` spawns the application's own
  executable (`std::env::current_exe()`, or `TENANCY_RUN_EXECUTABLE`) with
  `--no-interaction <command> <args…>` and `TENANCY_RUN_TENANT=<id>` (a key holding a NUL,
  which no environment variable can carry, goes as `TENANCY_RUN_TENANT_HEX=<hex of the key>`;
  code that checks for a `tenants:run` child should check both). In that process the
  provider initializes the tenant at boot. Every context then adopts it (`current()`, `tenant()`
  and the bootstrappers' state). Inside `central(..)` the context is central; leaving the
  tenant any other way, such as a failed `reinitialize()`, falls back to the process tenant. With database tenancy, the tenant's connection becomes the default connection,
  so plain model queries hit the tenant database. The central connection name is unchanged.
  Only the tenant's key goes into the environment. The process stays the tenant's: `end()` and
  initializing another tenant fail there; use `central(..)` and `run(other, ..)`, which scope
  their queries. A context adopts the tenant the first time a tenancy helper (`current()`,
  `scoped()`, …) runs in it, so log lines carry `tenant_id`, and queued jobs carry the tenant,
  only from then on; call `laravel_tenancy::initialized()` first in a command that needs them.

  **The tenant's connection is the process-wide default there**, so anything that names no
  connection outside `central(..)` and `run(..)` uses the tenant database: whatever the framework
  runs outside those blocks (a queue worker restoring a job's models or running its `failed`
  hook, see [Queues](#queues); scheduled tasks; request handling), and laravel-rust's
  database-backed stores configured without a connection: the database queue, failed-job
  records, batches and the database cache store. When commands run through `tenants:run` touch
  those stores, give them the central connection's name (`DB_QUEUE_CONNECTION`,
  `DB_QUEUE_FAILED_CONNECTION`, `DB_CACHE_CONNECTION`, `DB_CACHE_LOCK_CONNECTION`,
  `DatabaseFailedJobs::connection(..)`, `DatabaseBatches::connection(..)`). Queue workers,
  schedulers and servers run outside `tenants:run`, which refuses `queue:work`, `queue:listen`,
  `schedule:work`, `schedule:run` and `serve`.
- **In-process (opt-in).** Commands registered with
  `service_provider().tenant_command::<C>()` implement `commands::TenantCommand` (a
  `clap::Parser` with an async `handle(self, &mut Console)`). They run in this process inside
  `run(tenant, …)`, one tenant at a time, with no subprocess.

### Several tenants at once: `-p/--processes`

`tenants:migrate`, `tenants:migrate-fresh`, `tenants:rollback` and `tenants:seed` take
`-p/--processes <N>` (alias `--parallel`), as v4. The default, `1`, runs the tenants one by one in
the command's own process. With `N > 1` each tenant runs in a process of its own, up to `N` at
once: the command runs the application's binary again (`current_exe()`, or
`TENANCY_RUN_EXECUTABLE`, with `tenants:migrate --tenants=<key>`, or `--tenant-hex=<hex of the key>` for a key holding a NUL, plus `--step` / `--with-pending`). Each tenant's output is printed when its process ends,
every line prefixed with `[<tenant id>]`, then the failed tenants are listed. Without
`--skip-failing`, no tenant starts after the first failure (the running ones finish); with it,
every tenant runs. The command fails when any tenant failed.

They are processes rather than async tasks because laravel-rust's context values, where the
current tenant lives, are shared by every future of one command, so two tenants can't be current
in one process at once. `commands::spawn_for_tenant` runs one tenant's process, for commands of
your own.

What to check before raising `N`:

- **Binary**: the command must run from the application's binary (`cargo run -- tenants:migrate
  -p 4` or the built binary). Every process boots the application and reads `.env` again.
- **Connections**: each process has its own pools, so up to `N` × the pool size of the central
  connection and of a tenant connection are open at once. Keep that under the server's
  `max_connections` (PostgreSQL, MySQL).
- **SQLite**: tenant databases are separate files, so tenants don't block each other. The tenancy code
  only reads the central database in the tenant processes; a listener, seeder or migration that
  writes to it from several processes at once can get `database is locked`.
- **Shared resources**: the processes share the cache, queue and filesystem, as separate
  `artisan` runs do in v4. Migrations that touch something global (a shared schema, a lock) must
  be safe to run concurrently.

## Testing

The `testing` feature adds `laravel_tenancy::testing`. Enable it in your tests only:

```toml
[dev-dependencies]
laravel-tenancy = { package = "laravel-tenancy-rs", version = "0.9", features = ["testing"] }
```

`refresh_database` rolls back each test's writes on the central database. A tenant database is a
separate file, database or schema, so the rollback removes the tenant's row and leaves the
database behind. A later run that reuses the name then fails with "database already exists" in
an unrelated test. To clean those up, register `testing::service_provider()` in the test
application. It records every tenant database created while the test runs, also inside a
transaction that later rolls back. `TestTenants::cleanup` and `with_test_tenants` drop the ones
created while that `TestTenants` lived and still there, including databases of tenants that the
code under test created.

```rust,ignore
use laravel::testing::prelude::*;
use laravel_tenancy::testing::{TenantCommands, TenantRequest, with_test_tenants};

// In the test application:
//     providers.add(laravel_tenancy::service_provider());
//     providers.add(laravel_tenancy::testing::service_provider());

#[laravel::test(app = create)]
async fn tenants_see_their_own_notes(app: Application) -> laravel::Result<()> {
    with_test_tenants(async |tenants| {
        // `acme` is a subdomain of the first central domain; `globex.com` a full host.
        let acme = tenants.create_with_domains(json!({ "name": "Acme" }), ["acme"]).await?;
        acme.run(async || create!(Note { body: "hello" }).await).await??;

        app.get(acme.url("/notes")).await.assert_ok();        // http://acme.<central>/notes
        app.get("/notes").on_tenant_host(&acme).await.assert_ok();
        app.get("/api/notes").for_tenant(acme.id()).await.assert_ok(); // X-Tenant header
        app.command_for_tenants("tenants:migrate", [acme.id()]).await.assert_successful();
        Ok(())
    })
    .await // the tenants and their databases are gone, whatever the body returned
}
```

| Helper | Use |
|---|---|
| `TestTenants::create(data)`, `create_with_domains(data, domains)` | Create a `Tenant`. Its `created` pipeline runs. |
| `TestTenants::track(&model).await` | Clean up a tenant created elsewhere, of any tenant model. Its existing domains are loaded. |
| `TestTenants::cleanup()`, `with_test_tenants(body)` | Delete the tenants, then drop the tenant databases created while the `TestTenants` lived. Scopes nest but must not run concurrently. |
| `drop_created_databases()` | Drop every recorded tenant database that still exists |
| `TestTenant::{id, hosts, host, url, add_domain, run}` | Reach a test tenant |
| `TenantRequest::{for_tenant, on_tenant_host}` | Name the tenant of a `TestRequest`, by request-data header or host. `for_tenant` panics when the header is disabled. |
| `TenantCommands::command_for_tenants` | Run a `tenants:*` command with one quoted `--tenants=<key>` word per key. It panics on an empty list. |
| `ensure_tenant_database(&tenant, seed)` | Create and migrate a tenant database only if it is missing, and seed it when new, for fixtures shared between tests. Cleanup keeps it. |
| `fake_tenant(attributes)` | A `CurrentTenant` for unit tests of bootstrappers and listeners, with no database |
| `assert_tenant(id)`, `assert_central()` | Check the current context |

Cleanup removes a tracked tenant's row with a query and then runs the tenancy side of the
deletion (cache invalidation, `TenantDeleted`, the `deleted` pipeline). The application's own
`Deleted<T>` listeners don't run. A body that panics skips cleanup, so give each test its own
temporary directory or database.

## Not ported, and why

| v4 | Reason |
| --- | --- |
| Global `TenantScope` | No global scopes in laravel-rust: use `scoped()` or RLS |
| `tenants:tinker`, `tenants:dump` | No REPL in Rust; schema dumps go through laravel-rust's internal `Migrator` |
| `RootUrlBootstrapper`, `UrlGeneratorBootstrapper` | URL root and route defaults can't change per context |
| `BroadcastingConfigBootstrapper`, `BroadcastChannelPrefixBootstrapper` | Broadcasting is fixed at boot (see [Logs](#logs) for `LogChannelBootstrapper` and [Mail](#mail) for `MailConfigBootstrapper`) |
| `CacheTagsBootstrapper` | The cache has no tags |
| `DatabaseCacheBootstrapper` | The database cache store's connection is fixed at boot |
| `PersistentQueueTenancyBootstrapper` | Context propagation already covers it |
| `CreatingTenant`, `SavingTenant`, `DeletingTenant` (and domain twins) | laravel-rust only has `Created`/`Updated`/`Deleted` model events |
| `MicrosoftSQLDatabaseManager` | laravel-rust has no SQL Server driver |
| `DisallowSqliteAttach`, `TelescopeTags`, `ViteBundler`, Fortify/Scout integrations | No equivalent API or package |
| ID generators | Keys are strings; the default `Tenant` generates a UUID v7 when none is given, an application model sets its own |

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
# PostgreSQL managers and RLS against a server:
TENANCY_TEST_POSTGRES_URL=postgres://… cargo test --no-default-features --features database-postgres --test postgres --test security_postgres_isolation --test security_postgres_long_names -- --ignored --test-threads=1
# Internal writes, and a database and a user per tenant, on MySQL:
TENANCY_TEST_MYSQL_URL=mysql://… cargo test --features database-mysql --test mysql --test security_mysql_grants --test core_command_selection --test core_pull_stale_reads -- --ignored --test-threads=1
```

## License

MIT

[`TenantModel`]: https://docs.rs/laravel-tenancy-rs/latest/laravel_tenancy/trait.TenantModel.html
