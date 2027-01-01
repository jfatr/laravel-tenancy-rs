# Changelog

## Unreleased

## 0.9.0

Upgrade from any earlier version: 0.8.0 and older let a tenant reach other tenants' data in the ways
listed under Security. The README's "Upgrading from 0.8" has the steps an installation needs.

### Security

- A streamed response, and a task a request left running, kept no tenant once the identification
  middleware ended: `scoped()` read every tenant's rows. They now stay the tenant's.
- Inertia's lazy and deferred props, lazy shared ones included, had no tenant when its middleware was in the `web` group:
  `scoped()` sent every tenant's rows to the page. The tenant now stays current for the rest of the
  request. With a database per tenant or row-level security, also move Inertia's middleware after the
  identification middleware: see the README's "After the route".
- `resource_syncing::tenant_saved` let a tenant overwrite the central resource, and every other
  tenant's copy, by saving a copy with its global id. See Breaking.
- Cancelling or timing out `initialize`, `end` or the end of a `run` could leave a tenant current
  without its bootstrappers, so its cache keys had no prefix. An unfinished change now leaves the
  context central, or the previous tenant whole.
- `run_pipeline` for a tenant of another model could run its steps on the configured model's tenant
  with the same key, and creating its database wrote the credentials there.
- With a PostgreSQL or MySQL URL connection, a tenant key such as `/../tenantacme` or `%61cme` opened
  another tenant's database. The name now reaches the driver exactly as it is.
- The MySQL user of a tenant whose key has `_`, a wildcard in `GRANT`, had rights on other tenants'
  databases.
- The PostgreSQL user of a tenant could connect to every tenant's database.
- PostgreSQL cuts names to 63 bytes, so two long keys shared a database or schema, and deleting one
  tenant dropped the other's. See Breaking.
- `tenants:rls` reported a table as up to date while its row-level security was off or not forced.
- A tenant's key could replace a connection of the application: the central one, a template or any
  other named `tenant_<key>` or `rls_tenant_<key>`. Such a tenant is refused now.
- Cache and Redis keys of the tenant `a` could be those of the tenant `a_b`. See Breaking.
- A central domain under another central one could be taken by a tenant's subdomain.
- An empty maintenance secret let every visitor in.
- Spellings of a tenant key with surrounding whitespace each filled an entry of the resolver cache.
- A failed `CREATE USER` left the password in the error, and `Debug` of `RlsConfig`,
  `CurrentTenant` and the tenant events printed passwords and other crate-owned values.
- `mail::Smtp` refuses hosts in `192.0.0.0/24`.

### Breaking

- `resource_syncing::tenant_saved` fails with `404` when the central resource exists and isn't
  attached to the tenant.
- PostgreSQL database and schema names longer than 63 bytes are refused.
- In the cache and Redis prefixes, `%` and the character that follows `%tenant%` (`_` by default) are
  percent-encoded in the tenant's key. Keys without them, such as UUIDs, keep their prefix. A format
  where nothing, or a `%`, follows `%tenant%` gets a `_` there, which changes every tenant's prefix.
- New tenant databases of the permission-controlled PostgreSQL manager revoke `CONNECT` from `PUBLIC`.
- After a tenant route, the middleware around the identification middleware runs for the tenant instead
  of centrally, its jobs, background work and `on_finish` callbacks included. Use `central(..)` for
  central work. Such a job with `InitializeTenancyForJob` fails when the route deleted the tenant. A
  session store of your own must not keep sessions in the `tenancy` cache store: its prefix differs
  between reading the session and saving it.
- A tenant deleted while a `tenants:*` command runs is skipped instead of failing the command.
- `Debug` of `CurrentTenant` replaces crate-owned values with `[redacted]`, and the error of a failed
  `CREATE USER` can't be downcast to the database error.

### Added

- `Syncable::create_central`: a copy a tenant creates with a new global id creates its central
  resource and attaches it, as stancl/tenancy does. By default it still fails with `404`.

### Fixed

- Resource syncing decides who shares a resource on the writer and under the database's collation: a
  `detach` takes effect at once, and attaching by another spelling of a key works.
- `tenants:pending-clear --older-than-days` refuses a negative number, which deleted every pending
  tenant.
- Retrying a queued `CreateDatabase` no longer replaces the credentials its first attempt stored.
- `pull_pending` reads the pool from the writer and never retries a tenant another worker claimed.
- The steps of a creation pipeline read the tenant from the writer, so a lagging replica can't hide
  the credentials `CreateDatabase` wrote.

### Changed

- Less CPU and memory: the cache store passes JSON through without parsing it into a tree,
  `scoped_unique` and `scoped_exists` use `EXISTS`, commands read tenants in chunks and
  `tenants:list` reads domains together, and log lines, connection leases, connection fingerprints,
  tenant configuration and tenant switches allocate less.

## 0.8.0

### Changed

- Requires Laravel Rust 0.7.

- Taking a lock or a rate limit from the `tenancy` cache store fails with `Error::Unsupported`, which
  says what to do instead. It always failed, with an error that didn't name the store:
  laravel-rust 0.5 has no public way to forward either to the wrapped store.
- The README no longer recommends the `tenancy` store as the default one without conditions: as the
  default it breaks `cache::lock`, unique jobs, `rate_limit` and whatever else uses them. The README
  lists them and describes the setup that works: a plain default store, with the `tenancy` one used
  by name.

## 0.7.0

### Breaking

- Requires laravel-rust 0.5 (was 0.4). Follow its upgrade guide; the crate's own API is
  unchanged. Applications still on laravel-rust 0.4 stay on 0.6.x.
- `run`, `run_current`, `run_for_multiple` and `central` put the application's language
  (`laravel::lang`, new in laravel-rust 0.5) back when they end, on success, error, panic or
  cancellation, and each tenant of `run_for_multiple` starts with the caller's. Otherwise a
  `lang::set_locale` for one tenant would stay for the next tenant and for the caller.
  `initialize`, `end` and the identification middleware don't change the language.

### Fixed

- `clear_pending` (`tenants:pending-clear`) deletes each tenant's row in a transaction, which
  laravel-rust 0.5 never retries. Outside one, a delete whose reply is lost is run again and finds
  no row, so the tenant would have been skipped, and its database left behind, without an error.

### Changed

- laravel-rust 0.5 retries a query once on a new connection when its connection is lost. The new
  connection is the same tenant's: it runs the tenant connection's initialization statements (the
  schema's `search_path`, the row-level security variable) again. New PostgreSQL and MySQL tests
  cover it.
- The README explains that tenants share the lock of a unique job whose `unique_id` doesn't name
  the tenant: laravel-rust 0.5 reports a skipped dispatch with `None`.

## 0.6.0

### Breaking

- Requires laravel-rust 0.4 (was 0.3). Follow its upgrade guide; the crate's own API is
  unchanged. Applications still on laravel-rust 0.3 stay on 0.5.x.

### Fixed

- A tenant connection derived with its own credentials (the permission-controlled PostgreSQL and
  MySQL managers, the row-level security role) no longer keeps the template connection's
  `password_provider`, which laravel-rust 0.4 would use instead of the tenant's password
  (`derive_connection`). Derived without credentials, it keeps the template's login and provider.
  Adding or removing a provider changes the connection fingerprint, so the tenant connection is
  registered again.

### Changed

- `write_internal` no longer takes SQLite's write lock with a no-op `UPDATE` before reading:
  laravel-rust 0.4 begins the transaction with `BEGIN IMMEDIATE`, which takes it.
- On SQLite, laravel-rust 0.4 begins transactions on writable connections with `BEGIN IMMEDIATE`,
  so such a transaction holds the database's write lock from its start, even one that only
  reads. A write through another connection name to the same SQLite file (a `central(..)` or
  tenant-config write while a transaction is open on a second writable connection registered
  with the central database's file) now waits for it and fails with `database is locked` after
  the busy timeout, where 0.3 let it through until that transaction wrote. Open such a second
  connection read-only (`?mode=ro` or `SqliteOptions::read_only(true)`, whose transactions 0.4
  still begins deferred), give it a database of its own, or write outside its transaction.

## 0.5.1

### Fixed

- The `tenancy` cache store keeps lifetimes under a second: it passes the `Duration` to the
  wrapped store instead of truncating it to whole seconds, which turned a 500 ms write into an
  immediate removal.
- The resolver cache is neither read nor written inside a database transaction, so a cached entry
  no longer hides a delete or reassignment made in it and a rolled-back domain is never cached.
  On a cache miss the resolver reads the domain and tenant from the central writer, so a lagging
  replica cannot refill an invalidated entry.
- Domain-table lookups and `invalidate_domain` share the same lowercase key; a mixed-case payload
  on a custom domain column skips the cache, since that column may compare case-sensitively.
- Resolver lifetimes under a second are honoured, and generation tokens keep fractional seconds.

### Changed

- `TenantAwareStore` delegates `many` and `put_many` as one batch with one prefix lookup, and
  `touch` and `increment_or_add` to the wrapped store.
- Identification, tenant URLs and central connection selection borrow the active configuration
  instead of cloning it; the cache and Redis prefixes are read without decoding unrelated
  bootstrapper state.
- Tenant migrations match registrations to history through an index, and rollback walks the
  ordered history by batch without building a second list.

## 0.5.0

### Breaking

- Requires laravel-rust 0.3 (was 0.2). The public API follows its renames: `AnyConnection` →
  `Connection` and `AnyTransaction<'_>` → `Transaction<'_>` (in `tenant_connection`, the
  migration helpers, `TenantMigrations`, `rls` and `TenantDatabase::host`).
- `SqliteDatabaseManager` refuses tenant database names ending in `-journal`, `-wal` or `-shm`
  (in any case): laravel-rust 0.3 opens SQLite files in WAL mode, and those are the files SQLite
  keeps beside another tenant's database, which it would overwrite or delete.

### Changed

- An in-memory SQLite tenant database (`:memory:`) is now a private `sqlite::memory:` database
  kept in a single connection that never expires: laravel-rust 0.3 opens every shared-cache
  in-memory source as one database for the whole process, which tenants would share.
- A tenant connection whose manager (built-in or custom) returns an in-memory SQLite source with
  a shared cache is refused with `InvalidDatabaseParameter`, as is a read or write endpoint that
  is an in-memory SQLite database or belongs to an in-memory tenant database, and every in-memory SQLite tenant
  connection keeps a single connection that never expires, whatever pool settings the manager
  returned (`TenantDatabase::connection_config`). A source laravel-rust opens in memory by its `:memory:` file
  name alone gets the `in_memory` flag, which its pool needs to keep the database's connection
  when a transaction is dropped uncommitted.
- In-memory SQLite detection follows laravel-rust 0.3's SQLite driver, which ignores `vfs`:
  `?vfs=memdb` on a `sqlite:` URL is now a file on disk. A relative `file:` filename that SQLite
  would open in memory as a URI is still treated as in-memory.
- Connection fingerprints of typed PostgreSQL and MySQL options include every option and the
  password (laravel-rust 0.3's `Debug` output redacts it), so a changed password still
  re-registers the tenant connection, and tell typed MySQL from typed MariaDB options.

## 0.4.0

### Added

- `tenants:run`: run any command once per tenant, in a subprocess (any command) or in-process
  (commands registered as `TenantCommand`s).
- `-p/--processes <N>` (alias `--parallel`) on `tenants:migrate`, `tenants:migrate-fresh`,
  `tenants:rollback` and `tenants:seed`: tenants in processes of their own, up to `N` at once.
- A cap on open tenant connections (`DatabaseTenancyConfig::max_open_connections`), with LRU
  eviction of idle ones.
- Per-tenant log files (`TenantLogs`, the `LogChannelBootstrapper` equivalent) and the
  `PipelineStep::DeleteLogs` step.
- Per-tenant configuration (`tenant_config`, the `TenantConfigBootstrapper` equivalent).
- Per-tenant mail servers (`mail`, the `MailConfigBootstrapper` equivalent), with the
  `mail-smtp` feature for SMTP.
- A `testing` feature with tenant test helpers (`TenantCommands`, `fake_tenant`,
  `assert_tenant`, …).
- `CurrentTenant::new` and `CurrentTenant::model`: a tenant copy records the model it was read
  through, so two models' tenants that share a key stay apart (their mail server, their restore).
- `RUN_TENANT_HEX_ENV` (`TENANCY_RUN_TENANT_HEX`) and the hidden `--tenant-hex` option, which carry
  a key holding a NUL to a tenant's process.

### Breaking

Found by comparing every public struct and enum with the published 0.3.0:

- `CurrentTenant` has a private `model` field: build one with `CurrentTenant::new(id, attributes)`
  (a copy of no known model) or `TenantModel::to_current()` instead of a struct literal. Its
  `PartialEq` and its serialized form include the model, so a `to_current()` copy and a
  `new()` copy of the same row aren't equal. Copies serialized by 0.3.0 still deserialize, with
  no model.
- `TenantOptions` has a new field (`tenant_hex`) and is now `#[non_exhaustive]`: build it with
  clap or `TenantOptions::default()` and set its fields.
- `DatabaseTenancyConfig` has a new field (`max_open_connections`) and `TenancyConfig` one
  (`tenant_config`): struct literals need `..Default::default()` (which keeps working).
- `Error` is now `#[non_exhaustive]` and has new variants (`ConfigSectionNotSet`,
  `InvalidMailSettings`, `InvalidTenantConfig`, `MailNotConfigured`, `TenantConfigMismatch`).
- `PipelineStep` has a new variant (`DeleteLogs`) and is now `#[non_exhaustive]`.
- An in-memory tenant SQLite database is named `_tenancy_inmemory_<hex of the key>` instead of
  after the key itself.
