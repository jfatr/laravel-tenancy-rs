# Changelog

## 0.5.2

### Changed

- Supports laravel-rust 0.4 as well as 0.3: the dependency is `>=0.3, <0.5`. No API change.
  On SQLite, laravel-rust 0.4 begins transactions with `BEGIN IMMEDIATE`, so two connections to
  the same database file can't both hold a transaction open; the tests that open a transaction
  on a second connection now give it a database file of its own.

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
