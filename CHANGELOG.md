# Changelog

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
