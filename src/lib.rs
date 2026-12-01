#![doc = include_str!("../README.md")]
#[cfg(not(any(
    feature = "database-sqlite",
    feature = "database-postgres",
    feature = "database-mysql"
)))]
compile_error!("enable one of `database-sqlite`, `database-postgres` or `database-mysql`");

mod config;
mod error;
mod events;
mod identification;
mod models;
mod provider;
mod queue;
mod schema;
mod scope;
mod tenancy;

pub use config::TenancyConfig;
pub use error::Error;
pub use events::{TenancyEnded, TenancyInitialized};
pub use identification::{Identification, InitializeTenancy};
pub use models::{Domain, Tenant, TenantModel};
pub use provider::service_provider;
pub use queue::InitializeTenancyForJob;
pub use schema::{migrate, migrate_domains, migrate_tenants, tenant_id_column};
pub use scope::{BelongsToTenant, fill_tenant, guard_tenant_change};
pub use tenancy::{central, end, initialize, initialized, run, tenant, tenant_id};

/// Tenant keys are UUIDs.
pub type TenantId = laravel::str::Uuid;

#[doc(hidden)]
pub mod __private {
    pub use laravel::Result;
    pub use laravel::db::Builder;
    pub use laravel::model::{Changes, Column, Draft, Hooks};
}
