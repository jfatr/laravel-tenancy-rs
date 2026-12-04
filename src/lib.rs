#![doc = include_str!("../README.md")]
#[cfg(not(any(
    feature = "database-sqlite",
    feature = "database-postgres",
    feature = "database-mysql"
)))]
compile_error!("enable one of `database-sqlite`, `database-postgres` or `database-mysql`");

mod bootstrapper;
pub mod cache;
pub mod commands;
mod config;
mod current;
pub mod database;
mod error;
mod events;
pub mod filesystem;
mod identification;
pub mod impersonation;
pub mod lifecycle;
pub mod logs;
pub mod mail;
pub mod maintenance;
mod models;
pub mod pending;
mod provider;
mod queue;
pub mod resource_syncing;
pub mod rls;
pub mod routes;
mod schema;
mod scope;
pub mod state;
mod tenancy;
pub mod tenant_config;
#[cfg(feature = "testing")]
pub mod testing;

pub use bootstrapper::{Bootstrappers, BoxFuture, TenancyBootstrapper};
pub use config::{RequestDataConfig, TenancyConfig};
pub use current::{CurrentTenant, INTERNAL_PREFIX};
pub use error::Error;
pub use events::{
    BootstrappingTenancy, EndingTenancy, InitializingTenancy, RevertedToCentralContext,
    RevertingToCentralContext, TenancyBootstrapped, TenancyEnded, TenancyInitialized,
};
pub use identification::{
    Identification, InitializeTenancy, OnFail, Payload, PreventAccessFromUnwantedDomains,
    ScopeSessions, invalidate_domain, invalidate_tenant, payload, resolve, resolve_with,
};
pub use models::{Domain, HasPending, Tenant, TenantModel, TenantModelHandle};
pub use provider::{TenancyServiceProvider, TenantAwareStoreSettings, service_provider};
pub use queue::InitializeTenancyForJob;
pub use schema::{migrate, migrate_domains, migrate_tenants, tenant_id_column};
pub use scope::{
    BelongsToPrimaryModel, BelongsToTenant, fill_tenant, guard_tenant_change, scoped_exists,
    scoped_unique,
};
pub use tenancy::{
    bootstrapped, central, current, end, find, initialize, initialize_by_id, initialize_current,
    initialized, reinitialize, run, run_current, run_for_multiple, tenant, tenant_id,
    tenant_or_fail,
};

/// Tenant keys are strings, as in stancl/tenancy; the default [`Tenant`] generates UUID v7 strings.
pub type TenantId = String;

#[doc(hidden)]
pub mod __private {
    pub use laravel::Result;
    pub use laravel::db::Builder;
    pub use laravel::model::{Changes, Column, Draft, Hooks, Model};
}
