use crate::TenantId;

/// Tenancy failures. Database and event errors keep Laravel's original error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, laravel::errors::Status)]
pub enum Error {
    /// No tenant matches the request's domain, subdomain or path. Responds with `404`.
    #[error("Tenant could not be identified on {0}.")]
    #[status(404)]
    TenantCouldNotBeIdentified(String),
    /// The request was made to a central domain while a tenant domain was required. Responds
    /// with `404`.
    #[error("The central domain `{0}` cannot be used to identify a tenant.")]
    #[status(404)]
    CentralDomain(String),
    /// A queued job carried a tenant that no longer exists.
    #[error("The tenant `{0}` no longer exists.")]
    #[status(500)]
    TenantNotFound(TenantId),
    /// A tenant-scoped operation ran in the central context.
    #[error("Tenancy is not initialized.")]
    #[status(500)]
    NotInitialized,
    /// An update tried to move a tenant-owned model to another tenant.
    #[error("The tenant of a `{0}` cannot be changed while tenancy is initialized.")]
    #[status(403)]
    TenantChanged(&'static str),
}
