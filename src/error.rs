use crate::TenantId;

/// Tenancy failures. Database and event errors keep Laravel's original error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, laravel::errors::Status)]
#[non_exhaustive]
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
    /// No tenant has the key passed to [`initialize_by_id`](crate::initialize_by_id).
    #[error("Tenant could not be identified with id `{0}`.")]
    #[status(404)]
    TenantCouldNotBeIdentifiedById(TenantId),
    /// Another row of `domains` already holds the domain.
    #[error("The domain `{0}` is occupied by another tenant.")]
    #[status(422)]
    DomainOccupiedByOtherTenant(String),
    /// The operation isn't supported by the tenant model or the framework.
    #[error("Unsupported: {0}.")]
    #[status(500)]
    Unsupported(&'static str),
    /// A database, schema, user name or password contains forbidden characters.
    #[error("Invalid database parameter: {0}.")]
    #[status(500)]
    InvalidDatabaseParameter(String),
    /// No tenant database manager handles the template connection's driver.
    #[error("No tenant database manager is registered for {0}.")]
    #[status(500)]
    DatabaseManagerNotRegistered(String),
    /// The tenant database already exists.
    #[error("Database `{0}` already exists.")]
    #[status(500)]
    TenantDatabaseAlreadyExists(String),
    /// The tenant database user already exists.
    #[error("Database user `{0}` already exists.")]
    #[status(500)]
    TenantDatabaseUserAlreadyExists(String),
    /// The tenant database doesn't exist.
    #[error("Database `{0}` does not exist.")]
    #[status(500)]
    TenantDatabaseDoesNotExist(String),
    /// A hardened database bootstrapper found the central tables in the tenant database.
    #[error("Tenant database `{0}` is the central database.")]
    #[status(500)]
    TenantUsesCentralDatabase(String),
    /// A migration without a `down` step can't be rolled back.
    #[error("Migration `{0}` can't be rolled back.")]
    #[status(500)]
    IrreversibleMigration(String),
    /// An `rls table.column` comment is malformed or the schema has recursive-only paths.
    #[error("RLS: {0}.")]
    #[status(500)]
    RlsCommentConstraint(String),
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
    /// [`tenant_config`](crate::tenant_config) read a section the application doesn't set.
    #[error("The configuration section `{0}` isn't set.")]
    #[status(500)]
    ConfigSectionNotSet(&'static str),
    /// Tenant configuration overrides aren't an object or don't fit their section.
    #[error("Invalid tenant configuration: {0}.")]
    #[status(422)]
    InvalidTenantConfig(String),
    /// A tenant's mapped attributes or stored overrides no longer fit their section, for example
    /// after the section's fields changed.
    #[error("Tenant configuration doesn't fit its section: {0}.")]
    #[status(500)]
    TenantConfigMismatch(String),
    /// The current tenant has no mail settings, or no tenant is current, so the `tenant` mailer
    /// passes the email on to the next mailer of its failover.
    #[error("No tenant mail server is configured.")]
    #[status(500)]
    MailNotConfigured,
    /// A tenant's mail settings are invalid or point at a host that isn't allowed.
    #[error("Invalid tenant mail settings: {0}.")]
    #[status(422)]
    InvalidMailSettings(String),
}
