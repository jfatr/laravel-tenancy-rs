use crate::TenantId;

/// Dispatched after a tenant becomes current, by [`initialize`](crate::initialize),
/// [`run`](crate::run), the identification middleware and the job middleware.
///
/// Listeners run in the tenant's context, so [`tenant`](crate::tenant) returns the tenant.
#[derive(Debug, Clone, laravel::event::Event)]
pub struct TenancyInitialized {
    /// The tenant that became current.
    pub tenant_id: TenantId,
}

/// Dispatched after the current tenant stops being current, by [`end`](crate::end) or when
/// [`run`](crate::run) returns.
///
/// Listeners run in the context that follows: the central context, or the tenant that
/// [`run`](crate::run) restores.
#[derive(Debug, Clone, laravel::event::Event)]
pub struct TenancyEnded {
    /// The tenant that stopped being current.
    pub tenant_id: TenantId,
}
