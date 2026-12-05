//! Tenancy for queued jobs, as stancl/tenancy's `QueueTenancyBootstrapper`.
//!
//! Laravel copies the dispatcher's context into every job's payload, so a job dispatched while a
//! tenant is current already runs with that tenant's key, and [`BelongsToTenant::scoped`]
//! queries are scoped to it. [`InitializeTenancyForJob`] additionally reloads the tenant from the
//! database and dispatches the tenancy events around the job.
//!
//! [`BelongsToTenant::scoped`]: crate::BelongsToTenant::scoped

use crate::{Error, Tenant, TenantModel, tenancy, tenant_id};
use laravel::queue::{Attempt, Middleware, Next};
use std::{fmt, marker::PhantomData};

/// Job middleware that re-initializes the tenant the job was dispatched for.
///
/// ```ignore
/// #[job]
/// impl SendDigest {
///     fn middleware(&self) -> impl IntoMiddleware {
///         InitializeTenancyForJob::<Customer>::using()
///     }
///     async fn handle(self) -> laravel::Result<()> { /* tenant is current */ Ok(()) }
/// }
/// ```
///
/// Jobs dispatched from the central context run centrally. A job whose tenant was deleted fails
/// with [`Error::TenantNotFound`].
pub struct InitializeTenancyForJob<T = Tenant>(PhantomData<fn() -> T>);

impl InitializeTenancyForJob<Tenant> {
    /// Use the crate's [`Tenant`] model.
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl Default for InitializeTenancyForJob<Tenant> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: TenantModel> InitializeTenancyForJob<T> {
    /// Use the application's tenant model.
    #[must_use]
    pub const fn using() -> Self {
        Self(PhantomData)
    }
}

impl<T> fmt::Debug for InitializeTenancyForJob<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("InitializeTenancyForJob")
            .field(&std::any::type_name::<T>())
            .finish()
    }
}

impl<T: TenantModel> Middleware for InitializeTenancyForJob<T> {
    async fn handle(self, _attempt: &Attempt, next: Next) -> laravel::Result<()> {
        let Some(id) = tenant_id() else {
            return next.run().await;
        };
        let tenant = T::find_tenant(id.clone())
            .await?
            .ok_or(Error::TenantNotFound(id))?;
        tenancy::run_fresh(&tenant, || next.run()).await?
    }
}
