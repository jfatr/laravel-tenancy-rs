//! Tenancy bootstrappers, as stancl/tenancy's `TenancyBootstrapper` contract: code that makes a
//! part of the framework tenant-aware when a tenant becomes current, and undoes it afterwards.

use crate::CurrentTenant;
use std::{future::Future, pin::Pin, sync::Arc};

/// A boxed future, as bootstrappers return them to stay object safe.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Makes part of the application tenant-aware.
///
/// Bootstrappers run in configuration order after [`InitializingTenancy`](crate::InitializingTenancy)
/// and revert in reverse order when tenancy ends; only bootstrappers that ran are reverted. Both
/// run inside the context whose tenant changes, so keeping state in `laravel::context` values keeps
/// it scoped to that request, command or job.
///
/// ```ignore
/// struct Audit;
///
/// impl TenancyBootstrapper for Audit {
///     fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
///         Box::pin(async move { laravel::context::add("tenant_name", tenant.get("name")); Ok(()) })
///     }
///     fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
///         Box::pin(async { laravel::context::forget("tenant_name"); Ok(()) })
///     }
/// }
/// ```
pub trait TenancyBootstrapper: Send + Sync + 'static {
    /// A stable name, recorded in the context to know which bootstrappers to revert.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Make the application tenant-aware for `tenant`.
    ///
    /// # Errors
    /// An error stops initialization: bootstrappers that already ran are reverted and the context
    /// returns to its previous state.
    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>>;

    /// Undo [`bootstrap`](Self::bootstrap).
    ///
    /// # Errors
    /// The error is returned from [`end`](crate::end) after the remaining bootstrappers revert.
    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>>;
}

/// The configured bootstrappers, in order.
#[derive(Clone, Default)]
pub struct Bootstrappers(pub(crate) Vec<Arc<dyn TenancyBootstrapper>>);

impl Bootstrappers {
    /// Add a bootstrapper after the ones already configured.
    #[must_use]
    pub fn with(mut self, bootstrapper: impl TenancyBootstrapper) -> Self {
        self.0.push(Arc::new(bootstrapper));
        self
    }

    /// The configured bootstrappers' names.
    #[must_use]
    pub fn names(&self) -> Vec<&'static str> {
        self.0
            .iter()
            .map(|bootstrapper| bootstrapper.name())
            .collect()
    }

    /// Whether a bootstrapper with this name is configured, as `tenancy()->usingBootstrapper()`.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.0
            .iter()
            .any(|bootstrapper| bootstrapper.name() == name)
    }
}

impl std::fmt::Debug for Bootstrappers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.names()).finish()
    }
}

impl PartialEq for Bootstrappers {
    fn eq(&self, other: &Self) -> bool {
        self.names() == other.names()
    }
}

impl Eq for Bootstrappers {}
