//! The current tenant, kept in Laravel's context, and the tenancy lifecycle.
//!
//! The tenant lives in the context of the request, command, job or `Application::scope` it was
//! initialized in. Queued jobs copy their dispatcher's context, so a job dispatched while a tenant
//! is current runs for that tenant too (stancl/tenancy's `QueueTenancyBootstrapper`).

use crate::{
    BootstrappingTenancy, CurrentTenant, EndingTenancy, Error, InitializingTenancy,
    RevertedToCentralContext, RevertingToCentralContext, TenancyBootstrapped, TenancyConfig,
    TenancyEnded, TenancyInitialized, TenantId, TenantModel,
};
use laravel::context;

/// Hidden context key holding the current tenant.
const TENANT: &str = "tenancy.tenant";
/// Hidden context key holding the names of the bootstrappers that ran for the current tenant.
const BOOTSTRAPPED: &str = "tenancy.bootstrapped";
/// Logged context key, so every log line carries the tenant.
const LOGGED_TENANT_ID: &str = "tenant_id";

/// The tenant state of a context, as raw context values.
#[derive(Clone)]
struct Snapshot {
    tenant: CurrentTenant,
    bootstrapped: Vec<String>,
}

impl Snapshot {
    fn current() -> Option<Self> {
        Some(Self {
            tenant: context::get_hidden(TENANT)?,
            bootstrapped: context::get_hidden(BOOTSTRAPPED).unwrap_or_default(),
        })
    }

    fn apply(&self) {
        set_tenant(&self.tenant);
        context::add_hidden(BOOTSTRAPPED, &self.bootstrapped);
    }
}

fn set_tenant(tenant: &CurrentTenant) {
    context::add_hidden(TENANT, tenant);
    context::add(LOGGED_TENANT_ID, tenant.id);
}

fn clear() {
    context::forget_hidden(TENANT);
    context::forget_hidden(BOOTSTRAPPED);
    context::forget(LOGGED_TENANT_ID);
}

/// Whether a tenant is current, as `tenancy()->initialized`.
///
/// # Panics
/// Panics outside the application, like every `laravel::context` helper.
#[must_use]
pub fn initialized() -> bool {
    current().is_some()
}

/// The current tenant's key, or `None` in the central context.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn tenant_id() -> Option<TenantId> {
    current().map(|tenant| tenant.id)
}

/// The current tenant as stored in the context, without naming its model.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn current() -> Option<CurrentTenant> {
    context::get_hidden(TENANT)
}

/// The current tenant, as `tenant()`. `None` in the central context, or when `T` isn't the model
/// the tenant was initialized with.
///
/// This is the tenant as it was when tenancy was initialized; reload it for fresh data.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn tenant<T: TenantModel>() -> Option<T> {
    current()?.to_model().ok()
}

/// The current tenant, failing in the central context, as `Tenant::currentOrFail()`.
///
/// # Errors
/// Returns [`Error::NotInitialized`] in the central context.
///
/// # Panics
/// Panics outside the application.
pub fn tenant_or_fail<T: TenantModel>() -> laravel::Result<T> {
    Ok(tenant().ok_or(Error::NotInitialized)?)
}

/// The names of the bootstrappers that ran for the current tenant.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn bootstrapped() -> Vec<String> {
    context::get_hidden(BOOTSTRAPPED).unwrap_or_default()
}

/// Find a tenant by key, as `tenancy()->find($id)`.
///
/// # Errors
/// Returns database errors unchanged.
pub async fn find<T: TenantModel>(id: TenantId) -> laravel::Result<Option<T>> {
    T::find_tenant(id).await
}

/// Make `tenant` current, as `tenancy()->initialize($tenant)`.
///
/// Initializing the tenant that is already current does nothing. Initializing another one ends
/// the current tenant first. Dispatches [`InitializingTenancy`], runs the configured
/// [bootstrappers](crate::TenancyBootstrapper) between [`BootstrappingTenancy`] and
/// [`TenancyBootstrapped`], then dispatches [`TenancyInitialized`].
///
/// # Errors
/// Returns serialization, bootstrapper and listener errors. When a bootstrapper fails, those
/// that ran are reverted and the context becomes central.
///
/// # Panics
/// Panics outside the application.
pub async fn initialize<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    initialize_current(CurrentTenant {
        id: tenant.tenant_key(),
        attributes: serde_json::to_value(tenant)?,
    })
    .await
}

/// Make the tenant with key `id` current, as `tenancy()->initialize($id)`.
///
/// # Errors
/// Returns [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, and the errors
/// of [`initialize`].
///
/// # Panics
/// Panics outside the application.
pub async fn initialize_by_id<T: TenantModel>(id: TenantId) -> laravel::Result<()> {
    let tenant = find::<T>(id)
        .await?
        .ok_or(Error::TenantCouldNotBeIdentifiedById(id))?;
    initialize(&tenant).await
}

/// [`initialize`] for a tenant the context already stores.
///
/// # Errors
/// See [`initialize`].
pub async fn initialize_current(tenant: CurrentTenant) -> laravel::Result<()> {
    if tenant_id() == Some(tenant.id) {
        return Ok(());
    }
    Box::pin(end()).await?;

    set_tenant(&tenant);
    context::add_hidden(BOOTSTRAPPED, Vec::<String>::new());
    if let Err(error) = Box::pin(bootstrap(&tenant)).await {
        Box::pin(revert_bootstrappers(&tenant)).await.ok();
        clear();
        return Err(error);
    }
    TenancyInitialized { tenant }.dispatch().await
}

async fn bootstrap(tenant: &CurrentTenant) -> laravel::Result<()> {
    InitializingTenancy {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    BootstrappingTenancy {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let bootstrappers = TenancyConfig::current().bootstrappers;
    for bootstrapper in &bootstrappers.0 {
        bootstrapper.bootstrap(tenant).await?;
        let mut ran = bootstrapped();
        if !ran.iter().any(|name| name == bootstrapper.name()) {
            ran.push(bootstrapper.name().to_owned());
            context::add_hidden(BOOTSTRAPPED, ran);
        }
    }
    TenancyBootstrapped {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Revert the bootstrappers that ran, in reverse configuration order.
async fn revert_bootstrappers(tenant: &CurrentTenant) -> laravel::Result<()> {
    RevertingToCentralContext {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let ran = bootstrapped();
    let mut first_error = None;
    for bootstrapper in TenancyConfig::current().bootstrappers.0.iter().rev() {
        if ran.iter().any(|name| name == bootstrapper.name())
            && let Err(error) = bootstrapper.revert().await
        {
            first_error.get_or_insert(error);
        }
    }
    context::add_hidden(BOOTSTRAPPED, Vec::<String>::new());
    if let Some(error) = first_error {
        return Err(error);
    }
    RevertedToCentralContext {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Return to the central context, as `tenancy()->end()`. Does nothing when no tenant is current.
///
/// Dispatches [`EndingTenancy`], reverts the bootstrappers between [`RevertingToCentralContext`]
/// and [`RevertedToCentralContext`], then dispatches [`TenancyEnded`]. The context is central
/// afterwards even when a step fails.
///
/// # Errors
/// Returns bootstrapper and listener errors.
///
/// # Panics
/// Panics outside the application.
pub async fn end() -> laravel::Result<()> {
    let Some(tenant) = current() else {
        return Ok(());
    };
    let result = async {
        EndingTenancy {
            tenant: tenant.clone(),
        }
        .dispatch()
        .await?;
        Box::pin(revert_bootstrappers(&tenant)).await?;
        TenancyEnded {
            tenant: tenant.clone(),
        }
        .dispatch()
        .await
    }
    .await;
    clear();
    result
}

/// End and initialize the current tenant again, re-running its bootstrappers, as
/// `tenancy()->reinitialize()`.
///
/// # Errors
/// See [`end`] and [`initialize`].
///
/// # Panics
/// Panics outside the application.
pub async fn reinitialize() -> laravel::Result<()> {
    let Some(tenant) = current() else {
        return Ok(());
    };
    end().await?;
    initialize_current(tenant).await
}

/// Restores the context's tenant state if the callback panics or the future is dropped.
struct Restore {
    previous: Option<Snapshot>,
    armed: bool,
}

impl Restore {
    fn new() -> Self {
        Self {
            previous: Snapshot::current(),
            armed: true,
        }
    }

    fn disarm(mut self) -> Option<Snapshot> {
        self.armed = false;
        self.previous.take()
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        if self.armed && context::Context::current().is_some() {
            match &self.previous {
                Some(snapshot) => snapshot.apply(),
                None => clear(),
            }
        }
    }
}

async fn restore(previous: Option<Snapshot>) -> laravel::Result<()> {
    match previous {
        Some(previous) => Box::pin(initialize_current(previous.tenant)).await,
        None => Box::pin(end()).await,
    }
}

/// Run `callback` with `tenant` current, then restore the previous tenant or the central
/// context, as `$tenant->run(fn () => ...)`.
///
/// ```ignore
/// let open = laravel_tenancy::run(&tenant, async || Issue::scoped().count().await).await??;
/// ```
///
/// Don't run two callbacks concurrently in one context (for example with `join!`): they share
/// the context's current tenant.
///
/// # Errors
/// Returns lifecycle errors. The callback's own result is returned as `Ok`.
///
/// # Panics
/// Panics outside the application.
pub async fn run<T, F, Fut>(tenant: &T, callback: F) -> laravel::Result<Fut::Output>
where
    T: TenantModel,
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let guard = Restore::new();
    Box::pin(initialize(tenant)).await?;
    let output = Box::pin(crate::database::scoped(callback())).await;
    restore(guard.disarm()).await?;
    Ok(output)
}

/// [`run`] for a tenant the context stores, without naming its model.
///
/// # Errors
/// See [`run`].
pub async fn run_current<F, Fut>(tenant: CurrentTenant, callback: F) -> laravel::Result<Fut::Output>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let guard = Restore::new();
    Box::pin(initialize_current(tenant)).await?;
    let output = Box::pin(crate::database::scoped(callback())).await;
    restore(guard.disarm()).await?;
    Ok(output)
}

/// Run `callback` once per tenant, each time with that tenant current, then restore the previous
/// context, as `tenancy()->runForMultiple()`.
///
/// # Errors
/// Returns the first lifecycle error or callback error; later tenants don't run.
///
/// # Panics
/// Panics outside the application.
pub async fn run_for_multiple<T, I, F, Fut>(tenants: I, mut callback: F) -> laravel::Result<()>
where
    T: TenantModel,
    I: IntoIterator<Item = T>,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = laravel::Result<()>>,
{
    let guard = Restore::new();
    for tenant in tenants {
        initialize(&tenant).await?;
        Box::pin(crate::database::scoped(callback(tenant))).await?;
    }
    restore(guard.disarm()).await
}

/// Run `callback` in the central context, then restore the current tenant, as
/// `tenancy()->central(fn () => ...)`. Queries of [`BelongsToTenant`](crate::BelongsToTenant)
/// models are not scoped inside it, and jobs dispatched inside it carry no tenant.
///
/// # Errors
/// Returns lifecycle errors. The callback's own result is returned as `Ok`.
///
/// # Panics
/// Panics outside the application.
pub async fn central<F, Fut>(callback: F) -> laravel::Result<Fut::Output>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let guard = Restore::new();
    end().await?;
    let output = Box::pin(crate::database::scoped(callback())).await;
    restore(guard.disarm()).await?;
    Ok(output)
}

/// [`run`] for a context that already carries a tenant's raw values, such as a queued job: forget
/// them first so the tenant is initialized afresh, its bootstrappers run and the events fire.
pub(crate) async fn run_fresh<T, F, Fut>(tenant: &T, callback: F) -> laravel::Result<Fut::Output>
where
    T: TenantModel,
    F: FnOnce() -> Fut,
    Fut: Future,
{
    clear();
    run(tenant, callback).await
}
