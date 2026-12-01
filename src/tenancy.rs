//! The current tenant, kept in Laravel's context.
//!
//! The tenant lives in the context of the request, command, job or `Application::scope` it was
//! initialized in. Queued jobs copy their dispatcher's context, so a job dispatched while a tenant
//! is current runs for that tenant too (stancl/tenancy's `QueueTenancyBootstrapper`).

use crate::{TenancyEnded, TenancyInitialized, TenantId, TenantModel};
use laravel::context;
use serde_json::Value;

/// Hidden context key holding the current tenant's JSON.
const TENANT: &str = "tenancy.tenant";
/// Hidden context key holding the current tenant's key.
const TENANT_ID: &str = "tenancy.tenant_id";
/// Logged context key, so every log line carries the tenant.
const LOGGED_TENANT_ID: &str = "tenant_id";

/// The tenant state of a context, as raw context values.
#[derive(Clone)]
struct Snapshot {
    id: TenantId,
    tenant: Value,
}

impl Snapshot {
    fn current() -> Option<Self> {
        Some(Self {
            id: context::get_hidden(TENANT_ID)?,
            tenant: context::get_hidden(TENANT)?,
        })
    }

    fn apply(&self) {
        context::add_hidden(TENANT, &self.tenant);
        context::add_hidden(TENANT_ID, self.id);
        context::add(LOGGED_TENANT_ID, self.id);
    }
}

fn clear() {
    context::forget_hidden(TENANT);
    context::forget_hidden(TENANT_ID);
    context::forget(LOGGED_TENANT_ID);
}

/// Whether a tenant is current, as `tenancy()->initialized`.
///
/// # Panics
/// Panics outside the application, like every `laravel::context` helper.
#[must_use]
pub fn initialized() -> bool {
    tenant_id().is_some()
}

/// The current tenant's key, or `None` in the central context.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn tenant_id() -> Option<TenantId> {
    context::get_hidden(TENANT_ID)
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
    context::get_hidden(TENANT)
}

/// Make `tenant` current, as `tenancy()->initialize($tenant)`.
///
/// Initializing the tenant that is already current does nothing. Initializing another one ends
/// the current tenant first, dispatching [`TenancyEnded`], then dispatches [`TenancyInitialized`].
///
/// # Errors
/// Returns serialization errors and listener errors unchanged. The tenant stays current when a
/// listener fails.
///
/// # Panics
/// Panics outside the application.
pub async fn initialize<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    let snapshot = Snapshot {
        id: tenant.tenant_key(),
        tenant: serde_json::to_value(tenant)?,
    };
    switch_to(Some(snapshot)).await
}

/// Return to the central context, as `tenancy()->end()`. Does nothing when no tenant is current.
///
/// # Errors
/// Returns listener errors unchanged; the context is central even then.
///
/// # Panics
/// Panics outside the application.
pub async fn end() -> laravel::Result<()> {
    switch_to(None).await
}

async fn switch_to(next: Option<Snapshot>) -> laravel::Result<()> {
    let previous = Snapshot::current();
    if previous.as_ref().map(|snapshot| snapshot.id) == next.as_ref().map(|snapshot| snapshot.id) {
        if let Some(next) = next {
            // Same tenant: refresh the stored attributes without dispatching events.
            next.apply();
        }
        return Ok(());
    }
    if let Some(previous) = previous {
        clear();
        TenancyEnded {
            tenant_id: previous.id,
        }
        .dispatch()
        .await?;
    }
    if let Some(next) = next {
        next.apply();
        TenancyInitialized { tenant_id: next.id }.dispatch().await?;
    }
    Ok(())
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

/// Run `callback` with `tenant` current, then restore the previous tenant or the central
/// context, as `$tenant->run(fn () => ...)`.
///
/// ```ignore
/// let open = laravel_tenancy::run(&tenant, async || Issue::scoped().count().await).await??;
/// ```
///
/// Events are dispatched as [`initialize`] and [`end`] dispatch them. Don't run two callbacks
/// concurrently in one context (for example with `join!`), because they share the context's
/// current tenant.
///
/// # Errors
/// Returns serialization and listener errors. The callback's own result is returned as `Ok`.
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
    initialize(tenant).await?;
    let output = callback().await;
    switch_to(guard.disarm()).await?;
    Ok(output)
}

/// Run `callback` in the central context, then restore the current tenant, as
/// `tenancy()->central(fn () => ...)`. Queries of [`BelongsToTenant`](crate::BelongsToTenant)
/// models are not scoped inside it, and jobs dispatched inside it carry no tenant.
///
/// # Errors
/// Returns listener errors. The callback's own result is returned as `Ok`.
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
    let output = callback().await;
    switch_to(guard.disarm()).await?;
    Ok(output)
}

/// [`run`] for a context that already carries a tenant's raw values, such as a queued job: forget
/// them first so the tenant is initialized afresh and the events fire.
pub(crate) async fn run_fresh<T, F, Fut>(tenant: &T, callback: F) -> laravel::Result<Fut::Output>
where
    T: TenantModel,
    F: FnOnce() -> Fut,
    Fut: Future,
{
    clear();
    run(tenant, callback).await
}
