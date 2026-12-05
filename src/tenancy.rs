//! The current tenant, kept in Laravel's context, and the tenancy lifecycle.
//!
//! The tenant lives in the context of the request, command, job or `Application::scope` it was
//! initialized in. Queued jobs copy their dispatcher's context, so a job dispatched while a tenant
//! is current runs for that tenant too (stancl/tenancy's `QueueTenancyBootstrapper`).

use crate::database::scoped;
use crate::{
    BootstrappingTenancy, CurrentTenant, EndingTenancy, Error, InitializingTenancy,
    RevertedToCentralContext, RevertingToCentralContext, TenancyBootstrapped, TenancyConfig,
    TenancyEnded, TenancyInitialized, TenantId, TenantModel,
};
use laravel::context;
use serde_json::{Map, Value};
use std::sync::OnceLock;

/// Hidden context key holding the current tenant.
const TENANT: &str = "tenancy.tenant";
/// Hidden context key holding the names of the bootstrappers that ran for the current tenant.
const BOOTSTRAPPED: &str = "tenancy.bootstrapped";
/// Logged context key, so every log line carries the tenant. The application may overwrite it,
/// so nothing reads it to decide the tenant: [`current_id`] reads the hidden entry.
pub(crate) const LOGGED_TENANT_ID: &str = "tenant_id";
/// Hidden context key marking a context that left the [process tenant](boot_process_tenant).
const CENTRAL: &str = "tenancy.central";
/// Hidden context key holding the tenant an empty context falls back to inside a scoped block of a
/// `tenants:run` subprocess, instead of the process tenant.
const FALLBACK: &str = "tenancy.fallback";

/// The tenant the whole process belongs to, in a `tenants:run` subprocess.
static PROCESS: OnceLock<Snapshot> = OnceLock::new();
/// The lease on the process tenant's connection, which is the application's default connection
/// for the whole process: the connection cap must never close it, as no scope reopens it.
static PROCESS_LEASE: OnceLock<Option<crate::database::ConnectionLease>> = OnceLock::new();

/// The tenancy state of a context: the tenant, the bootstrappers that ran for it and their
/// [state](crate::state), as raw context values that move together.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Snapshot {
    tenant: CurrentTenant,
    bootstrapped: Vec<String>,
    state: Map<String, Value>,
}

impl Snapshot {
    fn current() -> Option<Self> {
        adopt();
        Self::raw()
    }

    /// The context's own state, without adopting the process tenant.
    fn raw() -> Option<Self> {
        Some(Self {
            tenant: context::get_hidden(TENANT)?,
            bootstrapped: context::get_hidden(BOOTSTRAPPED).unwrap_or_default(),
            state: crate::state::all(),
        })
    }

    fn apply(&self) {
        set_tenant(&self.tenant);
        context::add_hidden(BOOTSTRAPPED, &self.bootstrapped);
        crate::state::replace(&self.state);
    }
}

/// Keep the first error of a sequence of steps that must all run.
fn keep(first: &mut Option<laravel::Error>, result: laravel::Result<()>) {
    if let Err(error) = result {
        first.get_or_insert(error);
    }
}

fn set_tenant(tenant: &CurrentTenant) {
    context::add_hidden(TENANT, tenant);
    context::add(LOGGED_TENANT_ID, &tenant.id);
    if PROCESS.get().is_some() {
        context::forget_hidden(CENTRAL);
    }
}

fn clear() {
    context::forget_hidden(TENANT);
    context::forget_hidden(BOOTSTRAPPED);
    crate::state::clear();
    context::forget(LOGGED_TENANT_ID);
}

/// Mark the context as central on purpose, in a scoped block ([`central`], a job's fresh
/// initialization), so it doesn't adopt the process tenant. Any other way of losing the tenant,
/// such as a failed [`reinitialize`], falls back to the process tenant.
fn leave_process_tenant() {
    if PROCESS.get().is_some() {
        context::add_hidden(CENTRAL, true);
    }
}

/// Whether the context left the process tenant on purpose, read without adopting it.
fn left_process_tenant() -> bool {
    PROCESS.get().is_some() && context::get_hidden::<bool>(CENTRAL).is_some()
}

/// Copy the process tenant into the current context, unless the context has a tenant or left it.
///
/// Every context starts without a tenant (commands, requests and jobs each get a fresh one), so
/// in a `tenants:run` subprocess the accessors adopt the tenant the provider initialized at boot.
/// Inside a scoped block ([`run`]) a context that lost its tenant through a failure adopts the
/// block's tenant instead, whose connection the block's queries use.
pub(crate) fn adopt() {
    if let Some(process) = PROCESS.get()
        && context::get_hidden::<Value>(TENANT).is_none()
        && context::get_hidden::<bool>(CENTRAL).is_none()
    {
        match context::get_hidden::<Snapshot>(FALLBACK) {
            Some(fallback) => fallback.apply(),
            None => process.apply(),
        }
    }
}

/// The context's tenant as stored, without adopting the process tenant: the lifecycle reads it so
/// a context emptied by a transition or a failure is initialized afresh, not adopted.
fn stored() -> Option<CurrentTenant> {
    context::get_hidden(TENANT)
}

/// The tenant a queued job was dispatched for, from its payload's context alone: in a
/// `tenants:run` subprocess a job dispatched centrally must not adopt the process tenant.
pub(crate) fn job_tenant_id() -> Option<TenantId> {
    stored().map(|tenant| tenant.id)
}

/// Whether this process is a `tenants:run` subprocess, which belongs to one tenant.
pub(crate) fn in_process_tenant() -> bool {
    PROCESS.get().is_some()
}

/// In a `tenants:run` subprocess, make the tenant a scoped block just initialized the one its
/// context falls back to; [`Restore`] puts the previous one back.
fn hold_fallback() {
    if PROCESS.get().is_some()
        && let Some(snapshot) = Snapshot::raw()
    {
        context::add_hidden(FALLBACK, &snapshot);
    }
}

/// Make the whole process belong to the tenant with key `id`, as the provider does at boot in a
/// `tenants:run` subprocess: initialize it (running its bootstrappers), make every later context
/// adopt it, and make its database connection the application's default connection.
///
/// # Errors
/// Returns [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, the errors of
/// [`initialize`], and an error when a process tenant was already set.
pub(crate) async fn boot_process_tenant(id: TenantId) -> laravel::Result<()> {
    let tenant = crate::database::on_central(TenancyConfig::current().model.find(id))
        .await?
        .ok_or(Error::TenantCouldNotBeIdentifiedById(id))?;
    initialize_context(tenant).await?;
    let snapshot = Snapshot::current().ok_or(Error::NotInitialized)?;
    if PROCESS.set(snapshot).is_err() {
        return Err(Error::Unsupported("a process tenant is already set").into());
    }
    if let Some(connection) = crate::database::tenant_connection_name() {
        let _ = PROCESS_LEASE.set(crate::database::lease_connection(&connection));
        laravel::db::manager().set_default_connection(connection);
    }
    Ok(())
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

/// The current tenant's key, as [`tenant_id`] reports it, read without the tenant's attributes
/// and without changing the context: in a `tenants:run` subprocess, a context the accessors would
/// make [adopt](adopt) the process tenant (or a scoped block's) already counts as that tenant's,
/// so the tenant log layer routes its lines before any accessor ran.
///
/// # Panics
/// Panics outside the application.
pub(crate) fn current_id() -> Option<TenantId> {
    /// The key of the hidden tenant entry; serde skips the attributes.
    #[derive(serde::Deserialize)]
    struct TenantKey {
        id: TenantId,
    }
    /// A [`Snapshot`]'s tenant key alone.
    #[derive(serde::Deserialize)]
    struct SnapshotKey {
        tenant: TenantKey,
    }
    if let Some(tenant) = context::get_hidden::<TenantKey>(TENANT) {
        return Some(tenant.id);
    }
    // The same conditions as `adopt`.
    let process = PROCESS.get()?;
    if context::get_hidden::<Value>(TENANT).is_some()
        || context::get_hidden::<bool>(CENTRAL).is_some()
    {
        return None;
    }
    Some(
        context::get_hidden::<SnapshotKey>(FALLBACK)
            .map_or(process.tenant.id, |fallback| fallback.tenant.id),
    )
}

/// The current tenant as stored in the context, without naming its model.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn current() -> Option<CurrentTenant> {
    adopt();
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
    adopt();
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
/// In a `tenants:run` subprocess, whose whole process belongs to one tenant, only that tenant
/// can be initialized; use [`run`] for another one.
///
/// # Errors
/// Returns serialization, bootstrapper and listener errors. When a bootstrapper fails, those
/// that ran are reverted and the context becomes central. Returns [`Error::Unsupported`] for
/// another tenant in a `tenants:run` subprocess.
///
/// # Panics
/// Panics outside the application.
pub async fn initialize<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    process_guard(Some(tenant.tenant_key()), OTHER_TENANT)?;
    adopt();
    initialize_model(tenant).await
}

async fn initialize_model<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    initialize_context(CurrentTenant {
        id: tenant.tenant_key(),
        attributes: serde_json::to_value(tenant)?,
    })
    .await
}

/// In a `tenants:run` subprocess, a public lifecycle call may not move a context off the
/// process tenant: the process-wide default connection stays the tenant's, so plain queries
/// would hit the wrong database. [`run`] and [`central`] scope their queries instead.
fn process_guard(target: Option<TenantId>, refusal: &'static str) -> laravel::Result<()> {
    match PROCESS.get() {
        Some(process) if target != Some(process.tenant.id) => {
            Err(Error::Unsupported(refusal).into())
        }
        _ => Ok(()),
    }
}

const OTHER_TENANT: &str = "initializing another tenant in a tenants:run subprocess, whose \
    whole process belongs to its tenant; use run(..), which scopes its queries";
const END: &str = "end() in a tenants:run subprocess, whose whole process belongs to its \
    tenant; use central(..), which scopes its queries";

/// Make the tenant with key `id` current, as `tenancy()->initialize($id)`.
///
/// # Errors
/// Returns [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, and the errors
/// of [`initialize`].
///
/// # Panics
/// Panics outside the application.
pub async fn initialize_by_id<T: TenantModel>(id: TenantId) -> laravel::Result<()> {
    let tenant = find::<T>(id.clone())
        .await?
        .ok_or(Error::TenantCouldNotBeIdentifiedById(id))?;
    initialize(&tenant).await
}

/// [`initialize`] for a tenant the context already stores.
///
/// # Errors
/// See [`initialize`].
pub async fn initialize_current(tenant: CurrentTenant) -> laravel::Result<()> {
    process_guard(Some(tenant.id.clone()), OTHER_TENANT)?;
    adopt();
    initialize_context(tenant).await
}

/// [`initialize_current`] without the `tenants:run` subprocess guard, for the scoped helpers and
/// the identification middleware.
pub(crate) async fn initialize_context(tenant: CurrentTenant) -> laravel::Result<()> {
    if stored().is_some_and(|current| current.id == tenant.id) {
        return Ok(());
    }
    // Ending the current tenant may fail (a listener); the new tenant is initialized anyway, so
    // callers such as `run`'s restore never stay central, and the error is returned at the end.
    let ended = Box::pin(end_context()).await;

    set_tenant(&tenant);
    context::add_hidden(BOOTSTRAPPED, Vec::<String>::new());
    crate::state::clear();
    if let Err(error) = Box::pin(bootstrap(&tenant)).await {
        if let Err(revert) = Box::pin(revert_bootstrappers(&tenant)).await {
            laravel::report(revert);
        }
        clear();
        return Err(error);
    }
    let initialized = Box::pin(scoped(TenancyInitialized { tenant }.dispatch())).await;
    ended.and(initialized)
}

async fn bootstrap(tenant: &CurrentTenant) -> laravel::Result<()> {
    // No bootstrapper ran yet: these listeners run on the central connection, even inside
    // another tenant's `run`.
    scoped(
        InitializingTenancy {
            tenant: tenant.clone(),
        }
        .dispatch(),
    )
    .await?;
    scoped(
        BootstrappingTenancy {
            tenant: tenant.clone(),
        }
        .dispatch(),
    )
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
    // Listeners from here on run on the tenant's connection.
    scoped(
        TenancyBootstrapped {
            tenant: tenant.clone(),
        }
        .dispatch(),
    )
    .await
}

/// Revert the bootstrappers that ran, in reverse configuration order. Every bootstrapper is
/// reverted even when a listener or another bootstrapper fails; the first error is returned.
async fn revert_bootstrappers(tenant: &CurrentTenant) -> laravel::Result<()> {
    let mut first = None;
    keep(
        &mut first,
        scoped(
            RevertingToCentralContext {
                tenant: tenant.clone(),
            }
            .dispatch(),
        )
        .await,
    );
    let ran = bootstrapped();
    for bootstrapper in TenancyConfig::current().bootstrappers.0.iter().rev() {
        if ran.iter().any(|name| name == bootstrapper.name()) {
            keep(&mut first, bootstrapper.revert().await);
        }
    }
    context::add_hidden(BOOTSTRAPPED, Vec::<String>::new());
    crate::state::clear();
    keep(
        &mut first,
        scoped(
            RevertedToCentralContext {
                tenant: tenant.clone(),
            }
            .dispatch(),
        )
        .await,
    );
    first.map_or(Ok(()), Err)
}

/// Return to the central context, as `tenancy()->end()`. Does nothing when no tenant is current.
///
/// Dispatches [`EndingTenancy`], reverts the bootstrappers between [`RevertingToCentralContext`]
/// and [`RevertedToCentralContext`], then dispatches [`TenancyEnded`]. The context is central
/// afterwards even when a step fails.
///
/// In a `tenants:run` subprocess, whose whole process belongs to one tenant, use [`central`]
/// instead.
///
/// # Errors
/// Returns bootstrapper and listener errors, and [`Error::Unsupported`] while a tenant is current
/// in a `tenants:run` subprocess.
///
/// # Panics
/// Panics outside the application.
pub async fn end() -> laravel::Result<()> {
    if initialized() {
        process_guard(None, END)?;
    }
    end_context().await
}

/// [`end`] without the `tenants:run` subprocess guard, for the scoped helpers and the
/// identification middleware.
pub(crate) async fn end_context() -> laravel::Result<()> {
    let Some(tenant) = stored() else {
        return Ok(());
    };
    let mut first = None;
    keep(
        &mut first,
        Box::pin(scoped(
            EndingTenancy {
                tenant: tenant.clone(),
            }
            .dispatch(),
        ))
        .await,
    );
    keep(&mut first, Box::pin(revert_bootstrappers(&tenant)).await);
    keep(
        &mut first,
        Box::pin(scoped(
            TenancyEnded {
                tenant: tenant.clone(),
            }
            .dispatch(),
        ))
        .await,
    );
    clear();
    first.map_or(Ok(()), Err)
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
    end_context().await?;
    initialize_context(tenant).await
}

/// Restores the context's raw tenancy state if the callback panics or the future is dropped.
/// Every other exit restores through [`restore`], which runs the lifecycle.
struct Restore {
    previous: Option<Previous>,
    /// The context's fallback tenant before the block, put back when the block ends.
    fallback: Option<Value>,
    armed: bool,
}

/// The tenancy state a scoped helper returns the context to.
enum Previous {
    Tenant(Snapshot),
    /// No tenant; `left` when the context left the process tenant on purpose.
    Central {
        left: bool,
    },
}

impl Restore {
    fn new() -> Self {
        let previous = match Snapshot::current() {
            Some(snapshot) => Previous::Tenant(snapshot),
            None => Previous::Central {
                left: left_process_tenant(),
            },
        };
        Self {
            previous: Some(previous),
            fallback: context::get_hidden(FALLBACK),
            armed: true,
        }
    }

    /// Put the previous fallback back, before restoring, so a failed restore falls back to the
    /// enclosing block's tenant.
    fn put_back_fallback(&self) {
        match &self.fallback {
            Some(fallback) => context::add_hidden(FALLBACK, fallback),
            None => context::forget_hidden(FALLBACK),
        }
    }

    fn disarm(mut self) -> Previous {
        self.armed = false;
        self.put_back_fallback();
        self.previous.take().expect("a guard is disarmed once")
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        if self.armed && context::Context::current().is_some() {
            self.put_back_fallback();
            match &self.previous {
                Some(Previous::Tenant(snapshot)) => snapshot.apply(),
                Some(Previous::Central { left }) => {
                    clear();
                    if *left {
                        leave_process_tenant();
                    }
                }
                None => {}
            }
        }
    }
}

async fn restore(previous: Previous) -> laravel::Result<()> {
    match previous {
        Previous::Tenant(previous) => Box::pin(initialize_context(previous.tenant)).await,
        Previous::Central { left } => {
            // Mark first: a nested tenant that failed to initialize left the context empty, and
            // must not be mistaken for the process tenant and ended. The mark never hides a
            // tenant the context still has.
            if left {
                leave_process_tenant();
            }
            Box::pin(end_context()).await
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
    let outcome = match Box::pin(initialize_model(tenant)).await {
        Ok(()) => {
            hold_fallback();
            Ok(Box::pin(scoped(callback())).await)
        }
        Err(error) => Err(error),
    };
    finish(guard, outcome).await
}

/// Restore the previous context whatever the outcome, then return the outcome (or the restore
/// error when the outcome succeeded).
async fn finish<T>(guard: Restore, outcome: laravel::Result<T>) -> laravel::Result<T> {
    let restored = restore(guard.disarm()).await;
    let output = outcome?;
    restored?;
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
    let outcome = match Box::pin(initialize_context(tenant)).await {
        Ok(()) => {
            hold_fallback();
            Ok(Box::pin(scoped(callback())).await)
        }
        Err(error) => Err(error),
    };
    finish(guard, outcome).await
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
    let mut outcome = Ok(());
    for tenant in tenants {
        if let Err(error) = Box::pin(initialize_model(&tenant)).await {
            outcome = Err(error);
            break;
        }
        hold_fallback();
        if let Err(error) = Box::pin(scoped(callback(tenant))).await {
            outcome = Err(error);
            break;
        }
    }
    finish(guard, outcome).await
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
    let outcome = match Box::pin(end_context()).await {
        Ok(()) => {
            leave_process_tenant();
            // A central context has no block tenant to fall back to, and jobs dispatched here
            // copy the hidden context: drop the enclosing block's (restored by the guard).
            context::forget_hidden(FALLBACK);
            Ok(Box::pin(scoped(callback())).await)
        }
        Err(error) => Err(error),
    };
    finish(guard, outcome).await
}

/// [`run`] for a context that already carries a tenant's raw values, such as a queued job: forget
/// them first so the tenant is initialized afresh, its bootstrappers run and the events fire.
pub(crate) async fn run_fresh<T, F, Fut>(tenant: &T, callback: F) -> laravel::Result<Fut::Output>
where
    T: TenantModel,
    F: FnOnce() -> Fut,
    Fut: Future,
{
    fresh_job_context();
    run(tenant, callback).await
}

/// Run a job dispatched centrally, in a `tenants:run` subprocess, on the central connection.
///
/// Unlike [`central`], nothing is ended or restored: the job's context is fresh and dropped after
/// the job, and it keeps its central mark, so a job chained from it is dispatched centrally too.
pub(crate) async fn central_job<F, Fut>(callback: F) -> Fut::Output
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    fresh_job_context();
    Box::pin(scoped(callback())).await
}

/// Prepare a job's fresh context: no tenant, not adopting the process tenant, no block tenant.
fn fresh_job_context() {
    clear();
    leave_process_tenant();
    context::forget_hidden(FALLBACK);
}
