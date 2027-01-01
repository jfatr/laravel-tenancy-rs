//! The current tenant, kept in Laravel's context, and the tenancy lifecycle.
//!
//! The tenant lives in the context of the request, command, job or `Application::scope` it was
//! initialized in. Queued jobs copy their dispatcher's context, so a job dispatched while a tenant
//! is current runs for that tenant too (stancl/tenancy's `QueueTenancyBootstrapper`).

use crate::database::scoped;
use crate::{
    BootstrappingTenancy, CurrentTenant, EndingTenancy, Error, InitializingTenancy,
    RevertedToCentralContext, RevertingToCentralContext, TenancyBootstrapped, TenancyConfig,
    TenancyEnded, TenancyInitialized, TenantId, TenantModel, TenantModelHandle,
};
use laravel::context;
use serde_json::{Map, Value};
use std::sync::{OnceLock, PoisonError, RwLock};

/// Hidden context key holding the current tenant.
const TENANT: &str = "tenancy.tenant";
/// Hidden context key holding the names of the bootstrappers that ran for the current tenant.
const BOOTSTRAPPED: &str = "tenancy.bootstrapped";
/// Hidden context key holding the type path of the model the current tenant was initialized with,
/// when the crate knows it, so a restore reloads the tenant from that model.
/// Logged context key, so every log line carries the tenant. The application may overwrite it,
/// so nothing reads it to decide the tenant: [`current_id`] reads the hidden entry.
pub(crate) const LOGGED_TENANT_ID: &str = "tenant_id";
/// Hidden context key marking a context that left the [process tenant](boot_process_tenant).
const CENTRAL: &str = "tenancy.central";
/// Hidden context key holding the tenant an empty context falls back to inside a scoped block of a
/// `tenants:run` subprocess, instead of the process tenant.
const FALLBACK: &str = "tenancy.fallback";
/// Hidden context key holding the tenant whose middleware ended while its request goes on: see
/// [`Ended`].
const ENDED: &str = "tenancy.ended";
/// Hidden context key marking a [`central`] block of the middleware around a request whose tenant
/// [`ENDED`], so the jobs dispatched in it are central.
const CENTRAL_JOBS: &str = "tenancy.central_jobs";
/// Hidden context key marking where that middleware reads the context's own values instead of the
/// [`ENDED`] tenant: see [`OwnValues`].
const OWN_VALUES: &str = "tenancy.own_values";

/// The tenant the whole process belongs to, in a `tenants:run` subprocess. Its key never changes;
/// its attributes follow the writes [`refresh_current`] publishes.
static PROCESS: OnceLock<RwLock<Snapshot>> = OnceLock::new();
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
        if let Some(snapshot) = left_over() {
            return Some(snapshot);
        }
        adopt();
        Self::raw()
    }

    /// The context's own state, without adopting the process tenant.
    fn raw() -> Option<Self> {
        Some(Self {
            tenant: context::get_hidden(TENANT)?,
            bootstrapped: context::get_hidden(BOOTSTRAPPED).unwrap_or_default(),
            state: crate::state::raw().unwrap_or_default(),
        })
    }

    fn apply(&self) {
        set_tenant(&self.tenant);
        context::add_hidden(BOOTSTRAPPED, &self.bootstrapped);
        crate::state::replace(&self.state);
    }
}

/// The tenant of a request between the end of its identification middleware and the end of the
/// request. The code that still runs for its page reads it: the work the request left running (a
/// streamed body's producer, or a task started with `task::background` or `task::spawn`), and the
/// middleware around the identification middleware, where Inertia computes lazy props. They share the
/// request's context, and a central one would let their scoped queries read every tenant's rows.
///
/// The context's own values are central meanwhile, so a [`run`] or [`central`] block of that
/// middleware begins and ends there. It changes nothing for the work left behind: the middleware
/// runs in the request's own task, and that work in others, so the task tells them apart. Once
/// the whole request finished, the tenant goes back into the context ([`keep_after_request`]).
#[derive(serde::Serialize, serde::Deserialize)]
struct Ended {
    /// The request's task.
    task: Option<String>,
    snapshot: Snapshot,
}

fn current_task() -> Option<String> {
    tokio::task::try_id().map(|task| task.to_string())
}

/// The tenant of an ended request, for the code that still runs for it. A job copies the values of
/// the request that dispatched it, so it settles them first ([`settle_job`]).
fn left_over() -> Option<Snapshot> {
    // Almost every context has none, which costs one lookup.
    context::get_hidden::<serde::de::IgnoredAny>(ENDED)?;
    if in_request() {
        return ended();
    }
    settle_job(ended().as_ref());
    None
}

fn in_request() -> bool {
    context::Context::current().is_some_and(|context| context.is_request())
}

/// The ended request's tenant, when the code reading it runs for that tenant, without changing the
/// context.
///
/// A job dispatched between the end of the identification middleware and the end of the request
/// doesn't tell who dispatched it: the work left behind, or the middleware around. It is the
/// tenant's, because a central one would read every tenant's rows, unless it was dispatched inside
/// [`central`] or for the tenant of a [`run`].
fn ended() -> Option<Snapshot> {
    /// The task alone; serde skips the tenant's attributes.
    #[derive(serde::Deserialize)]
    struct Task {
        task: Option<String>,
    }
    // Almost every context has none, which costs one lookup.
    let ended = context::get_hidden::<Task>(ENDED)?;
    if in_request() {
        if ended.task == current_task()
            && (context::get_hidden::<bool>(OWN_VALUES).is_some()
                || context::get_hidden::<serde::de::IgnoredAny>(TENANT).is_some())
        {
            return None;
        }
    } else if context::get_hidden::<bool>(CENTRAL_JOBS).is_some()
        || context::get_hidden::<serde::de::IgnoredAny>(TENANT).is_some()
    {
        return None;
    }
    context::get_hidden::<Ended>(ENDED).map(|ended| ended.snapshot)
}

/// Turn a job's copy of [`ENDED`] into the ordinary values of a job of `snapshot`'s tenant, or of
/// none. The tenant goes in before the mark goes away, so another task of the job never finds
/// neither.
fn settle_job(snapshot: Option<&Snapshot>) {
    if let Some(snapshot) = snapshot {
        snapshot.apply();
    }
    context::forget_hidden(ENDED);
    context::forget_hidden(CENTRAL_JOBS);
    context::forget_hidden(OWN_VALUES);
}

/// Whether this is the request's own task, after its tenant [`ENDED`].
fn in_ended_request() -> bool {
    #[derive(serde::Deserialize)]
    struct Task {
        task: Option<String>,
    }
    context::get_hidden::<Task>(ENDED)
        .is_some_and(|ended| in_request() && ended.task == current_task())
}

/// The [`OWN_VALUES`] mark, held by the request's own task while it ends the tenant and in its
/// [`run`] and [`central`] blocks, unless an enclosing one holds it. Forgotten on drop.
struct OwnValues {
    added: bool,
}

impl OwnValues {
    fn hold() -> Self {
        let added = in_ended_request() && context::get_hidden::<bool>(OWN_VALUES).is_none();
        if added {
            context::add_hidden(OWN_VALUES, true);
        }
        Self { added }
    }
}

impl Drop for OwnValues {
    fn drop(&mut self) {
        if self.added && context::Context::current().is_some() {
            context::forget_hidden(OWN_VALUES);
        }
    }
}

/// The bootstrappers' state of [`left_over`]'s tenant.
pub(crate) fn left_over_state() -> Option<Map<String, Value>> {
    left_over().map(|snapshot| snapshot.state)
}

/// Replace the bootstrappers' state of [`left_over`]'s tenant. `false` when there is none, and the
/// context's own values hold the state.
pub(crate) fn store_left_over_state(state: &Map<String, Value>) -> bool {
    if left_over().is_none() {
        return false;
    }
    if let Some(mut ended) = context::get_hidden::<Ended>(ENDED) {
        ended.snapshot.state.clone_from(state);
        context::add_hidden(ENDED, ended);
    }
    true
}

/// Before work an ended request left running changes the tenant itself, let the context's own values
/// decide again: the change's [`Restore`] holds the tenant to return to. The request's own task
/// already changes the context's own values, and leaves that work its tenant.
fn take_over() {
    if left_over().is_some() && !in_ended_request() {
        context::forget_hidden(ENDED);
    }
}

/// Once the current request finished, its middleware included and before its body is sent, put the
/// tenant [`end_request`] ended back in the context's own values: only the work the request left
/// behind and the body still run in it, and no task tells them apart from the request anymore.
pub(crate) fn keep_after_request() {
    if !context::Context::current().is_some_and(|context| context.is_request()) {
        return;
    }
    context::on_finish(async || {
        if let Some(ended) = context::get_hidden::<Ended>(ENDED) {
            // Even when the middleware around it initialized another tenant and didn't end it.
            ended.snapshot.apply();
            context::forget_hidden(ENDED);
            context::forget_hidden(OWN_VALUES);
        }
        Ok(())
    });
}

/// [`end_context`] at the end of the identification middleware: the rest of the request and the work
/// it leaves running keep the tenant (see [`Ended`]). The listeners and bootstrappers that end it
/// see the context's own values, as for [`end`].
pub(crate) async fn end_request() -> laravel::Result<()> {
    if context::Context::current().is_some_and(|context| context.is_request())
        && let Some(snapshot) = Snapshot::raw()
    {
        context::add_hidden(
            ENDED,
            Ended {
                task: current_task(),
                snapshot,
            },
        );
    }
    let _own = OwnValues::hold();
    end_context().await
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

/// The same required fields as `CurrentTenant`, without materializing its attribute tree.
#[derive(serde::Deserialize)]
struct Identity {
    id: TenantId,
    #[serde(rename = "attributes")]
    _attributes: serde::de::IgnoredAny,
    model: Option<String>,
}

fn stored_identity() -> Option<Identity> {
    context::get_hidden(TENANT)
}

/// The type path of the current tenant's model, when its copy knows it (see
/// [`CurrentTenant::model`]).
pub(crate) fn current_model() -> Option<String> {
    if let Some(snapshot) = left_over() {
        return snapshot.tenant.model().map(str::to_owned);
    }
    stored_identity().and_then(|tenant| tenant.model)
}

/// Publish the tenant with key `id`, just written through the model whose type path is `model`,
/// to every copy a context can show for that tenant: the current tenant, the tenant a scoped
/// block falls back to, and the process tenant of a `tenants:run` subprocess, each when it is
/// that tenant as that model. A tenant a live [`run`] or [`central`] will restore is reloaded
/// from the database then, so it needs no copy here. Does nothing outside the application.
///
/// Once the write commits (right away outside a transaction, after the outermost transaction
/// commits otherwise, never when it rolls back), the row is read again from the central writer
/// and that committed row is published, so the last committed write wins. The transaction is the
/// innermost one of any connection (laravel-rust has no hook per connection): when another
/// connection's transaction commits first, the read sees only what the central connection
/// committed, and a write committed later is seen at the next restore.
///
/// # Errors
/// Returns an error when the current transaction already rolled back.
pub(crate) async fn refresh_current(id: TenantId, model: &'static str) -> laravel::Result<()> {
    if context::Context::current().is_none() {
        return Ok(());
    }
    laravel::db::after_commit(move || async move {
        publish_committed(id, model).await;
        Ok(())
    })
    .await
}

/// Read the committed row of the tenant with key `id` through its model and publish it. A lookup
/// error is reported, never returned: the write already committed. An unknown or ambiguous model
/// path, a deleted row, or a context that holds no copy of the tenant, publishes nothing (and
/// a context without a copy skips the read).
async fn publish_committed(id: TenantId, model: &'static str) {
    if !holds_copy(&id, model) {
        return;
    }
    let Some(handle) = TenantModelHandle::by_type(model) else {
        return;
    };
    match handle.find_fresh(id).await {
        Ok(Some(fresh)) => refresh_now(&fresh, model),
        Ok(None) => {}
        Err(error) => laravel::report(error),
    }
}

/// Whether the context holds a copy of the tenant with key `id` as `model` that
/// [`refresh_now`] would replace: the current tenant, the fallback, the tenant of an ended request
/// or the process tenant.
fn holds_copy(id: &str, model: &str) -> bool {
    context::Context::current().is_some()
        && (is_current(id, Some(model))
            || context::get_hidden::<Snapshot>(FALLBACK)
                .is_some_and(|fallback| matches(&fallback, id, Some(model)))
            || context::get_hidden::<Ended>(ENDED)
                .is_some_and(|ended| matches(&ended.snapshot, id, Some(model)))
            || PROCESS.get().is_some_and(|process| {
                matches(
                    &process.read().unwrap_or_else(PoisonError::into_inner),
                    id,
                    Some(model),
                )
            }))
}

/// [`refresh_current`] once the write committed. Only the stored copies change, never the
/// lifecycle marks, so a context that left the process tenant stays central.
fn refresh_now(tenant: &CurrentTenant, model: &str) {
    if context::Context::current().is_none() {
        return;
    }
    // Each copy keeps its own label: a copy of no known model stays one.
    let refreshed = |copy: &CurrentTenant| tenant.clone().with_model(copy.model());
    if let Some(current) = stored()
        && is_current(&tenant.id, Some(model))
    {
        context::add_hidden(TENANT, refreshed(&current));
    }
    if let Some(mut fallback) = context::get_hidden::<Snapshot>(FALLBACK)
        && matches(&fallback, &tenant.id, Some(model))
    {
        fallback.tenant = refreshed(&fallback.tenant);
        context::add_hidden(FALLBACK, &fallback);
    }
    if let Some(mut ended) = context::get_hidden::<Ended>(ENDED)
        && matches(&ended.snapshot, &tenant.id, Some(model))
    {
        ended.snapshot.tenant = refreshed(&ended.snapshot.tenant);
        context::add_hidden(ENDED, ended);
    }
    if let Some(process) = PROCESS.get() {
        let mut process = process.write().unwrap_or_else(PoisonError::into_inner);
        if matches(&process, &tenant.id, Some(model)) {
            process.tenant = refreshed(&process.tenant);
        }
    }
}

/// The process tenant's key, in a `tenants:run` subprocess, read without copying its snapshot.
fn process_id() -> Option<TenantId> {
    PROCESS.get().map(|process| {
        process
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .tenant
            .id
            .clone()
    })
}

/// The process tenant's snapshot, in a `tenants:run` subprocess.
fn process_snapshot() -> Option<Snapshot> {
    PROCESS.get().map(|process| {
        process
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    })
}

/// Whether `snapshot` holds the tenant with key `id` of the model whose type path is `model`. A
/// model either side doesn't know (a copy built with [`CurrentTenant::new`]) matches any
/// model; a path two model types share matches none.
fn matches(snapshot: &Snapshot, id: &str, model: Option<&str>) -> bool {
    snapshot.tenant.id == id && models_match(snapshot.tenant.model(), model)
}

/// Whether a tenant of the model whose type path is `current` is one of `model`: a model either
/// side doesn't know matches any, a path two model types share matches none.
pub(crate) fn models_match(current: Option<&str>, model: Option<&str>) -> bool {
    match (current, model) {
        (Some(current), Some(model)) => current == model && !TenantModelHandle::is_ambiguous(model),
        _ => true,
    }
}

/// Whether the context stores the tenant with key `id` of the model whose type path is `model`,
/// so a row of that model may be copied into the context, by the rule of [`matches`].
fn is_current(id: &str, model: Option<&str>) -> bool {
    stored_identity()
        .is_some_and(|current| current.id == id && models_match(current.model.as_deref(), model))
}

/// Whether making `tenant` (as the model its copy names) current changes nothing. Under
/// a path two model types share, the model can't be told apart, so only the very copy the
/// context holds is unchanged. When only one side knows its model (a copy built with
/// [`CurrentTenant::new`], and a labelled one, or the other way round), a key alone can't tell two
/// models' rows apart either, so again only the very copy is unchanged.
fn is_unchanged(tenant: &CurrentTenant) -> bool {
    // The key and model settle almost every call; the attributes are read only when they don't.
    let Some(current) = stored_identity() else {
        return false;
    };
    if current.id != tenant.id {
        return false;
    }
    let (current, model) = (current.model.as_deref(), tenant.model());
    if current.is_some() == model.is_some() && models_match(current, model) {
        return true;
    }
    if current.is_some() && model.is_some() && current != model {
        return false;
    }
    stored().is_some_and(|stored| stored.same_copy(tenant))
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
    if PROCESS.get().is_some()
        && context::get_hidden::<serde::de::IgnoredAny>(TENANT).is_none()
        && context::get_hidden::<bool>(CENTRAL).is_none()
        && let Some(snapshot) = context::get_hidden::<Snapshot>(FALLBACK).or_else(process_snapshot)
    {
        snapshot.apply();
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
    // Settles a job that an ended request's work dispatched.
    let _ = left_over();
    stored_identity().map(|tenant| tenant.id)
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
    let model = TenancyConfig::current().model;
    let tenant = crate::database::on_central(model.find(id.clone()))
        .await?
        .ok_or(Error::TenantCouldNotBeIdentifiedById(id))?;
    initialize_context(tenant).await?;
    let snapshot = Snapshot::current().ok_or(Error::NotInitialized)?;
    if PROCESS.set(RwLock::new(snapshot)).is_err() {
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
    tenant_id().is_some()
}

/// The current tenant's key, or `None` in the central context.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn tenant_id() -> Option<TenantId> {
    if let Some(snapshot) = left_over() {
        return Some(snapshot.tenant.id);
    }
    adopt();
    stored_identity().map(|tenant| tenant.id)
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
    if let Some(snapshot) = ended() {
        return Some(snapshot.tenant.id);
    }
    if let Some(tenant) = context::get_hidden::<TenantKey>(TENANT) {
        return Some(tenant.id);
    }
    // The same conditions as `adopt`.
    if PROCESS.get().is_none()
        || context::get_hidden::<serde::de::IgnoredAny>(TENANT).is_some()
        || context::get_hidden::<bool>(CENTRAL).is_some()
    {
        return None;
    }
    match context::get_hidden::<SnapshotKey>(FALLBACK) {
        Some(fallback) => Some(fallback.tenant.id),
        None => process_id(),
    }
}

/// The current tenant as stored in the context, without naming its model.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn current() -> Option<CurrentTenant> {
    if let Some(snapshot) = left_over() {
        return Some(snapshot.tenant);
    }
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
    if let Some(snapshot) = left_over() {
        return snapshot.bootstrapped;
    }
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
/// the current tenant first. When two model types share a type path (two versions of one crate),
/// the tenant counts as current only if the context holds the same attributes. Dispatches [`InitializingTenancy`], runs the configured
/// [bootstrappers](crate::TenancyBootstrapper) between [`BootstrappingTenancy`] and
/// [`TenancyBootstrapped`], then dispatches [`TenancyInitialized`].
///
/// In a `tenants:run` subprocess, whose whole process belongs to one tenant, only that tenant
/// can be initialized; use [`run`] for another one.
///
/// # Errors
/// Returns serialization, bootstrapper and listener errors. When a bootstrapper fails, those
/// that ran are reverted and the context becomes central. Returns [`Error::Unsupported`] for
/// another tenant in a `tenants:run` subprocess, or for a tenant of another model with the
/// process tenant's key (the process's default connection is that key's).
///
/// # Panics
/// Panics outside the application.
pub async fn initialize<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    process_guard(Some(&tenant.tenant_key()), OTHER_TENANT)?;
    adopt();
    initialize_model(tenant).await
}

async fn initialize_model<T: TenantModel>(tenant: &T) -> laravel::Result<()> {
    initialize_context(crate::models::stamped(tenant)?).await
}

/// In a `tenants:run` subprocess, a public lifecycle call may not move a context off the
/// process tenant: the process-wide default connection stays the tenant's, so plain queries
/// would hit the wrong database. [`run`] and [`central`] scope their queries instead.
fn process_guard(target: Option<&str>, refusal: &'static str) -> laravel::Result<()> {
    match process_id() {
        Some(process) if target != Some(process.as_str()) => {
            Err(Error::Unsupported(refusal).into())
        }
        _ => Ok(()),
    }
}

const OTHER_TENANT: &str = "initializing another tenant in a tenants:run subprocess, whose \
    whole process belongs to its tenant; use run(..), which scopes its queries";
const SAME_KEY_OTHER_MODEL: &str = "initializing a tenant of another model with the process \
    tenant's key in a tenants:run subprocess, whose default connection is that key's";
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

/// [`initialize`] for a tenant as the context stores it, as the model the copy names
/// ([`CurrentTenant::model`]). A copy of no known model ([`CurrentTenant::new`]) is taken as a row
/// of [`TenancyConfig::model`] by features that read the row, and a [`run`] or [`central`] that
/// ends it restores the copy given here rather than reloading it.
/// A typed call ([`initialize`], [`run`]) with a different copy under the same key, such as
/// another model's row, initializes it as a tenant of its own, and the context gets the copy
/// given here back when that call's [`run`] ends; the very same copy changes nothing.
///
/// # Errors
/// See [`initialize`].
pub async fn initialize_current(tenant: CurrentTenant) -> laravel::Result<()> {
    process_guard(Some(&tenant.id), OTHER_TENANT)?;
    adopt();
    initialize_context(tenant).await
}

/// [`initialize_current`] without the `tenants:run` subprocess guard, for the scoped helpers and
/// the identification middleware, as the model the copy names.
pub(crate) async fn initialize_context(tenant: CurrentTenant) -> laravel::Result<()> {
    initialize_in(tenant, None).await
}

/// [`initialize_context`] for a scoped block, whose `language` starts once the previous tenant
/// ended and before this one's bootstrappers run.
async fn initialize_in(
    tenant: CurrentTenant,
    language: Option<&mut Language>,
) -> laravel::Result<()> {
    take_over();
    if is_unchanged(&tenant) {
        return Ok(());
    }
    let model = tenant.model();
    if let Some(process) = process_snapshot()
        && tenant.id == process.tenant.id
        && !matches(&process, &tenant.id, model)
        // Under a path two model types share, the process tenant's own copy still matches.
        && !(model.is_some() && process.tenant.model() == model && process.tenant == tenant)
    {
        return Err(Error::Unsupported(SAME_KEY_OTHER_MODEL).into());
    }
    // Ending the current tenant may fail (a listener); the new tenant is initialized anyway, so
    // callers such as `run`'s restore never stay central, and the error is returned at the end.
    let ended = Box::pin(end_context()).await;
    if let Some(language) = language {
        language.start();
    }

    let unfinished = Unfinished::hold();
    set_tenant(&tenant);
    context::add_hidden(BOOTSTRAPPED, Vec::<String>::new());
    crate::state::clear();
    if let Err(error) = Box::pin(bootstrap(&tenant)).await {
        if let Err(revert) = Box::pin(revert_bootstrappers(&tenant)).await {
            laravel::report(revert);
        }
        return Err(error);
    }
    unfinished.finish();
    let initialized = Box::pin(scoped(TenancyInitialized { tenant }.dispatch())).await;
    ended.and(initialized)
}

/// Clears the context's tenant on drop, unless the change it covers [finished](Self::finish): a tenant
/// whose bootstrappers didn't all run, or were already reverted, is never left current when the
/// change fails, panics or is cancelled. Kept, it would count as initialized, so a later
/// [`initialize`] or [`run`] would change nothing and work for it without its connection or cache
/// prefix.
struct Unfinished {
    armed: bool,
}

impl Unfinished {
    const fn hold() -> Self {
        Self { armed: true }
    }

    fn finish(mut self) {
        self.armed = false;
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        if self.armed && context::Context::current().is_some() {
            clear();
        }
    }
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
    let app = laravel::config();
    let config = TenancyConfig::for_app(&app);
    for bootstrapper in &config.bootstrappers.0 {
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
    let app = laravel::config();
    let config = TenancyConfig::for_app(&app);
    for bootstrapper in config.bootstrappers.0.iter().rev() {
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
    if in_ended_request() && stored().is_none() {
        // The middleware around a tenant's route leaves the request's tenant for good.
        context::add_hidden(OWN_VALUES, true);
        context::add_hidden(CENTRAL_JOBS, true);
    }
    end_context().await
}

/// [`end`] without the `tenants:run` subprocess guard, for the scoped helpers and the
/// identification middleware.
pub(crate) async fn end_context() -> laravel::Result<()> {
    let Some(tenant) = stored() else {
        return Ok(());
    };
    // The context becomes central when this returns, or when it is cancelled.
    let _ended = Unfinished::hold();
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
        Box::pin(scoped(TenancyEnded { tenant }.dispatch())).await,
    );
    first.map_or(Ok(()), Err)
}

/// End and initialize the current tenant again, re-running its bootstrappers, as
/// `tenancy()->reinitialize()`. The tenant is reloaded from the database in between (see
/// [`run`] for when). When ending the tenant fails, the context stays central and the error is
/// returned.
///
/// # Errors
/// See [`end`] and [`initialize`].
///
/// # Panics
/// Panics outside the application.
pub async fn reinitialize() -> laravel::Result<()> {
    if current().is_none() {
        return Ok(());
    }
    let guard = Restore::new();
    if let Err(error) = Box::pin(end_context()).await {
        disarm_fresh(guard).await;
        return Err(error);
    }
    // Reloaded after the end, so a write by an ending listener is kept, and while the guard is
    // armed, so a cancelled reload still puts the tenant back.
    let reloaded = match guard.tenant() {
        Some(previous) => Some(reload_between(previous).await),
        None => None,
    };
    match (disarm_fresh(guard).await, reloaded) {
        (Previous::Tenant(previous), Some((tenant, reloaded))) => {
            reloaded?;
            initialize_again(*previous, tenant).await
        }
        _ => Ok(()),
    }
}

/// Restores the context's raw tenancy state if the callback panics or the future is dropped.
/// Every other exit restores through [`restore`], which runs the lifecycle and reloads the
/// tenant first.
struct Restore {
    previous: Option<Previous>,
    /// The context's fallback tenant before the block, put back when the block ends.
    fallback: Option<Value>,
    armed: bool,
}

/// The tenancy state a scoped helper returns the context to.
enum Previous {
    Tenant(Box<Snapshot>),
    /// No tenant; `left` when the context left the process tenant on purpose.
    Central {
        left: bool,
    },
}

impl Restore {
    fn new() -> Self {
        let previous = match Snapshot::current() {
            Some(snapshot) => Previous::Tenant(Box::new(snapshot)),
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

    /// The tenant the guard will put back, if any.
    fn tenant(&self) -> Option<&Snapshot> {
        match &self.previous {
            Some(Previous::Tenant(snapshot)) => Some(snapshot),
            _ => None,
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

/// The application's language (`laravel::lang`) around a scoped block. It lives beside the context's
/// values, where [`Restore`] doesn't reach, and `lang::set_locale` changes it for the whole context:
/// without this, a language chosen for one tenant would stay for the next one and for the caller.
///
/// Dropping it, on every exit of the block (a panic or a cancelled future included), puts back the
/// language the block found.
struct Language {
    /// The language when the block began.
    found: String,
    /// The language the block's own tenant (or the central context) started with: `found` without
    /// what the previous tenant's bootstrappers had changed, once they reverted it.
    started: Option<String>,
}

impl Language {
    fn hold() -> Self {
        Self {
            found: laravel::lang::locale(),
            started: None,
        }
    }

    /// Begin a tenant of the block: the first one records the language, the next ones return to it.
    fn start(&mut self) {
        if self.started.is_some() {
            self.reset();
        } else {
            self.started = Some(laravel::lang::locale());
        }
    }

    /// Return to the language the block's tenants start with, so the bootstrappers of the tenant
    /// initialized next don't take the last one's language for the central context's.
    fn reset(&self) {
        if let Some(started) = &self.started {
            speak(started);
        }
    }
}

impl Drop for Language {
    fn drop(&mut self) {
        if context::Context::current().is_some() {
            speak(&self.found);
        }
    }
}

/// Set the application's language, unless it already is `locale`: a context that never chose one
/// keeps following `APP_LOCALE`.
fn speak(locale: &str) {
    if laravel::lang::locale() != locale {
        laravel::lang::set_locale(locale);
    }
}

/// The snapshot's tenant as the database's writer holds it now, read with the model it was
/// initialized with, so writes made since the snapshot are kept. The snapshot's own copy when
/// that model isn't known in this process (a copy built with [`CurrentTenant::new`]), when
/// the tenant was deleted meanwhile, or when the lookup fails, with the lookup's error. The lookup
/// reads outside any open transaction (see [`TenantModel::find_tenant_committed`]), so a restore never
/// picks up a row that may still roll back; the context's own uncommitted writes reach it when
/// they commit ([`refresh_current`]). The snapshot's copy, too, when that read doesn't finish in
/// time (see [`TenantModelHandle::find_committed`]).
async fn reload(snapshot: &Snapshot) -> (CurrentTenant, laravel::Result<()>) {
    let Some(model) = snapshot.tenant.model().and_then(TenantModelHandle::by_type) else {
        return (snapshot.tenant.clone(), Ok(()));
    };
    match model.find_committed(snapshot.tenant.id.clone()).await {
        Ok(Some(fresh)) => (fresh, Ok(())),
        Ok(None) => (snapshot.tenant.clone(), Ok(())),
        Err(error) => (snapshot.tenant.clone(), Err(error)),
    }
}

/// [`reload`] while the context may hold no tenant (between ending a tenant and initializing the
/// next, or after a failure): in a `tenants:run` subprocess the empty context is marked central
/// meanwhile, so a tenancy read inside the model's finder doesn't adopt the process (or a block's)
/// tenant. The mark goes away with the reload, even when it is cancelled, so a failure afterwards
/// falls back as it does elsewhere.
async fn reload_between(snapshot: &Snapshot) -> (CurrentTenant, laravel::Result<()>) {
    let _mark = CentralMark::hold();
    reload(snapshot).await
}

/// The CENTRAL mark held for the length of a reload, added only when the context had no tenant and
/// hadn't left the process tenant, and forgotten on drop.
struct CentralMark {
    added: bool,
}

impl CentralMark {
    fn hold() -> Self {
        let added = PROCESS.get().is_some() && stored().is_none() && !left_process_tenant();
        if added {
            leave_process_tenant();
        }
        Self { added }
    }
}

impl Drop for CentralMark {
    fn drop(&mut self) {
        if self.added && context::Context::current().is_some() {
            context::forget_hidden(CENTRAL);
        }
    }
}

/// The [`CENTRAL_JOBS`] mark held for the length of a [`central`] block, added only where the
/// request's tenant ended and no enclosing block added it, and forgotten on drop.
struct CentralJobs {
    added: bool,
}

impl CentralJobs {
    fn hold() -> Self {
        let added = context::get_hidden::<serde::de::IgnoredAny>(ENDED).is_some()
            && context::get_hidden::<bool>(CENTRAL_JOBS).is_none();
        if added {
            context::add_hidden(CENTRAL_JOBS, true);
        }
        Self { added }
    }
}

impl Drop for CentralJobs {
    fn drop(&mut self) {
        if self.added && context::Context::current().is_some() {
            context::forget_hidden(CENTRAL_JOBS);
        }
    }
}

/// Reload the enclosing block's fallback tenant from the database, as every restored tenant is
/// (the copy the guard saved at entry misses the writes committed since), then disarm `guard`,
/// putting that fallback back. The reload runs while the guard is armed, so a cancelled lookup
/// still restores the context. A lookup that fails is reported and leaves the saved copy.
async fn disarm_fresh(guard: Restore) -> Previous {
    let saved = guard
        .fallback
        .clone()
        .and_then(|fallback| serde_json::from_value::<Snapshot>(fallback).ok());
    let reloaded = match &saved {
        Some(fallback) => Some(reload_between(fallback).await),
        None => None,
    };
    let previous = guard.disarm();
    match reloaded {
        Some((tenant, Ok(()))) => {
            // Read again: a refresh during the reload may have replaced it.
            if let Some(mut current) = context::get_hidden::<Snapshot>(FALLBACK)
                && current.tenant.id == tenant.id
            {
                current.tenant = tenant;
                context::add_hidden(FALLBACK, &current);
            }
        }
        Some((_, Err(error))) => laravel::report(error),
        None => {}
    }
    previous
}

/// Put back the tenant (or the central context) `guard` saved, after a scoped helper.
async fn restore(guard: Restore, language: &Language) -> laravel::Result<()> {
    if let Some(previous) = guard.tenant() {
        if is_unchanged(&previous.tenant) {
            // Still current: `refresh_current` kept the current copy up to date.
            disarm_fresh(guard).await;
            return Ok(());
        }
        return reinstate(guard, language).await;
    }
    match disarm_fresh(guard).await {
        Previous::Tenant(_) => Ok(()),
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

/// End the current tenant, then reload the tenant `guard` saved and initialize it, even when
/// ending or reloading fails. The reload comes after the end, so a write by an ending listener is
/// kept, and before the guard is disarmed, so a cancelled reload still puts the tenant back.
async fn reinstate(guard: Restore, language: &Language) -> laravel::Result<()> {
    let ended = Box::pin(end_context()).await;
    language.reset();
    let reloaded = match guard.tenant() {
        Some(previous) => Some(reload_between(previous).await),
        None => None,
    };
    match (disarm_fresh(guard).await, reloaded) {
        (Previous::Tenant(previous), Some((tenant, reloaded))) => {
            let initialized = initialize_again(*previous, tenant).await;
            ended.and(reloaded).and(initialized)
        }
        _ => ended,
    }
}

/// Initialize `tenant`, the reloaded tenant of `previous`, once the [`Restore`] that held `previous`
/// is disarmed. Cancelled (or panicking) before the bootstrappers ran, it puts `previous` back as it
/// was, as the guard would have: the caller's work goes on for its tenant, not centrally. An
/// error leaves the context central, as for [`initialize`].
async fn initialize_again(previous: Snapshot, tenant: CurrentTenant) -> laravel::Result<()> {
    /// The state to put back while the initialization runs.
    struct PutBack(Option<Snapshot>);

    impl Drop for PutBack {
        fn drop(&mut self) {
            if let Some(previous) = &self.0
                && context::Context::current().is_some()
                && stored().is_none()
            {
                previous.apply();
            }
        }
    }

    let mut previous = PutBack(Some(previous));
    let initialized = Box::pin(initialize_context(tenant)).await;
    previous.0 = None;
    initialized
}

/// Run `callback` with `tenant` current, then restore the previous tenant or the central
/// context, as `$tenant->run(fn () => ...)`.
///
/// A previous tenant that the callback ended is reloaded from the database before it is
/// initialized again, so writes made to it meanwhile are kept, when its copy names its model
/// (every copy but one built with [`CurrentTenant::new`], which is restored as it was).
///
/// ```ignore
/// let open = laravel_tenancy::run(&tenant, async || Issue::scoped().count().await).await??;
/// ```
///
/// The application's language (`laravel::lang`) is put back too: `lang::set_locale` inside the
/// callback, or in a bootstrapper or listener of `tenant`, lasts until `run` returns, and the
/// callback starts with the language of the code that called `run`. [`central`] and
/// [`run_for_multiple`] do the same, the latter for each tenant.
///
/// The whole context changes tenant, so don't call it while other work of the same request, command or
/// job is running: two callbacks in a `join!`, a background task, a stream's producer, or the lazy and
/// deferred props of an Inertia page, which are computed together. That work would read this tenant's
/// rows. Compute the value before, or name the tenant with
/// [`for_tenant`](crate::BelongsToTenant::for_tenant).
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
    run_as(crate::models::stamped(tenant)?, callback).await
}

/// Restore the previous context whatever the outcome, then return the outcome (or the restore
/// error when the outcome succeeded).
async fn finish<T>(
    guard: Restore,
    language: Language,
    outcome: laravel::Result<T>,
) -> laravel::Result<T> {
    let restored = restore(guard, &language).await;
    let output = outcome?;
    restored?;
    Ok(output)
}

/// [`run`] for a tenant as the context stores it, as the model the copy names
/// ([`CurrentTenant::model`]; see [`initialize_current`] for a copy of no known model).
///
/// # Errors
/// See [`run`].
pub async fn run_current<F, Fut>(tenant: CurrentTenant, callback: F) -> laravel::Result<Fut::Output>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    run_as(tenant, callback).await
}

async fn run_as<F, Fut>(tenant: CurrentTenant, callback: F) -> laravel::Result<Fut::Output>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let mut language = Language::hold();
    let _own = OwnValues::hold();
    let guard = Restore::new();
    let outcome = match Box::pin(initialize_in(tenant, Some(&mut language))).await {
        Ok(()) => {
            hold_fallback();
            Ok(Box::pin(scoped(callback())).await)
        }
        Err(error) => Err(error),
    };
    finish(guard, language, outcome).await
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
    let mut language = Language::hold();
    let _own = OwnValues::hold();
    let guard = Restore::new();
    let mut outcome = Ok(());
    for tenant in tenants {
        let initialized = match crate::models::stamped(&tenant) {
            Ok(current) => Box::pin(initialize_in(current, Some(&mut language))).await,
            Err(error) => Err(error.into()),
        };
        if let Err(error) = initialized {
            outcome = Err(error);
            break;
        }
        hold_fallback();
        if let Err(error) = Box::pin(scoped(callback(tenant))).await {
            outcome = Err(error);
            break;
        }
    }
    finish(guard, language, outcome).await
}

/// Run `callback` in the central context, then restore the current tenant, as
/// `tenancy()->central(fn () => ...)`. Queries of [`BelongsToTenant`](crate::BelongsToTenant)
/// models are not scoped inside it, and jobs dispatched inside it carry no tenant.
/// The tenant is reloaded from the database before it is initialized again, so writes made to it
/// inside the callback are kept (see [`run`] for when).
///
/// As [`run`], it changes the whole context: don't call it while other work of the same request is
/// running, such as the other lazy props of an Inertia page. That work would read every tenant's
/// rows. Use a model's [`central`](crate::BelongsToTenant::central) query or
/// [`on_central`](crate::database::on_central) there.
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
    let mut language = Language::hold();
    let _own = OwnValues::hold();
    let guard = Restore::new();
    take_over();
    let _jobs = CentralJobs::hold();
    let ended = Box::pin(end_context()).await;
    language.start();
    let outcome = match ended {
        Ok(()) => {
            leave_process_tenant();
            // A central context has no block tenant to fall back to, and jobs dispatched here
            // copy the hidden context: drop the enclosing block's (restored by the guard).
            context::forget_hidden(FALLBACK);
            Ok(Box::pin(scoped(callback())).await)
        }
        Err(error) => Err(error),
    };
    finish(guard, language, outcome).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use laravel::{Application, event::Event};
    use std::any::TypeId;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static INITIALIZED: AtomicUsize = AtomicUsize::new(0);

    /// A type path two model types share.
    const AMBIGUOUS: &str = "tests::AmbiguousModel";

    #[tokio::test]
    async fn identity_reads_match_the_hidden_tenant_even_when_the_log_key_changes() {
        let app = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .create();
        app.scope(async || {
            for value in [
                serde_json::json!({"id":"acme","attributes":{"nested":[1,2,3]},"model":"app::Tenant"}),
                serde_json::json!({"id":"legacy","attributes":null}),
                serde_json::json!({"id":"incomplete"}),
                serde_json::json!({"id":"bad","attributes":{},"model":1}),
                Value::Null,
            ] {
                context::add_hidden(TENANT, value);
                context::add(LOGGED_TENANT_ID, "another");
                let tenant = current();
                let id = tenant.as_ref().map(|t| t.id.clone());
                assert_eq!(tenant_id(), id);
                assert_eq!(job_tenant_id(), id);
                assert_eq!(initialized(), tenant.is_some());
                assert_eq!(current_model().as_deref(), tenant.as_ref().and_then(CurrentTenant::model));
            }
        }).await;
    }

    #[laravel::test]
    async fn the_same_copy_under_a_shared_type_path_is_unchanged() -> laravel::Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let app = Application::configure()
            .for_testing(directory.path())
            .with_env("APP_URL", "http://support.test")
            .with_env("DB_CONNECTION", "sqlite")
            .with_env(
                "DATABASE_URL",
                format!(
                    "sqlite://{}?mode=rwc",
                    directory.path().join("app.sqlite").display()
                ),
            )
            .with_providers(|providers| {
                providers.add(crate::service_provider());
            })
            .with_config(|config, _| {
                config.set(TenancyConfig::default().central_domains(["support.test"]));
            })
            .with_events(|events, _| {
                events.listen(|_event: Event<TenancyInitialized>| async move {
                    INITIALIZED.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                });
            })
            .create();
        crate::models::register_under(AMBIGUOUS, TypeId::of::<u8>());
        crate::models::register_under(AMBIGUOUS, TypeId::of::<u16>());

        app.scope(async || {
            let copy = CurrentTenant::new(
                laravel::str::uuid7().to_string(),
                serde_json::json!({ "name": "Acme" }),
            )
            .labelled(AMBIGUOUS);
            initialize_context(copy.clone()).await?;
            initialize_context(copy.clone()).await?;
            assert_eq!(INITIALIZED.load(Ordering::SeqCst), 1, "initialized again");

            // A `run` for the same copy restores nothing on exit.
            let guard = Restore::new();
            initialize_context(copy.clone()).await?;
            restore(guard, &Language::hold()).await?;
            assert_eq!(INITIALIZED.load(Ordering::SeqCst), 1, "restored again");

            // The other model's row isn't copied into the context.
            let other = CurrentTenant::new(copy.id.clone(), serde_json::json!({ "name": "Other" }))
                .labelled(AMBIGUOUS);
            refresh_current(other.id.clone(), AMBIGUOUS).await?;
            assert_eq!(current(), Some(copy.clone()));

            initialize_context(other.clone()).await?;
            assert_eq!(
                INITIALIZED.load(Ordering::SeqCst),
                2,
                "a different copy is kept"
            );
            assert_eq!(current(), Some(other));
            Ok(())
        })
        .await
    }
}
