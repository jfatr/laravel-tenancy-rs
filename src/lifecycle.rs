//! Tenant and domain lifecycle events and job pipelines, as stancl/tenancy's model events
//! (`TenantCreated`, `DomainDeleted`, …) and the `JobPipeline`s of its `TenancyServiceProvider`.
//!
//! laravel-rust dispatches `Created<M>`, `Updated<M>` and `Deleted<M>` after single-model writes;
//! [`TenancyServiceProvider`](crate::TenancyServiceProvider) listens to them for the tenant model
//! and [`Domain`] and calls the functions of this module. The framework has no
//! `creating`/`saving`/`deleting` model events, so v4's `CreatingTenant`, `SavingTenant`,
//! `DeletingTenant` (and their domain twins) don't exist; [`TenantDeleted`]'s pipeline runs
//! `DeleteDomains` before `DeleteDatabase` instead.

use crate::{
    BoxFuture, CurrentTenant, Domain, TenancyConfig, TenantId, TenantModelHandle,
    events::tenant_event, identification,
};
use laravel::queue::{Queueable, job};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

tenant_event!(
    /// A tenant was created (`TenantCreated`).
    TenantCreated
);
tenant_event!(
    /// A tenant was updated (`TenantUpdated`).
    TenantUpdated
);
tenant_event!(
    /// A tenant was deleted (`TenantDeleted`).
    TenantDeleted
);

/// A domain was created, updated or deleted (`DomainCreated`, `DomainUpdated`, `DomainDeleted`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct DomainChanged {
    /// The domain.
    pub domain: String,
    /// The domain's tenant.
    pub tenant_id: TenantId,
    /// What happened.
    pub change: DomainChange,
}

/// What happened to a domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DomainChange {
    /// `DomainCreated`.
    Created,
    /// `DomainUpdated`.
    Updated,
    /// `DomainDeleted`.
    Deleted,
}

/// One step of a tenant pipeline, as v4's pipeline jobs. New steps may be added.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum PipelineStep {
    /// `Jobs\CreateDatabase`.
    CreateDatabase,
    /// `Jobs\MigrateDatabase`.
    MigrateDatabase,
    /// `Jobs\SeedDatabase`.
    SeedDatabase,
    /// `Jobs\DeleteDatabase`.
    DeleteDatabase,
    /// `Jobs\DeleteDomains`.
    DeleteDomains,
    /// `Listeners\CreateTenantStorage`.
    CreateStorage,
    /// `Jobs\DeleteTenantStorage`.
    DeleteStorage,
    /// Delete the tenant's [log files](crate::logs). The process running the pipeline needs the
    /// `TenantLogs` layer, or the step fails.
    DeleteLogs,
    /// A step registered with [`Pipelines::step`].
    Custom(String),
}

/// A custom pipeline step.
pub type CustomStep =
    Arc<dyn Fn(CurrentTenant) -> BoxFuture<'static, laravel::Result<()>> + Send + Sync>;

/// What runs when tenants are created and deleted.
#[derive(Clone, Default)]
pub struct Pipelines {
    /// Steps after a tenant is created.
    pub created: Vec<PipelineStep>,
    /// Steps after a tenant is deleted.
    pub deleted: Vec<PipelineStep>,
    /// Run pipelines as a queued job instead of in the writing request (`shouldBeQueued`).
    pub queued: bool,
    /// Custom steps by name.
    pub custom: BTreeMap<String, CustomStep>,
}

impl std::fmt::Debug for Pipelines {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pipelines")
            .field("created", &self.created)
            .field("deleted", &self.deleted)
            .field("queued", &self.queued)
            .field("custom", &self.custom.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Pipelines {
    /// The multi-database pipelines of v4's service provider stub: create and migrate the
    /// database on creation; delete domains and the database on deletion.
    #[must_use]
    pub fn multi_database() -> Self {
        Self {
            created: vec![PipelineStep::CreateDatabase, PipelineStep::MigrateDatabase],
            deleted: vec![PipelineStep::DeleteDomains, PipelineStep::DeleteDatabase],
            ..Self::default()
        }
    }

    /// Queue the pipelines.
    #[must_use]
    pub const fn queued(mut self) -> Self {
        self.queued = true;
        self
    }

    /// Register a custom step under `name`, usable as `PipelineStep::Custom(name)`.
    #[must_use]
    pub fn step<F, Fut>(mut self, name: impl Into<String>, step: F) -> Self
    where
        F: Fn(CurrentTenant) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        self.custom
            .insert(name.into(), Arc::new(move |tenant| Box::pin(step(tenant))));
        self
    }
}

/// Run pipeline steps for a tenant, in order.
///
/// # Errors
/// Returns the first failing step's error; later steps don't run.
pub async fn run_pipeline(tenant: &CurrentTenant, steps: &[PipelineStep]) -> laravel::Result<()> {
    for step in steps {
        match step {
            PipelineStep::CreateDatabase => {
                // A tenant that opted out of database creation stops the pipeline, as a v4 job
                // returning false stops its JobPipeline. Read again, so a retried job keeps the
                // credentials its first attempt stored.
                let tenant = refreshed(tenant).await?;
                if !Box::pin(crate::database::create_database(&tenant)).await? {
                    return Ok(());
                }
            }
            PipelineStep::MigrateDatabase => {
                let tenant = refreshed(tenant).await?;
                Box::pin(crate::database::migrate_database(&tenant)).await?;
            }
            PipelineStep::SeedDatabase => {
                let tenant = refreshed(tenant).await?;
                Box::pin(crate::database::seed_database(&tenant)).await?;
            }
            PipelineStep::DeleteDatabase => {
                Box::pin(crate::database::delete_database(tenant)).await?;
            }
            PipelineStep::DeleteDomains => {
                let domains = Domain::central_query()
                    .filter(Domain::tenant_id.eq(tenant.id.clone()))
                    .get()
                    .await?;
                for domain in domains {
                    // A query delete fires no model events, so the change is reported once here.
                    Domain::central_query()
                        .filter(Domain::id.eq(domain.id))
                        .delete()
                        .await?;
                    Box::pin(domain_changed(
                        domain.domain,
                        tenant.id.clone(),
                        DomainChange::Deleted,
                    ))
                    .await?;
                }
            }
            PipelineStep::CreateStorage => crate::filesystem::create_tenant_storage(tenant)?,
            // Both wait for the log writer threads and the filesystem, off the async threads.
            PipelineStep::DeleteStorage => {
                let tenant = tenant.clone();
                laravel::task::spawn_blocking(move || {
                    crate::filesystem::delete_tenant_storage(&tenant)
                })
                .await??;
            }
            PipelineStep::DeleteLogs => {
                let id = tenant.id.clone();
                laravel::task::spawn_blocking(move || crate::logs::delete_tenant_logs(&id))
                    .await??;
            }
            PipelineStep::Custom(name) => {
                let step = TenancyConfig::current()
                    .pipelines
                    .custom
                    .get(name)
                    .cloned()
                    .ok_or(crate::Error::Unsupported("unknown custom pipeline step"))?;
                step(tenant.clone()).await?;
            }
        }
    }
    Ok(())
}

/// The tenant as the central writer stores it now, so later steps see the database name and
/// credentials `CreateDatabase` wrote even when a read replica lags behind. It is read through the
/// model its copy names, whose key the configured model's tenants may share, and kept as it is when
/// that model isn't known in this process.
pub(crate) async fn refreshed(tenant: &CurrentTenant) -> laravel::Result<CurrentTenant> {
    let stored = match TenantModelHandle::storing(tenant) {
        Some(model) => model.find_fresh(tenant.id.clone()).await?,
        None => None,
    };
    Ok(stored.unwrap_or_else(|| tenant.clone()))
}

/// Runs a tenant pipeline on the queue.
#[derive(Queueable)]
pub struct RunTenantPipeline {
    /// The tenant, as it was when the pipeline was dispatched.
    pub tenant: CurrentTenant,
    /// The steps to run.
    pub steps: Vec<PipelineStep>,
}

#[job]
impl RunTenantPipeline {
    async fn handle(self) -> laravel::Result<()> {
        run_pipeline(&self.tenant, &self.steps).await
    }
}

async fn dispatch_pipeline(tenant: CurrentTenant, steps: Vec<PipelineStep>) -> laravel::Result<()> {
    if steps.is_empty() {
        return Ok(());
    }
    if TenancyConfig::current().pipelines.queued {
        // Queue centrally: the job reloads nothing from the tenant's context.
        crate::central(async || RunTenantPipeline { tenant, steps }.dispatch().await).await??;
        Ok(())
    } else {
        Box::pin(run_pipeline(&tenant, &steps)).await
    }
}

/// Handle a created tenant: dispatch [`TenantCreated`] and run the `created` pipeline.
///
/// # Errors
/// Returns listener and pipeline errors.
pub async fn tenant_created(tenant: CurrentTenant) -> laravel::Result<()> {
    TenantCreated {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let steps = TenancyConfig::current().pipelines.created;
    dispatch_pipeline(tenant, steps).await
}

/// Handle an updated tenant: forget cached identifications and dispatch [`TenantUpdated`].
///
/// # Errors
/// Returns cache and listener errors.
pub async fn tenant_updated(tenant: CurrentTenant) -> laravel::Result<()> {
    identification::invalidate_tenant(&tenant.id).await?;
    TenantUpdated { tenant }.dispatch().await
}

/// Handle a deleted tenant: forget cached identifications, dispatch [`TenantDeleted`] and run
/// the `deleted` pipeline.
///
/// # Errors
/// Returns cache, listener and pipeline errors.
pub async fn tenant_deleted(tenant: CurrentTenant) -> laravel::Result<()> {
    identification::invalidate_tenant(&tenant.id).await?;
    TenantDeleted {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let steps = TenancyConfig::current().pipelines.deleted;
    dispatch_pipeline(tenant, steps).await
}

/// Handle a domain change: forget cached identifications for it and dispatch [`DomainChanged`].
///
/// # Errors
/// Returns cache and listener errors.
pub async fn domain_changed(
    domain: String,
    tenant_id: TenantId,
    change: DomainChange,
) -> laravel::Result<()> {
    identification::invalidate_domain(&domain).await?;
    identification::invalidate_tenant(&tenant_id).await?;
    DomainChanged {
        domain,
        tenant_id,
        change,
    }
    .dispatch()
    .await
}
