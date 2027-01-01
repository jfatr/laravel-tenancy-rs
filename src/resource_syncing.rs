//! Resource syncing between the central database and tenant databases, as stancl/tenancy's
//! `ResourceSyncing`: a central resource (a `SyncMaster`, such as a central user) is copied into
//! the databases of the tenants it is attached to (`Syncable` resources, such as tenant users),
//! and changes flow both ways, matched by a global id.
//!
//! The application says how to copy attributes ([`Syncable::from_central`],
//! [`Syncable::apply_from_central`], [`Syncable::apply_to_central`]); this module keeps the
//! `tenant_resources` pivot, switches to each tenant's context, dispatches the events and mutes
//! model events while writing copies, so listeners that call it don't loop.

use crate::{CurrentTenant, TenancyConfig, TenantId, database::on_central};
use laravel::{
    db::{self, Builder},
    model::{Column, Model, without_events},
};

/// The pivot table attaching central resources to tenants.
pub const PIVOT_TABLE: &str = "tenant_resources";

/// Create the `tenant_resources` pivot table. Call it from a central migration.
///
/// # Errors
/// Returns database errors.
pub async fn migrate(tx: &mut db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create(PIVOT_TABLE, |table| {
            table.id();
            table.string("tenant_id").index();
            table.string("global_id").index();
            table.string("resource_type");
            table.unique(["tenant_id", "global_id", "resource_type"]);
        })
        .await
}

/// A central resource whose copies live in tenant databases (`SyncMaster`).
pub trait SyncMaster: Model {
    /// The tenant-side resource.
    type Tenant: Syncable<Central = Self>;
    /// The global id column shared with the copies.
    const GLOBAL_ID: Column<Self, String>;
    /// The morph name stored in the pivot.
    const RESOURCE_TYPE: &'static str;
    /// The unscoped query. Implement it as `Self::query()`.
    fn unscoped() -> Builder<Self>;
    /// The global id.
    fn global_id(&self) -> String {
        Self::GLOBAL_ID.get(self).clone()
    }
}

/// A tenant resource synced with a central [`SyncMaster`] (`Syncable`).
pub trait Syncable: Model {
    /// The central resource.
    type Central: SyncMaster<Tenant = Self>;
    /// The global id column shared with the central resource.
    const GLOBAL_ID: Column<Self, String>;
    /// The query of this tenant's copies, used for every tenant-side read, update and delete:
    /// `Self::query()` with a database per tenant; `<Self as BelongsToTenant>::scoped()` with a
    /// single database, so copies of other tenants (which share the table) are never touched.
    fn tenant_query() -> Builder<Self>;
    /// Create the tenant copy of a central resource (`getCreationAttributes()`).
    fn from_central(central: &Self::Central) -> impl Future<Output = laravel::Result<Self>> + Send;
    /// Copy the synced attributes of the central resource onto this copy and save it.
    fn apply_from_central(
        &mut self,
        central: &Self::Central,
    ) -> impl Future<Output = laravel::Result<()>> + Send;
    /// Copy this copy's synced attributes onto the central resource and save it.
    fn apply_to_central(
        &self,
        central: &mut Self::Central,
    ) -> impl Future<Output = laravel::Result<()>> + Send;
    /// Create the central resource of a copy that was created in a tenant, with the copy's global
    /// id, which needs a unique index in the central table. [`tenant_saved`] calls it in the
    /// central context, inside a transaction, and attaches the resource to the tenant. By default
    /// it returns `None`: tenants can't create central resources, and `tenant_saved` fails with
    /// `404`.
    fn create_central(
        &self,
    ) -> impl Future<Output = laravel::Result<Option<Self::Central>>> + Send {
        async { Ok(None) }
    }
    /// The global id.
    fn global_id(&self) -> String {
        Self::GLOBAL_ID.get(self).clone()
    }
}

/// A central resource was attached to a tenant (`CentralResourceAttachedToTenant`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct CentralResourceAttachedToTenant {
    /// The resource's global id.
    pub global_id: String,
    /// The resource type.
    pub resource_type: &'static str,
    /// The tenant.
    pub tenant_id: TenantId,
}

/// A central resource was detached from a tenant (`CentralResourceDetachedFromTenant`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct CentralResourceDetachedFromTenant {
    /// The resource's global id.
    pub global_id: String,
    /// The resource type.
    pub resource_type: &'static str,
    /// The tenant.
    pub tenant_id: TenantId,
}

/// A synced resource was saved and its changes propagated (`SyncedResourceSaved`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct SyncedResourceSaved {
    /// The resource's global id.
    pub global_id: String,
    /// The resource type.
    pub resource_type: &'static str,
    /// The tenant the change came from; `None` for the central database.
    pub origin: Option<TenantId>,
}

/// A copy in another tenant's database was updated (`SyncedResourceSavedInForeignDatabase`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct SyncedResourceSavedInForeignDatabase {
    /// The resource's global id.
    pub global_id: String,
    /// The resource type.
    pub resource_type: &'static str,
    /// The tenant whose copy was updated.
    pub tenant_id: TenantId,
}

/// A central resource and its copies were deleted (`SyncMasterDeleted`).
#[derive(Debug, Clone, laravel::event::Event)]
pub struct SyncMasterDeleted {
    /// The resource's global id.
    pub global_id: String,
    /// The resource type.
    pub resource_type: &'static str,
}

/// The tenants a central resource is attached to.
///
/// # Errors
/// Returns database errors.
pub async fn tenants_of<M: SyncMaster>(global_id: &str) -> laravel::Result<Vec<TenantId>> {
    let resource_type = M::RESOURCE_TYPE;
    let global_id = global_id.to_owned();
    let rows = on_central(async {
        db::query!(
            "SELECT tenant_id FROM tenant_resources WHERE global_id = {global_id} AND resource_type = {resource_type} ORDER BY tenant_id"
        )
        .use_write_connection()
        .select()
        .await
    })
    .await?;
    rows.iter()
        .map(|row| row.try_get::<TenantId>("tenant_id"))
        .collect()
}

/// Whether the resource is attached to the tenant. Asked of the writer, since it decides what the
/// tenant may change, and compared by the database, which may ignore the case of a key.
async fn attached<M: SyncMaster>(global_id: &str, tenant_id: &TenantId) -> laravel::Result<bool> {
    let resource_type = M::RESOURCE_TYPE;
    let (global_id, tenant_id) = (global_id.to_owned(), tenant_id.clone());
    let rows = db::query!(
        "SELECT id FROM tenant_resources WHERE tenant_id = {tenant_id} AND global_id = {global_id} AND resource_type = {resource_type}"
    )
    .use_write_connection()
    .select()
    .await?;
    Ok(!rows.is_empty())
}

/// The tenant as the writer stores it, so one just created isn't taken for a deleted one.
async fn tenant(id: TenantId) -> laravel::Result<Option<CurrentTenant>> {
    let model = TenancyConfig::for_app(&laravel::config()).model;
    model.find_fresh(id).await
}

/// Write `central`'s state into one tenant's copy, creating it when missing.
async fn push_to_tenant<M: SyncMaster>(central: &M, tenant: CurrentTenant) -> laravel::Result<()> {
    let global_id = central.global_id();
    crate::tenancy::run_current(tenant, async || {
        without_events(async {
            let existing = M::Tenant::tenant_query()
                .filter(M::Tenant::GLOBAL_ID.eq(global_id.clone()))
                .use_write_connection()
                .first()
                .await?;
            match existing {
                Some(mut copy) => copy.apply_from_central(central).await,
                None => M::Tenant::from_central(central).await.map(|_| ()),
            }
        })
        .await
    })
    .await?
}

/// Attach a central resource to a tenant and create its copy there.
///
/// # Errors
/// Returns database and listener errors.
pub async fn attach<M: SyncMaster>(central: &M, tenant_id: TenantId) -> laravel::Result<()> {
    let tenant = tenant(tenant_id.clone())
        .await?
        .ok_or_else(|| crate::Error::TenantCouldNotBeIdentifiedById(tenant_id.clone()))?;
    // The stored spelling of the key, which the caller's may differ from.
    let tenant_id = tenant.id.clone();
    let global_id = central.global_id();
    let resource_type = M::RESOURCE_TYPE;
    let pivot_global_id = global_id.clone();
    on_central(async {
        if !attached::<M>(&pivot_global_id, &tenant_id).await? {
            insert_pivot::<M>(&pivot_global_id, &tenant_id).await?;
        }
        Ok::<_, laravel::Error>(())
    })
    .await?;
    push_to_tenant(central, tenant).await?;
    CentralResourceAttachedToTenant {
        global_id,
        resource_type,
        tenant_id,
    }
    .dispatch()
    .await
}

/// Detach a central resource from a tenant and delete its copy there.
///
/// # Errors
/// Returns database and listener errors.
pub async fn detach<M: SyncMaster>(central: &M, tenant_id: TenantId) -> laravel::Result<()> {
    let global_id = central.global_id();
    let resource_type = M::RESOURCE_TYPE;
    let pivot_global_id = global_id.clone();
    let tenant = tenant(tenant_id.clone()).await?;
    // The pivot may hold the stored spelling of the key or, in an old row, the caller's.
    let stored_id = tenant
        .as_ref()
        .map_or_else(|| tenant_id.clone(), |tenant| tenant.id.clone());
    let event_id = stored_id.clone();
    on_central(async {
        db::query!(
            "DELETE FROM tenant_resources WHERE tenant_id IN ({tenant_id}, {stored_id}) AND global_id = {pivot_global_id} AND resource_type = {resource_type}"
        )
        .statement()
        .await
    })
    .await?;
    if let Some(tenant) = tenant {
        let copy_global_id = global_id.clone();
        crate::tenancy::run_current(tenant, async || {
            M::Tenant::tenant_query()
                .filter(M::Tenant::GLOBAL_ID.eq(copy_global_id))
                .delete()
                .await
        })
        .await??;
    }
    CentralResourceDetachedFromTenant {
        global_id,
        resource_type,
        tenant_id: event_id,
    }
    .dispatch()
    .await
}

/// Propagate a saved central resource to every attached tenant (`UpdateOrCreateSyncedResource`
/// for a `SyncMaster`). Call it after saving, for example from an `Updated<M>` listener.
///
/// # Errors
/// Returns database and listener errors.
pub async fn central_saved<M: SyncMaster>(central: &M) -> laravel::Result<()> {
    let global_id = central.global_id();
    for tenant_id in tenants_of::<M>(&global_id).await? {
        if let Some(tenant) = tenant(tenant_id.clone()).await? {
            push_to_tenant(central, tenant).await?;
            SyncedResourceSavedInForeignDatabase {
                global_id: global_id.clone(),
                resource_type: M::RESOURCE_TYPE,
                tenant_id,
            }
            .dispatch()
            .await?;
        }
    }
    SyncedResourceSaved {
        global_id,
        resource_type: M::RESOURCE_TYPE,
        origin: None,
    }
    .dispatch()
    .await
}

/// Create the central resource of `copy` and attach it to `tenant_id`, both or neither.
async fn create_attached<S: Syncable>(
    copy: &S,
    global_id: &str,
    tenant_id: &TenantId,
) -> laravel::Result<S::Central> {
    db::transaction(async |_| {
        let central = without_events(copy.create_central())
            .await?
            .ok_or_else(|| laravel::abort(404))?;
        insert_pivot::<S::Central>(global_id, tenant_id).await?;
        Ok(central)
    })
    .await
}

async fn insert_pivot<M: SyncMaster>(global_id: &str, tenant_id: &TenantId) -> laravel::Result<()> {
    let resource_type = M::RESOURCE_TYPE;
    let (global_id, tenant_id) = (global_id.to_owned(), tenant_id.clone());
    db::query!(
        "INSERT INTO tenant_resources (tenant_id, global_id, resource_type) VALUES ({tenant_id}, {global_id}, {resource_type})"
    )
    .statement()
    .await?;
    Ok(())
}

/// Propagate a saved tenant copy to the central resource and the other attached tenants. Call
/// it in the tenant's context after saving the copy. A copy with a new global id creates its
/// central resource and attaches it to the tenant, when [`Syncable::create_central`] does.
///
/// # Errors
/// Returns [`Error::NotInitialized`](crate::Error::NotInitialized) in the central context, `404`
/// when the central resource isn't [attached](attach) to this tenant or doesn't exist and isn't
/// created, and database and listener errors.
pub async fn tenant_saved<S: Syncable>(copy: &S) -> laravel::Result<()> {
    let origin = crate::tenant_id().ok_or(crate::Error::NotInitialized)?;
    let global_id = copy.global_id();
    // One central block: leaving it reloads the tenant and runs its bootstrappers again.
    let (central, tenants) = crate::central(async || {
        let central = S::Central::unscoped()
            .filter(<S::Central as SyncMaster>::GLOBAL_ID.eq(global_id.clone()))
            .use_write_connection()
            .first()
            .await?;
        // The pivot says who shares the resource: a global id alone, which a tenant may have
        // chosen, must not reach the central row and the other tenants' copies.
        let tenants = tenants_of::<S::Central>(&global_id).await?;
        match central {
            Some(mut central) if attached::<S::Central>(&global_id, &origin).await? => {
                without_events(copy.apply_to_central(&mut central)).await?;
                Ok::<_, laravel::Error>((central, tenants))
            }
            // Tenants attached to a missing resource (a soft-deleted one, for example) still hold
            // copies of it, so only an id nobody is attached to is new.
            None if tenants.is_empty() => {
                let central = create_attached(copy, &global_id, &origin).await?;
                Ok((central, tenants))
            }
            _ => Err(laravel::abort(404)),
        }
    })
    .await??;
    for tenant_id in tenants {
        if tenant_id == origin {
            continue;
        }
        // An old pivot row may spell the origin's key otherwise.
        if let Some(tenant) = tenant(tenant_id.clone())
            .await?
            .filter(|tenant| tenant.id != origin)
        {
            push_to_tenant(&central, tenant).await?;
            SyncedResourceSavedInForeignDatabase {
                global_id: global_id.clone(),
                resource_type: <S::Central as SyncMaster>::RESOURCE_TYPE,
                tenant_id,
            }
            .dispatch()
            .await?;
        }
    }
    SyncedResourceSaved {
        global_id,
        resource_type: <S::Central as SyncMaster>::RESOURCE_TYPE,
        origin: Some(origin),
    }
    .dispatch()
    .await
}

/// Delete every tenant copy of a deleted central resource and its pivot rows
/// (`DeleteResourcesInTenants`). Call it after deleting the central resource.
///
/// # Errors
/// Returns database and listener errors.
pub async fn central_deleted<M: SyncMaster>(global_id: &str) -> laravel::Result<()> {
    let resource_type = M::RESOURCE_TYPE;
    for tenant_id in tenants_of::<M>(global_id).await? {
        if let Some(tenant) = tenant(tenant_id).await? {
            let copy_global_id = global_id.to_owned();
            crate::tenancy::run_current(tenant, async || {
                without_events(
                    M::Tenant::tenant_query()
                        .filter(M::Tenant::GLOBAL_ID.eq(copy_global_id))
                        .delete(),
                )
                .await
            })
            .await??;
        }
    }
    let pivot_global_id = global_id.to_owned();
    on_central(async {
        db::query!(
            "DELETE FROM tenant_resources WHERE global_id = {pivot_global_id} AND resource_type = {resource_type}"
        )
        .statement()
        .await
    })
    .await?;
    SyncMasterDeleted {
        global_id: global_id.to_owned(),
        resource_type,
    }
    .dispatch()
    .await
}
