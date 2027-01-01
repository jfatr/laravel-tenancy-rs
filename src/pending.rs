//! Pending tenants: tenants created ahead of time (with their databases) and handed out on
//! signup, as stancl/tenancy's `HasPending`.

use crate::{
    CurrentTenant, HasPending, Tenant, TenantId, TenantModel, database::on_central,
    events::tenant_event,
};
use laravel::{
    db::{AfterCommitError, Json, Values},
    model::{create, update},
    time::Timestamp,
};
use serde_json::Value;

tenant_event!(
    /// A pending tenant was created.
    PendingTenantCreated
);
tenant_event!(
    /// A pending tenant is about to be pulled from the pool.
    PullingPendingTenant
);
tenant_event!(
    /// A pending tenant was pulled from the pool and is now a regular tenant.
    PendingTenantPulled
);

/// Take the oldest pending tenant and mark it as not pending, safely under concurrency
/// (`pullPendingFromPool`). `None` when the pool is empty.
///
/// # Errors
/// Returns database and listener errors.
pub async fn pull_pending<T: HasPending>() -> laravel::Result<Option<CurrentTenant>> {
    pull_pending_with::<T, _>(async |_: &mut T| Ok(())).await
}

/// [`pull_pending`] that also applies the caller's attributes, as `pullPending($attributes)`.
///
/// As v4, inside one transaction on the central connection: the candidate is claimed with a
/// conditional update of `pending_since` only (another worker that claimed it first makes this
/// one take the next candidate, never the lost one again), then re-read — so changes of [`PullingPendingTenant`]
/// listeners are kept — and `apply` updates it through the model's own update, which
/// dispatches `Updated<T>` (and so the tenancy `TenantUpdated` handling) once the transaction
/// commits. [`PendingTenantPulled`] is dispatched afterwards with the updated tenant.
///
/// # Errors
/// Returns database, `apply` and listener errors.
pub async fn pull_pending_with<T, F>(apply: F) -> laravel::Result<Option<CurrentTenant>>
where
    T: HasPending,
    F: AsyncFn(&mut T) -> laravel::Result<()>,
{
    // The candidates another worker claimed first. A read may keep returning them as pending: in a
    // caller's transaction whose snapshot is older than the claim (MySQL's REPEATABLE READ).
    let mut lost: Vec<TenantId> = Vec::new();
    loop {
        // On the writer: a lagging replica would return tenants that already left the pool.
        let mut candidates = T::only_pending().use_write_connection();
        if !lost.is_empty() {
            candidates = candidates.filter(T::META.key.is_not_in(lost.clone()));
        }
        let Some(candidate) = candidates.order_by(T::PENDING_SINCE).first().await? else {
            return Ok(None);
        };
        let id = candidate.tenant_key();
        PullingPendingTenant {
            tenant: candidate.to_current()?,
        }
        .dispatch()
        .await?;
        let central = laravel::db::connection(&crate::database::central_connection_name())?;
        let claim = id.clone();
        let mut committed: Option<T> = None;
        let outcome = central
            .transaction(async |_| {
                let claimed = T::only_pending()
                    .filter(T::META.key.eq(claim.clone()))
                    .update_values(Values::new().set(T::PENDING_SINCE.name(), None::<Timestamp>))
                    .await?;
                if claimed == 0 {
                    return Ok(None);
                }
                let Some(mut tenant) = T::find_tenant(claim).await? else {
                    return Ok(None);
                };
                apply(&mut tenant).await?;
                committed = Some(tenant.clone());
                Ok(Some(tenant))
            })
            .await;
        let pulled = match outcome {
            Ok(pulled) => pulled,
            // The claim and the attributes are committed; only an after-commit listener failed.
            // The tenant left the pool, so hand it out and report the listener's error.
            // The model this transaction wrote is handed out as is: no re-read, which a lagging
            // or unavailable read replica could answer.
            Err(error) if error.downcast_ref::<AfterCommitError>().is_some() => {
                let Some(tenant) = committed else {
                    return Err(error);
                };
                laravel::report(error);
                Some(tenant)
            }
            Err(error) => return Err(error),
        };
        let Some(tenant) = pulled else {
            // Another worker pulled it first.
            lost.push(id);
            continue;
        };
        let tenant = tenant.to_current()?;
        PendingTenantPulled {
            tenant: tenant.clone(),
        }
        .dispatch()
        .await?;
        return Ok(Some(tenant));
    }
}

/// Delete pending tenants (`tenants:pending-clear`), optionally only those pending since before
/// `older_than`. Model events fire for each, so database pipelines delete their databases.
///
/// # Errors
/// Returns database errors.
pub async fn clear_pending<T: HasPending>(older_than: Option<Timestamp>) -> laravel::Result<usize> {
    let mut query = T::only_pending();
    if let Some(older_than) = older_than {
        query = query.filter(T::PENDING_SINCE.lt(Some(older_than)));
    }
    let tenants = query.get().await?;
    let mut count = 0;
    for tenant in tenants {
        let current = tenant.to_current()?;
        // Only a tenant that is still pending is deleted: one pulled meanwhile is kept.
        // In a transaction, which laravel-rust never retries: outside one, a delete whose reply
        // was lost runs again and finds no row, and the tenant's database would be left behind
        // without an error.
        let id = current.id.clone();
        let deleted = laravel::db::connection(&crate::database::central_connection_name())?
            .transaction(async |_| T::only_pending().filter(T::META.key.eq(id)).delete().await)
            .await?;
        if deleted == 1 {
            count += 1;
            crate::lifecycle::tenant_deleted(current).await?;
        }
    }
    Ok(count)
}

impl Tenant {
    /// Create a pending tenant (`Tenant::createPending()`).
    ///
    /// # Errors
    /// Returns database and listener errors.
    pub async fn create_pending(data: Value) -> laravel::Result<Self> {
        let pending_since = Some(laravel::now().timestamp());
        let tenant = on_central(async move {
            create!(Tenant {
                data: Json(data),
                pending_since
            })
            .await
        })
        .await?;
        PendingTenantCreated {
            tenant: tenant.to_current()?,
        }
        .dispatch()
        .await?;
        Ok(tenant)
    }

    /// Pull a pending tenant, or create a regular one when the pool is empty
    /// (`Tenant::pullPending()`).
    ///
    /// # Errors
    /// Returns database and listener errors.
    pub async fn pull_pending_or_create(data: Value) -> laravel::Result<Self> {
        let extra = data.clone();
        let merge = async |tenant: &mut Self| {
            let mut merged = match &tenant.data.0 {
                Value::Object(map) => map.clone(),
                _ => serde_json::Map::new(),
            };
            if let Value::Object(extra) = &extra {
                merged.extend(extra.clone());
            }
            let data = Json(Value::Object(merged));
            update!(tenant { data }).await
        };
        if let Some(pulled) = pull_pending_with::<Self, _>(merge).await? {
            return Ok(pulled.to_model()?);
        }
        on_central(async move {
            create!(Tenant {
                data: Json(data),
                pending_since: None::<Timestamp>
            })
            .await
        })
        .await
    }

    /// Create pending tenants until `count` are pending (`tenants:pending-create`). Returns how
    /// many were created.
    ///
    /// # Errors
    /// Returns database and listener errors.
    pub async fn fill_pending_pool(count: usize) -> laravel::Result<usize> {
        let pending = usize::try_from(<Self as HasPending>::only_pending().count().await?)
            .unwrap_or(usize::MAX);
        let missing = count.saturating_sub(pending);
        for _ in 0..missing {
            Self::create_pending(Value::Object(serde_json::Map::new())).await?;
        }
        Ok(missing)
    }
}
