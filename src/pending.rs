//! Pending tenants: tenants created ahead of time (with their databases) and handed out on
//! signup, as stancl/tenancy's `HasPending`.

use crate::{
    CurrentTenant, HasPending, Tenant, TenantModel, database::on_central, events::tenant_event,
};
use laravel::{
    db::{Json, Values},
    model::create,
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
    loop {
        let Some(candidate) = T::only_pending().order_by(T::PENDING_SINCE).first().await? else {
            return Ok(None);
        };
        let current = candidate.to_current()?;
        PullingPendingTenant {
            tenant: current.clone(),
        }
        .dispatch()
        .await?;
        let pulled = T::only_pending()
            .filter(T::META.key.eq(candidate.tenant_key()))
            .update_values(Values::new().set(T::PENDING_SINCE.name(), None::<Timestamp>))
            .await?;
        if pulled == 0 {
            // Another worker pulled it first.
            continue;
        }
        let tenant = T::find_tenant(candidate.tenant_key())
            .await?
            .map(|tenant| tenant.to_current())
            .transpose()?
            .unwrap_or(current);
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
    let count = tenants.len();
    for tenant in tenants {
        let current = tenant.to_current()?;
        T::central_query()
            .filter(T::META.key.eq(current.id))
            .delete()
            .await?;
        crate::lifecycle::tenant_deleted(current).await?;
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
        if let Some(pulled) = pull_pending::<Self>().await? {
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
