//! Single-database tenancy: models that belong to a tenant through a `tenant_id` column,
//! as stancl/tenancy's `BelongsToTenant` trait and `TenantScope`.

use crate::{Error, TenantId, tenant_id};
use laravel::{
    db::Builder,
    model::{Changes, Column, Draft, Model},
};

/// A model whose rows belong to one tenant.
///
/// Laravel for Rust has no global scopes, so the scope is explicit: read tenant-owned models
/// through [`scoped`](Self::scoped) (or [`strict`](Self::strict)) instead of the model's own
/// `query()`, and use [`central`](Self::central) to opt out on purpose. The
/// [`belongs_to_tenant!`](crate::belongs_to_tenant) macro implements this trait and the `creating`
/// hook that fills `tenant_id`.
pub trait BelongsToTenant: Model {
    /// The column holding the owning tenant's key, usually `tenant_id`.
    const TENANT: Column<Self, TenantId>;

    /// The model's unscoped query. Implement it as `Self::query()`.
    fn unscoped() -> Builder<Self>;

    /// The rows of the current tenant, or every row in the central context, exactly as
    /// stancl/tenancy's `TenantScope` (which applies only while tenancy is initialized).
    ///
    /// # Panics
    /// Panics outside the application.
    fn scoped() -> Builder<Self> {
        match tenant_id() {
            Some(tenant) => Self::for_tenant(tenant),
            None => Self::unscoped(),
        }
    }

    /// The rows of the current tenant, failing in the central context instead of reading every
    /// tenant's rows.
    ///
    /// # Errors
    /// Returns [`Error::NotInitialized`] when no tenant is current.
    ///
    /// # Panics
    /// Panics outside the application.
    fn strict() -> laravel::Result<Builder<Self>> {
        let tenant = tenant_id().ok_or(Error::NotInitialized)?;
        Ok(Self::for_tenant(tenant))
    }

    /// The rows of one tenant, whatever tenant is current.
    fn for_tenant(tenant: TenantId) -> Builder<Self> {
        Self::unscoped().filter(Self::TENANT.eq(tenant))
    }

    /// Every tenant's rows, as `Model::withoutTenancy()` / `withoutGlobalScope(TenantScope)`.
    fn central() -> Builder<Self> {
        Self::unscoped()
    }
}

/// Fill the tenant column of a create from the current tenant, unless the create sets it.
/// Call it from [`Hooks::creating`](laravel::model::Hooks::creating) when the model has hooks of
/// its own; [`belongs_to_tenant!`](crate::belongs_to_tenant) calls it for you.
///
/// In the central context the column is left as the create set it, as in stancl/tenancy.
///
/// # Panics
/// Panics outside the application.
pub fn fill_tenant<M: BelongsToTenant>(draft: &mut Draft<M>) {
    if draft.get(M::TENANT).is_none()
        && let Some(tenant) = tenant_id()
    {
        draft.set(M::TENANT, tenant);
    }
}

/// Refuse to move a model to another tenant while tenancy is initialized. Call it from
/// [`Hooks::updating`](laravel::model::Hooks::updating); [`belongs_to_tenant!`](crate::belongs_to_tenant)
/// calls it for you. Central code may still reassign rows.
///
/// # Errors
/// Returns [`Error::TenantChanged`] when the update changes the tenant column.
///
/// # Panics
/// Panics outside the application.
pub fn guard_tenant_change<M: BelongsToTenant>(changes: &Changes<M>) -> laravel::Result<()> {
    if changes.has(M::TENANT) && tenant_id().is_some() {
        return Err(Error::TenantChanged(M::META.name).into());
    }
    Ok(())
}

/// Make a `#[model(hooks)]` model belong to a tenant: implements [`BelongsToTenant`] and
/// [`Hooks`](laravel::model::Hooks) with a `creating` hook that fills the tenant column and an
/// `updating` hook that keeps tenant code from changing it.
///
/// ```ignore
/// #[model(hooks)]
/// pub struct Issue { pub id: i64, pub tenant_id: String, pub title: String }
///
/// laravel_tenancy::belongs_to_tenant!(Issue, tenant_id);
/// ```
///
/// A model with hooks of its own implements [`BelongsToTenant`] by hand and calls
/// [`fill_tenant`] and [`guard_tenant_change`] from its hooks.
#[macro_export]
macro_rules! belongs_to_tenant {
    ($model:ty, $column:ident) => {
        impl $crate::BelongsToTenant for $model {
            const TENANT: $crate::__private::Column<Self, $crate::TenantId> = <$model>::$column;

            fn unscoped() -> $crate::__private::Builder<Self> {
                <$model>::query()
            }
        }

        impl $crate::__private::Hooks for $model {
            fn creating(
                draft: &mut $crate::__private::Draft<Self>,
            ) -> impl ::core::future::Future<Output = $crate::__private::Result<()>> + Send {
                $crate::fill_tenant(draft);
                ::core::future::ready(Ok(()))
            }

            fn updating(
                &mut self,
                changes: &$crate::__private::Changes<Self>,
            ) -> impl ::core::future::Future<Output = $crate::__private::Result<()>> + Send {
                ::core::future::ready($crate::guard_tenant_change(changes))
            }
        }
    };
}

/// A model that belongs to a tenant through a parent model, as stancl/tenancy's
/// `BelongsToPrimaryModel` and `ParentModelScope`: a `Comment` of a tenant's `Post`.
///
/// [`scoped`](Self::scoped) keeps rows whose parent is visible to the current tenant.
pub trait BelongsToPrimaryModel: Model {
    /// The parent model, which belongs to a tenant.
    type Parent: BelongsToTenant;

    /// The column referencing the parent's key.
    const PARENT: Column<Self, <Self::Parent as Model>::Key>;

    /// The model's unscoped query. Implement it as `Self::query()`.
    fn unscoped() -> Builder<Self>;

    /// Rows whose parent belongs to the current tenant; every row in the central context.
    ///
    /// # Panics
    /// Panics outside the application.
    fn scoped() -> Builder<Self> {
        match tenant_id() {
            Some(tenant) => Self::for_tenant(tenant),
            None => Self::unscoped(),
        }
    }

    /// Rows of the current tenant, failing in the central context.
    ///
    /// # Errors
    /// Returns [`Error::NotInitialized`] when no tenant is current.
    fn strict() -> laravel::Result<Builder<Self>> {
        let tenant = tenant_id().ok_or(Error::NotInitialized)?;
        Ok(Self::for_tenant(tenant))
    }

    /// Rows whose parent belongs to `tenant`.
    fn for_tenant(tenant: TenantId) -> Builder<Self> {
        let parents = <Self::Parent as BelongsToTenant>::for_tenant(tenant)
            .select_column(<Self::Parent as Model>::META.key);
        Self::unscoped().filter(Self::PARENT.is_in(parents))
    }

    /// Every row (`withoutParentModel`).
    fn central() -> Builder<Self> {
        Self::unscoped()
    }
}

/// Implement [`BelongsToPrimaryModel`] for `$model`, whose `$column` references `$parent`.
///
/// ```ignore
/// laravel_tenancy::belongs_to_primary_model!(Comment, post_id, Post);
/// ```
#[macro_export]
macro_rules! belongs_to_primary_model {
    ($model:ty, $column:ident, $parent:ty) => {
        impl $crate::BelongsToPrimaryModel for $model {
            type Parent = $parent;
            const PARENT: $crate::__private::Column<
                Self,
                <$parent as $crate::__private::Model>::Key,
            > = <$model>::$column;

            fn unscoped() -> $crate::__private::Builder<Self> {
                <$model>::query()
            }
        }
    };
}

/// Whether no row of the current tenant has `value` in `column` — the scoped `unique` rule of
/// `HasScopedValidationRules`. In the central context every tenant's rows count.
///
/// # Errors
/// Returns database errors.
pub async fn scoped_unique<M, T>(column: Column<M, T>, value: T) -> laravel::Result<bool>
where
    M: BelongsToTenant,
    T: laravel::model::ComparableTo<T> + Send + Sync + 'static,
{
    Ok(M::scoped().filter(column.eq(value)).count().await? == 0)
}

/// Whether a row of the current tenant has `value` in `column` — the scoped `exists` rule.
///
/// # Errors
/// Returns database errors.
pub async fn scoped_exists<M, T>(column: Column<M, T>, value: T) -> laravel::Result<bool>
where
    M: BelongsToTenant,
    T: laravel::model::ComparableTo<T> + Send + Sync + 'static,
{
    Ok(M::scoped().filter(column.eq(value)).count().await? > 0)
}
