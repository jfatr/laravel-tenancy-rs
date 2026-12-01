use crate::TenantId;
use laravel::{
    db::{Builder, Json},
    model::{Model, model},
    time::Timestamp,
};
use serde::{Deserialize, de::DeserializeOwned};

/// A model whose rows are tenants, the equivalent of stancl/tenancy's `Tenant` contract.
///
/// The crate ships [`Tenant`], but an application may use its own model, such as a `Customer`,
/// as long as its key is a UUID and it derives `Deserialize` (the current tenant is kept in the
/// request's or job's context as JSON):
///
/// ```ignore
/// #[model(table = "customers")]
/// #[derive(Deserialize)]
/// pub struct Customer { pub id: Uuid, pub name: String }
///
/// impl TenantModel for Customer {
///     fn query() -> Builder<Self> { Self::query() }
/// }
/// ```
pub trait TenantModel: Model<Key = TenantId> + DeserializeOwned + serde::Serialize {
    /// A query of every tenant. Implement it as `Self::query()`.
    fn query() -> Builder<Self>;

    /// The tenant's key, the value stored in `tenant_id` columns.
    fn tenant_key(&self) -> TenantId {
        *Self::META.key.get(self)
    }

    /// Find a tenant by key.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    fn find_tenant(id: TenantId) -> impl Future<Output = laravel::Result<Option<Self>>> + Send {
        async move {
            <Self as TenantModel>::query()
                .filter(Self::META.key.eq(id))
                .first()
                .await
        }
    }
}

/// The default tenant model, a UUID with arbitrary JSON `data`, as in stancl/tenancy.
#[model(table = "tenants")]
#[derive(Deserialize)]
pub struct Tenant {
    /// UUID v7 generated on create.
    pub id: TenantId,
    /// Application attributes without a column of their own.
    pub data: Json<serde_json::Value>,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update time.
    pub updated_at: Timestamp,
}

impl TenantModel for Tenant {
    fn query() -> Builder<Self> {
        Self::query()
    }
}

/// A domain or subdomain that identifies a tenant, as stancl/tenancy's `Domain` model.
///
/// Full domains (`acme.com`) are matched by domain identification; bare subdomains (`acme`)
/// by subdomain identification.
#[model(table = "domains")]
#[derive(Deserialize)]
pub struct Domain {
    /// Auto-incrementing key.
    pub id: i64,
    /// Lowercase host or subdomain, unique across tenants.
    pub domain: String,
    /// The owning tenant.
    pub tenant_id: TenantId,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update time.
    pub updated_at: Timestamp,
}

impl Domain {
    /// Load the domain's tenant.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    pub async fn tenant<T: TenantModel>(&self) -> laravel::Result<Option<T>> {
        T::find_tenant(self.tenant_id).await
    }

    /// Find the domain row for a host or subdomain, ignoring letter case.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    pub async fn find_by_domain(domain: &str) -> laravel::Result<Option<Self>> {
        Self::query()
            .filter(Self::domain.eq(domain.to_ascii_lowercase()))
            .first()
            .await
    }
}
