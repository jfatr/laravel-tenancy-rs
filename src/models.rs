use crate::{BoxFuture, CurrentTenant, Error, TenancyConfig, TenantId};
use laravel::{
    db::{Builder, Json},
    model::{Changes, Column, Draft, Hooks, Model, model, update},
    time::Timestamp,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value};

/// A model whose rows are tenants, the equivalent of stancl/tenancy's `Tenant` contract.
///
/// The crate ships [`Tenant`], but an application may use its own model, such as a `Customer`,
/// as long as its key is a string and it derives `Deserialize` (the current tenant is kept in the
/// request's or job's context as JSON):
///
/// ```ignore
/// #[model(table = "customers")]
/// #[derive(Deserialize)]
/// pub struct Customer { pub id: String, pub name: String }
///
/// impl TenantModel for Customer {
///     fn query() -> Builder<Self> { Self::query() }
/// }
/// ```
///
/// Tenant queries always run on the central connection
/// ([`DatabaseTenancyConfig::central_connection`](crate::database::DatabaseTenancyConfig)), even
/// inside a tenant database (`CentralConnection`).
pub trait TenantModel: Model<Key = TenantId> + DeserializeOwned + serde::Serialize {
    /// A query of every tenant. Implement it as `Self::query()`.
    fn query() -> Builder<Self>;

    /// [`query`](Self::query) on the central connection.
    fn central_query() -> Builder<Self> {
        <Self as TenantModel>::query()
            .connection(TenancyConfig::current().database.central_connection_name())
    }

    /// The tenant's key, the value stored in `tenant_id` columns.
    fn tenant_key(&self) -> TenantId {
        Self::META.key.get(self).clone()
    }

    /// Find a tenant by key.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    fn find_tenant(id: TenantId) -> impl Future<Output = laravel::Result<Option<Self>>> + Send {
        async move {
            Self::central_query()
                .filter(Self::META.key.eq(id))
                .first()
                .await
        }
    }

    /// Persist internal attributes (`tenancy_db_name`, `tenancy_db_username`, …), as
    /// `setInternal()` + `save()`. [`Tenant`] stores them in its `data` column; other models
    /// must override this to use multi-database credentials or maintenance mode.
    ///
    /// # Errors
    /// [`Error::Unsupported`] by default; database errors otherwise.
    fn write_internal(
        &mut self,
        values: Map<String, Value>,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = values;
        async {
            Err(
                Error::Unsupported("write_internal is not implemented for this tenant model")
                    .into(),
            )
        }
    }

    /// The tenant as stored in the context.
    ///
    /// # Errors
    /// Returns serialization errors.
    fn to_current(&self) -> serde_json::Result<CurrentTenant> {
        Ok(CurrentTenant {
            id: self.tenant_key(),
            attributes: serde_json::to_value(self)?,
        })
    }
}

/// Tenants that may be created ahead of time and handed out later (`HasPending`).
pub trait HasPending: TenantModel {
    /// The nullable `pending_since` column.
    const PENDING_SINCE: Column<Self, Option<Timestamp>>;

    /// Tenants that aren't pending (`withoutPending`).
    fn without_pending() -> Builder<Self> {
        Self::central_query().filter(Self::PENDING_SINCE.is_null())
    }

    /// Pending tenants only (`onlyPending`).
    fn only_pending() -> Builder<Self> {
        Self::central_query().filter(!Self::PENDING_SINCE.is_null())
    }

    /// Whether this tenant is pending.
    fn pending(&self) -> bool {
        Self::PENDING_SINCE.get(self).is_some()
    }
}

/// A lookup that may find a tenant.
type Found = BoxFuture<'static, laravel::Result<Option<CurrentTenant>>>;
/// A lookup of several tenants.
type FoundAll = BoxFuture<'static, laravel::Result<Vec<CurrentTenant>>>;

/// A type-erased handle to the application's tenant model, so jobs, commands, pipelines and
/// bootstrappers work without naming it. Register it with [`TenancyConfig::model`].
#[derive(Clone, Copy)]
pub struct TenantModelHandle {
    /// The model's table.
    pub table: &'static str,
    /// The model's key column.
    pub key: &'static str,
    /// The model's name.
    pub name: &'static str,
    find: fn(TenantId) -> Found,
    find_by: fn(String, String) -> Found,
    /// Every tenant, or only the listed ones, with or without pending tenants, in key order.
    all: fn(bool, Option<Vec<TenantId>>) -> FoundAll,
    write_internal:
        fn(TenantId, Map<String, Value>) -> BoxFuture<'static, laravel::Result<CurrentTenant>>,
    pull_pending: Option<fn() -> Found>,
}

impl std::fmt::Debug for TenantModelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantModelHandle")
            .field("name", &self.name)
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl PartialEq for TenantModelHandle {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for TenantModelHandle {}

impl TenantModelHandle {
    /// The handle of `T`.
    #[must_use]
    pub fn of<T: TenantModel>() -> Self {
        Self {
            table: T::META.table,
            key: T::META.key.name(),
            name: T::META.name,
            find: |id| {
                Box::pin(async move {
                    match T::find_tenant(id).await? {
                        Some(tenant) => Ok(Some(tenant.to_current()?)),
                        None => Ok(None),
                    }
                })
            },
            find_by: |column, value| {
                Box::pin(async move {
                    let tenant = T::central_query()
                        .filter(laravel::db::col(column.as_str()).eq(value))
                        .first()
                        .await?;
                    Ok(tenant.map(|tenant| tenant.to_current()).transpose()?)
                })
            },
            all: |_include_pending, ids| {
                Box::pin(async move {
                    let mut query = T::central_query();
                    if let Some(ids) = ids {
                        query = query.filter(T::META.key.is_in(ids));
                    }
                    let tenants = query.order_by(T::META.key).get().await?;
                    Ok(tenants
                        .iter()
                        .map(TenantModel::to_current)
                        .collect::<serde_json::Result<_>>()?)
                })
            },
            write_internal: |id, values| {
                Box::pin(async move {
                    let mut tenant = T::find_tenant(id.clone())
                        .await?
                        .ok_or(Error::TenantCouldNotBeIdentifiedById(id))?;
                    tenant.write_internal(values).await?;
                    Ok(tenant.to_current()?)
                })
            },
            pull_pending: None,
        }
    }

    /// The handle of a model with pending tenants: [`all`](Self::all) can leave them out and
    /// [`pull_pending`](Self::pull_pending) works.
    #[must_use]
    pub fn with_pending<T: HasPending>() -> Self {
        Self {
            all: |include_pending, ids| {
                Box::pin(async move {
                    let mut query = if include_pending {
                        T::central_query()
                    } else {
                        T::without_pending()
                    };
                    if let Some(ids) = ids {
                        query = query.filter(T::META.key.is_in(ids));
                    }
                    let tenants = query.order_by(T::META.key).get().await?;
                    Ok(tenants
                        .iter()
                        .map(TenantModel::to_current)
                        .collect::<serde_json::Result<_>>()?)
                })
            },
            pull_pending: Some(|| Box::pin(async { crate::pending::pull_pending::<T>().await })),
            ..Self::of::<T>()
        }
    }

    /// Find a tenant by key on the central connection.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn find(&self, id: TenantId) -> laravel::Result<Option<CurrentTenant>> {
        (self.find)(id).await
    }

    /// Find a tenant by another column, such as a slug (`tenant_model_column`).
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn find_by(
        &self,
        column: &str,
        value: &str,
    ) -> laravel::Result<Option<CurrentTenant>> {
        (self.find_by)(column.to_owned(), value.to_owned()).await
    }

    /// Every tenant, in key order, with or without pending tenants.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn all(&self, include_pending: bool) -> laravel::Result<Vec<CurrentTenant>> {
        (self.all)(include_pending, None).await
    }

    /// The tenants of `ids` that exist, in key order, pending ones only with `include_pending`
    /// (as [`all`](Self::all) filtered by `ids`, but in the query).
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn only(
        &self,
        ids: &[TenantId],
        include_pending: bool,
    ) -> laravel::Result<Vec<CurrentTenant>> {
        /// Ids per query: one bound parameter each, under every SQLite default limit (999 before
        /// 3.32, 32 766 since).
        const CHUNK: usize = 500;
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        // Chunks of sorted ids, each queried in key order, so the result stays in key order.
        let mut tenants = Vec::new();
        for chunk in ids.chunks(CHUNK) {
            tenants.extend((self.all)(include_pending, Some(chunk.to_vec())).await?);
        }
        Ok(tenants)
    }

    /// Persist internal attributes and return the updated tenant.
    ///
    /// # Errors
    /// See [`TenantModel::write_internal`].
    pub async fn write_internal(
        &self,
        id: TenantId,
        values: Map<String, Value>,
    ) -> laravel::Result<CurrentTenant> {
        (self.write_internal)(id, values).await
    }

    /// Pull a pending tenant from the pool, if the model has pending tenants.
    ///
    /// # Errors
    /// Returns [`Error::Unsupported`] when the model has no pending tenants.
    pub async fn pull_pending(&self) -> laravel::Result<Option<CurrentTenant>> {
        match self.pull_pending {
            Some(pull) => pull().await,
            None => Err(Error::Unsupported("the tenant model has no pending tenants").into()),
        }
    }
}

/// The default tenant model, a string key with arbitrary JSON `data` (virtual columns and internal
/// keys), as in stancl/tenancy.
#[model(table = "tenants", hooks)]
#[derive(Deserialize)]
pub struct Tenant {
    /// Given on create, or a UUID v7 string generated when left out.
    pub id: TenantId,
    /// Application attributes without a column of their own, and internal `tenancy_*` keys.
    pub data: Json<Value>,
    /// Set while the tenant is pending (created ahead of time, not handed out yet).
    pub pending_since: Option<Timestamp>,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update time.
    pub updated_at: Timestamp,
}

impl Tenant {
    /// A virtual column from `data`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.data.0.get(key)
    }

    /// An internal attribute (`tenancy_{key}`), as `getInternal()`.
    #[must_use]
    pub fn internal(&self, key: &str) -> Option<&Value> {
        self.get(&format!("{}{key}", crate::INTERNAL_PREFIX))
    }
}

impl Hooks for Tenant {
    fn creating(draft: &mut Draft<Self>) -> impl Future<Output = laravel::Result<()>> + Send {
        if draft.get(Self::id).is_none() {
            draft.set(Self::id, laravel::str::uuid7().to_string());
        }
        std::future::ready(Ok(()))
    }
}

impl TenantModel for Tenant {
    fn query() -> Builder<Self> {
        Self::query()
    }

    async fn write_internal(&mut self, values: Map<String, Value>) -> laravel::Result<()> {
        let mut data = match &self.data.0 {
            Value::Object(map) => map.clone(),
            _ => Map::new(),
        };
        data.extend(values);
        let data = Json(Value::Object(data));
        crate::database::on_central(async { update!(self { data }).await }).await
    }
}

impl HasPending for Tenant {
    const PENDING_SINCE: Column<Self, Option<Timestamp>> = Self::pending_since;
}

/// A domain or subdomain that identifies a tenant, as stancl/tenancy's `Domain` model.
///
/// Full domains (`acme.com`) are matched by domain identification; bare subdomains (`acme`)
/// by subdomain identification. Domains are stored in lowercase, and a domain can't be saved
/// when another row already holds it (`ConvertsDomainsToLowercase`, `EnsuresDomainIsNotOccupied`).
#[model(table = "domains", hooks)]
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

impl Hooks for Domain {
    async fn creating(draft: &mut Draft<Self>) -> laravel::Result<()> {
        if let Some(domain) = draft.get(Self::domain).cloned() {
            let domain = domain.to_ascii_lowercase();
            ensure_not_occupied(&domain, None).await?;
            draft.set(Self::domain, domain);
        }
        Ok(())
    }

    async fn updating(&mut self, changes: &Changes<Self>) -> laravel::Result<()> {
        if changes.has(Self::domain) {
            self.domain = self.domain.to_ascii_lowercase();
            ensure_not_occupied(&self.domain, Some(self.id)).await?;
        }
        Ok(())
    }
}

async fn ensure_not_occupied(domain: &str, except: Option<i64>) -> laravel::Result<()> {
    let mut query = Domain::central_query().filter(Domain::domain.eq(domain.to_owned()));
    if let Some(id) = except {
        query = query.filter(Domain::id.ne(id));
    }
    if query.count().await? > 0 {
        return Err(Error::DomainOccupiedByOtherTenant(domain.to_owned()).into());
    }
    Ok(())
}

impl Domain {
    /// A query of domains on the central connection.
    pub fn central_query() -> Builder<Self> {
        Self::query().connection(TenancyConfig::current().database.central_connection_name())
    }

    /// The domains of a tenant (`HasDomains::domains()`).
    ///
    /// # Errors
    /// Returns database errors unchanged.
    pub async fn of_tenant(tenant: TenantId) -> laravel::Result<Vec<Self>> {
        Self::central_query()
            .filter(Self::tenant_id.eq(tenant))
            .order_by(Self::id)
            .get()
            .await
    }

    /// Create a domain for a tenant (`HasDomains::createDomain()`).
    ///
    /// # Errors
    /// Returns [`Error::DomainOccupiedByOtherTenant`] and database errors.
    pub async fn create_for(tenant: TenantId, domain: &str) -> laravel::Result<Self> {
        let domain = domain.to_owned();
        crate::database::on_central(async move {
            laravel::model::create!(Domain {
                domain,
                tenant_id: tenant
            })
            .await
        })
        .await
    }

    /// Load the domain's tenant.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    pub async fn tenant<T: TenantModel>(&self) -> laravel::Result<Option<T>> {
        T::find_tenant(self.tenant_id.clone()).await
    }

    /// Find the domain row for a host or subdomain, ignoring letter case.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    pub async fn find_by_domain(domain: &str) -> laravel::Result<Option<Self>> {
        Self::central_query()
            .filter(Self::domain.eq(domain.to_ascii_lowercase()))
            .first()
            .await
    }
}
