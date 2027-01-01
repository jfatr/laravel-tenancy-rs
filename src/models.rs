use crate::{BoxFuture, CurrentTenant, Error, TenantId};
use laravel::{
    db::{Builder, Json},
    model::{Changes, Column, Draft, Hooks, Model, model, update},
    time::Timestamp,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};

/// How long a restore waits for [`TenantModel::find_tenant_committed`] before keeping the
/// context's own copy of the tenant (inside a transaction) or reading it the usual way.
const COMMITTED_READ_LIMIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Whether a transaction is open in this task, on any connection: an `after_commit` callback that
/// runs right away means none is (the no-op stays registered until the transaction ends
/// otherwise).
pub(crate) async fn in_transaction() -> laravel::Result<bool> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    laravel::db::after_commit(move || async move {
        flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await?;
    Ok(!ran.load(Ordering::SeqCst))
}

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
        <Self as TenantModel>::query().connection(crate::database::central_connection_name())
    }

    /// The tenant's key, the value stored in `tenant_id` columns.
    fn tenant_key(&self) -> TenantId {
        Self::META.key.get(self).clone()
    }

    /// Find a tenant by key.
    ///
    /// A model that overrides this must override
    /// [`find_tenant_fresh`](Self::find_tenant_fresh) and
    /// [`find_tenant_committed`](Self::find_tenant_committed) too.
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

    /// Find a tenant by key on the central connection's writer, so rows written in this context
    /// are seen even with a read replica. The tenancy context publishes a tenant's committed
    /// writes with it ([`set_config`](crate::tenant_config::set_config) and other writes through
    /// the crate), after the transaction commits.
    ///
    /// A model that overrides [`find_tenant`](Self::find_tenant) must override this too, reading
    /// the same rows on the writer (`use_write_connection()` on its query); otherwise the lookup
    /// looks for the tenant through [`central_query`](Self::central_query).
    ///
    /// # Errors
    /// Returns database errors unchanged.
    fn find_tenant_fresh(
        id: TenantId,
    ) -> impl Future<Output = laravel::Result<Option<Self>>> + Send {
        async move {
            Self::central_query()
                .filter(Self::META.key.eq(id))
                .use_write_connection()
                .first()
                .await
        }
    }

    /// Find a tenant by key as the central connection has committed it: on the writer (so a read
    /// replica's lag doesn't hide recent writes) and outside any transaction open in this task
    /// ([`outside_transaction`](laravel::db::Connection::outside_transaction)), so a row that
    /// may still roll back is never read. The tenancy context reloads the tenant it restores with
    /// it ([`central`](crate::central), [`run`](crate::run),
    /// [`reinitialize`](crate::reinitialize)).
    ///
    /// The default reads the model's table ([`Model::META`]) directly, so it doesn't apply what
    /// [`query`](Self::query) adds (global scopes, eager loads, another table, view or
    /// connection). A model whose `query` changes which rows it reads, or that overrides
    /// [`find_tenant`](Self::find_tenant), must override this too, and read the same rows on the
    /// writer outside the transaction, as the default does.
    ///
    /// The read takes a second pooled connection while a transaction holds one on the central
    /// connection, so size the central pool for one more connection per task that restores a
    /// tenant inside such a transaction. When the read doesn't finish within a second (or half
    /// the central pool's acquire timeout, when shorter) while a transaction is open, as with a
    /// one-connection pool, laravel-rust's test-mode pools or a pool exhausted by other tasks,
    /// the restore keeps the context's own copy of the tenant: it holds committed data only, but
    /// may miss a write committed since by another connection or process. Outside any
    /// transaction it reads [`find_tenant_fresh`](Self::find_tenant_fresh) instead, which waits
    /// as any query does. When the read finds nothing (a tenant
    /// created in a transaction still open, or a pinned test connection whose rows the outside
    /// read can't see), the context reads [`find_tenant_fresh`](Self::find_tenant_fresh)
    /// instead, which joins the transaction.
    ///
    /// # Errors
    /// Returns database errors unchanged.
    fn find_tenant_committed(
        id: TenantId,
    ) -> impl Future<Output = laravel::Result<Option<Self>>> + Send {
        async move {
            laravel::db::connection(&crate::database::central_connection_name())?
                .outside_transaction()
                .table(Self::META.table)
                .filter(Self::META.key.eq(id))
                .use_write_connection()
                .first::<Self>()
                .await
        }
    }

    /// Persist internal attributes (`tenancy_db_name`, `tenancy_db_username`, …), as
    /// `setInternal()` + `save()`. [`Tenant`] stores them in its `data` column; other models
    /// must override this to use multi-database credentials or maintenance mode.
    ///
    /// [`TenantModelHandle::write_internal`] calls it inside a transaction on the central
    /// connection, on a row it read locked for update, so writes on that connection here are
    /// part of the transaction and concurrent internal writes don't overwrite each other.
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
        Ok(
            CurrentTenant::new(self.tenant_key(), serde_json::to_value(self)?)
                .labelled(label::<Self>()),
        )
    }
}

/// `T`'s type path, the label of its tenant copies, with `T`'s handle registered under it, so a
/// copy's model can be found again ([`TenantModelHandle::by_type`]) and a path two types share is
/// known to be ambiguous.
fn label<T: TenantModel>() -> &'static str {
    TenantModelHandle::of::<T>().type_id
}

/// `tenant` as the context stores it, labelled with `T`'s type path even when `T` overrides
/// [`TenantModel::to_current`].
pub(crate) fn stamped<T: TenantModel>(tenant: &T) -> serde_json::Result<CurrentTenant> {
    Ok(tenant.to_current()?.labelled(label::<T>()))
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
/// Reads every tenant, or only the listed ones, with or without pending tenants, less the excluded
/// keys, in key order.
type FindAll<R> =
    fn(bool, Option<Vec<TenantId>>, Vec<TenantId>) -> BoxFuture<'static, laravel::Result<Vec<R>>>;

/// Every handle built in this process, by the model's type path, so the model a tenant was
/// initialized with can be found again from the path the context keeps.
static MODELS: LazyLock<Mutex<HashMap<&'static str, Registered>>> = LazyLock::new(Mutex::default);

/// A type path in [`MODELS`]: the one model with that path, or two different types that share it
/// (Rust doesn't promise type paths are unique, as with two versions of one crate).
#[derive(Clone, Copy)]
enum Registered {
    Unique(TypeId, TenantModelHandle),
    Ambiguous,
}

fn models() -> std::sync::MutexGuard<'static, HashMap<&'static str, Registered>> {
    MODELS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Record `handle`, the handle of the type `type_key`, under its type path.
fn register(type_key: TypeId, handle: TenantModelHandle) {
    let mut models = models();
    match models.get(handle.type_id) {
        None => {
            models.insert(handle.type_id, Registered::Unique(type_key, handle));
        }
        Some(Registered::Unique(registered, _)) if *registered != type_key => {
            models.insert(handle.type_id, Registered::Ambiguous);
        }
        Some(_) => {}
    }
}

/// `query` limited to the tenants of `ids`, when given, less those of `except`, in key order.
fn listed<T: TenantModel>(
    mut query: Builder<T>,
    ids: Option<Vec<TenantId>>,
    except: Vec<TenantId>,
) -> Builder<T> {
    if let Some(ids) = ids {
        query = query.filter(T::META.key.is_in(ids));
    }
    if !except.is_empty() {
        query = query.filter(T::META.key.is_not_in(except));
    }
    query.order_by(T::META.key)
}

/// Every tenant, or only those that aren't pending.
fn pending_too<T: HasPending>(include_pending: bool) -> Builder<T> {
    if include_pending {
        T::central_query()
    } else {
        T::without_pending()
    }
}

/// A type-erased handle to the application's tenant model, so jobs, commands, pipelines and
/// bootstrappers work without naming it. Register it with [`crate::TenancyConfig::model`].
#[derive(Clone, Copy)]
pub struct TenantModelHandle {
    /// The model's table.
    pub table: &'static str,
    /// The model's key column.
    pub key: &'static str,
    /// The model's name.
    pub name: &'static str,
    /// The model's type path, unique in the binary, unlike `name`.
    type_id: &'static str,
    find: fn(TenantId) -> Found,
    find_fresh: fn(TenantId) -> Found,
    find_committed: fn(TenantId) -> Found,
    find_by: fn(String, String, bool) -> Found,
    all: FindAll<CurrentTenant>,
    /// The keys alone of the tenants `all` reads.
    keys: FindAll<TenantId>,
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
    ///
    /// It also makes `T` known to this process, so the crate can find the model of a tenant a
    /// queued job carries. [`TenancyServiceProvider`](crate::TenancyServiceProvider) calls it for
    /// its model; call it in a service provider of the application for a tenant model without one.
    #[must_use]
    pub fn of<T: TenantModel>() -> Self {
        let handle = Self::build::<T>();
        register(TypeId::of::<T>(), handle);
        handle
    }

    /// The handle built in this process for the model whose type path is `type_id`, if any and
    /// no other type shares that path.
    pub(crate) fn by_type(type_id: &str) -> Option<Self> {
        match models().get(type_id) {
            Some(Registered::Unique(_, handle)) => Some(*handle),
            _ => None,
        }
    }

    /// The model whose row `tenant` is: the one its copy names, or the configured one when it names
    /// none. `None` when the named model isn't known in this process or shares its type path, so
    /// nothing is read from or written to another model's tenant with the same key.
    pub(crate) fn storing(tenant: &CurrentTenant) -> Option<Self> {
        match tenant.model() {
            None => Some(crate::TenancyConfig::current().model),
            Some(path) => Self::by_type(path),
        }
    }

    /// Whether two different model types built in this process share the type path `type_id`.
    pub(crate) fn is_ambiguous(type_id: &str) -> bool {
        matches!(models().get(type_id), Some(Registered::Ambiguous))
    }

    /// The model's type path, as [`by_type`](Self::by_type) takes it.
    pub(crate) const fn type_id(&self) -> &'static str {
        self.type_id
    }

    fn build<T: TenantModel>() -> Self {
        Self {
            table: T::META.table,
            key: T::META.key.name(),
            name: T::META.name,
            type_id: std::any::type_name::<T>(),
            find: |id| {
                Box::pin(async move {
                    match T::find_tenant(id).await? {
                        Some(tenant) => Ok(Some(stamped(&tenant)?)),
                        None => Ok(None),
                    }
                })
            },
            find_fresh: |id| {
                Box::pin(async move {
                    let tenant = T::find_tenant_fresh(id).await?;
                    Ok(tenant.map(|tenant| stamped(&tenant)).transpose()?)
                })
            },
            find_committed: |id| {
                Box::pin(async move {
                    let tenant = T::find_tenant_committed(id).await?;
                    Ok(tenant.map(|tenant| stamped(&tenant)).transpose()?)
                })
            },
            find_by: |column, value, writer| {
                Box::pin(async move {
                    let mut query =
                        T::central_query().filter(laravel::db::col(column.as_str()).eq(value));
                    if writer {
                        query = query.use_write_connection();
                    }
                    let tenant = query.first().await?;
                    Ok(tenant.map(|tenant| stamped(&tenant)).transpose()?)
                })
            },
            all: |_include_pending, ids, except| {
                Box::pin(async move {
                    let query = listed::<T>(T::central_query(), ids, except);
                    let tenants = query.get().await?;
                    Ok(tenants
                        .iter()
                        .map(stamped)
                        .collect::<serde_json::Result<_>>()?)
                })
            },
            keys: |_include_pending, ids, except| {
                Box::pin(async move {
                    let query = listed::<T>(T::central_query(), ids, except);
                    query.pluck(T::META.key).await
                })
            },
            write_internal: |id, values| {
                Box::pin(async move {
                    // Read and write in one transaction with the row locked, so a write that
                    // runs at the same time reads this one's result instead of overwriting it.
                    let name = crate::database::central_connection_name();
                    let central = laravel::db::connection(&name)?;
                    let tenant = central
                        .transaction_with_attempts(3, async move |_| {
                            // On SQLite, which has no row locks, `BEGIN IMMEDIATE` already
                            // took the database's write lock (waiting through the busy timeout),
                            // so no other writer changes the row between this read and the write.
                            // The locking read gives the row to write: it holds the latest
                            // committed data, even inside a transaction whose plain reads see
                            // an older snapshot (MySQL's REPEATABLE READ).
                            let mut tenant = T::central_query()
                                .filter(T::META.key.eq(id.clone()))
                                .lock_for_update()
                                .first()
                                .await?
                                .ok_or_else(|| Error::TenantCouldNotBeIdentifiedById(id.clone()))?;
                            // The model's own lookup still decides whether the tenant can be
                            // written; its copy, possibly older, is never written.
                            if T::find_tenant(id.clone()).await?.is_none() {
                                return Err(
                                    Error::TenantCouldNotBeIdentifiedById(id.clone()).into()
                                );
                            }
                            tenant.write_internal(values.clone()).await?;
                            Ok(stamped(&tenant)?)
                        })
                        .await?;
                    // Published once the write commits, the outer transaction's commit included.
                    crate::tenancy::refresh_current(tenant.id.clone(), std::any::type_name::<T>())
                        .await?;
                    Ok(tenant)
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
            all: |include_pending, ids, except| {
                Box::pin(async move {
                    let query = listed::<T>(pending_too::<T>(include_pending), ids, except);
                    let tenants = query.get().await?;
                    Ok(tenants
                        .iter()
                        .map(stamped)
                        .collect::<serde_json::Result<_>>()?)
                })
            },
            keys: |include_pending, ids, except| {
                Box::pin(async move {
                    let query = listed::<T>(pending_too::<T>(include_pending), ids, except);
                    query.pluck(T::META.key).await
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

    /// [`TenantModel::find_tenant_fresh`] of the handle's model: the tenant read on the central
    /// connection's writer, so a write made just before is seen even with read replicas.
    pub(crate) async fn find_fresh(&self, id: TenantId) -> laravel::Result<Option<CurrentTenant>> {
        (self.find_fresh)(id).await
    }

    /// [`TenantModel::find_tenant_committed`] of the handle's model, read again through
    /// [`find_fresh`](Self::find_fresh) when it finds nothing (a tenant created in a transaction
    /// still open). When it doesn't finish within [`COMMITTED_READ_LIMIT`], or half the central
    /// pool's acquire timeout when that is shorter: `None` inside a transaction (a transaction
    /// holding a central connection waits for a second one, which a one-connection or exhausted
    /// pool doesn't give), so the caller keeps its own copy rather than read the transaction's
    /// rows; outside any transaction, read through `find_fresh`, which waits as any query does.
    pub(crate) async fn find_committed(
        &self,
        id: TenantId,
    ) -> laravel::Result<Option<CurrentTenant>> {
        let central = laravel::db::connection(&crate::database::central_connection_name())?;
        let limit = COMMITTED_READ_LIMIT.min(*central.configuration().acquire_timeout / 2);
        match laravel::task::timeout(limit, (self.find_committed)(id.clone())).await {
            Ok(Ok(Some(tenant))) => Ok(Some(tenant)),
            Ok(Err(error)) => Err(error),
            Err(_) if in_transaction().await? => Ok(None),
            Ok(Ok(None)) | Err(_) => self.find_fresh(id).await,
        }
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
        self.find_by_on(column, value, false).await
    }

    pub(crate) async fn find_by_on(
        &self,
        column: &str,
        value: &str,
        writer: bool,
    ) -> laravel::Result<Option<CurrentTenant>> {
        (self.find_by)(column.to_owned(), value.to_owned(), writer).await
    }

    /// Every tenant, in key order, with or without pending tenants.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn all(&self, include_pending: bool) -> laravel::Result<Vec<CurrentTenant>> {
        (self.all)(include_pending, None, Vec::new()).await
    }

    /// The tenants of `ids` that exist, pending ones only with `include_pending` (as
    /// [`all`](Self::all) filtered by `ids`, but in the query). Keys match under the key column's
    /// collation, and each tenant appears once, however many of `ids` match it. They come in the
    /// database's key order when `ids` fit one query (500 keys), in the byte order of the stored
    /// keys otherwise.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn only(
        &self,
        ids: &[TenantId],
        include_pending: bool,
    ) -> laravel::Result<Vec<CurrentTenant>> {
        self.select(Some(ids), &[], include_pending).await
    }

    /// The tenants of `ids` (every tenant with `None`), less those `except` names, in one read:
    /// [`only`](Self::only) or [`all`](Self::all) with the exclusion in each query, so both lists
    /// match keys under the key column's collation. Order and duplicates as [`only`](Self::only).
    ///
    /// Each query binds one parameter per key of `except` plus, with `ids`, up to 500 of `ids`:
    /// under every driver's limit (the bundled SQLite's 32 766, MySQL's and PostgreSQL's 65 535)
    /// while `except` has fewer than 32 266 keys.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn select(
        &self,
        ids: Option<&[TenantId]>,
        except: &[TenantId],
        include_pending: bool,
    ) -> laravel::Result<Vec<CurrentTenant>> {
        self.select_with(self.all, |tenant| &tenant.id, ids, except, include_pending)
            .await
    }

    /// The keys of the tenants [`select`](Self::select) returns, in its order, without reading the
    /// rest of their rows.
    pub(crate) async fn select_keys(
        &self,
        ids: Option<&[TenantId]>,
        except: &[TenantId],
        include_pending: bool,
    ) -> laravel::Result<Vec<TenantId>> {
        self.select_with(self.keys, |key| key, ids, except, include_pending)
            .await
    }

    /// [`select`](Self::select) through `read`, whose rows have the key `key` returns.
    async fn select_with<R>(
        &self,
        read: FindAll<R>,
        key: fn(&R) -> &TenantId,
        ids: Option<&[TenantId]>,
        except: &[TenantId],
        include_pending: bool,
    ) -> laravel::Result<Vec<R>> {
        /// Ids per query, one bound parameter each, beside every key of `except`.
        const CHUNK: usize = 500;
        let mut except = except.to_vec();
        except.sort_unstable();
        except.dedup();
        let Some(ids) = ids else {
            return read(include_pending, None, except).await;
        };
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        // Chunks of sorted ids, each queried in key order.
        let mut tenants: Vec<R> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for chunk in ids.chunks(CHUNK) {
            // Two spellings of one key in different chunks (`ACME`, `acme` under a
            // case-insensitive collation) return the same row twice.
            for tenant in read(include_pending, Some(chunk.to_vec()), except.clone()).await? {
                if seen.insert(key(&tenant).clone()) {
                    tenants.push(tenant);
                }
            }
        }
        if ids.len() > CHUNK {
            // Each query is in the database's order, but the chunks follow the ids' byte order.
            tenants.sort_by(|a, b| key(a).cmp(key(b)));
        }
        Ok(tenants)
    }

    /// Persist internal attributes and return the updated tenant. When the tenant is current as
    /// this model, the context sees the new attributes too.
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
        Self::query().connection(crate::database::central_connection_name())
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
        Self::find_by_domain_on(domain, false).await
    }

    pub(crate) async fn find_by_domain_on(
        domain: &str,
        writer: bool,
    ) -> laravel::Result<Option<Self>> {
        let mut query = Self::central_query().filter(Self::domain.eq(domain.to_ascii_lowercase()));
        if writer {
            query = query.use_write_connection();
        }
        query.first().await
    }
}

/// Record [`Tenant`]'s handle under `path` as the handle of the type `type_key`, so tests can
/// make two types share a path.
#[cfg(test)]
pub(crate) fn register_under(path: &'static str, type_key: TypeId) {
    register(
        type_key,
        TenantModelHandle {
            type_id: path,
            ..TenantModelHandle::build::<Tenant>()
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_type_path_two_types_share_is_ambiguous() {
        let handle = TenantModelHandle {
            type_id: "tests::SharedPath",
            ..TenantModelHandle::build::<Tenant>()
        };
        register(TypeId::of::<u8>(), handle);
        register(TypeId::of::<u8>(), handle);
        assert!(TenantModelHandle::by_type("tests::SharedPath").is_some());
        assert!(!TenantModelHandle::is_ambiguous("tests::SharedPath"));

        register(TypeId::of::<u16>(), handle);
        assert!(TenantModelHandle::by_type("tests::SharedPath").is_none());
        assert!(TenantModelHandle::is_ambiguous("tests::SharedPath"));

        register(TypeId::of::<u8>(), handle);
        assert!(TenantModelHandle::is_ambiguous("tests::SharedPath"));
    }
}
