//! Helpers for testing a tenant-aware application (feature `testing`).
//!
//! laravel-rust's [`refresh_database`](laravel::foundation::ApplicationBuilder::refresh_database)
//! runs each test in a transaction on the **central** database and rolls it back. A tenant
//! database is a file, a database or a schema of its own, so the rollback removes the tenant's row
//! and leaves its database behind. The next run that happens to reuse the name fails with
//! "database already exists" in an unrelated test. These helpers keep tenant databases as
//! isolated as the central one:
//!
//! - [`service_provider`] records every tenant database created while the application runs
//!   (the [`DatabaseCreated`] event), and [`drop_created_databases`] drops the ones still there.
//! - [`TestTenants`] creates tenants (with domains), remembers them, and
//!   [`cleanup`](TestTenants::cleanup) deletes them and their databases;
//!   [`with_test_tenants`] runs a test body and always cleans up.
//! - [`TestTenant`] knows its hosts, so a test request can reach it:
//!   [`TestTenant::url`], or [`TenantRequest`] on a [`TestRequest`].
//! - [`ensure_tenant_database`] creates and migrates a tenant's database only when it is missing,
//!   for fixtures shared by several tests.
//! - [`fake_tenant`] builds a [`CurrentTenant`] for unit tests of bootstrappers, and
//!   [`assert_tenant`] / [`assert_central`] check the current context.
//!
//! ```ignore
//! use laravel::testing::prelude::*;
//! use laravel_tenancy::testing::{TenantRequest, with_test_tenants};
//!
//! #[laravel::test(app = create)]
//! async fn tenants_see_their_own_notes(app: Application) -> laravel::Result<()> {
//!     with_test_tenants(async |tenants| {
//!         let acme = tenants.create_with_domains(json!({ "name": "Acme" }), ["acme"]).await?;
//!         acme.run(async || create!(Note { body: "hello" }).await).await??;
//!
//!         app.get(acme.url("/notes")).await.assert_ok().assert_json(json!(["hello"]));
//!         app.get("/api/notes").for_tenant(acme.id()).await.assert_ok();
//!         Ok(())
//!     })
//!     .await
//! }
//! ```

use crate::{
    CurrentTenant, Domain, TenancyConfig, Tenant, TenantId, TenantModel,
    database::{self, DatabaseCreated, DatabaseDeleted, SqliteDatabaseManager, TenantDatabase},
    lifecycle,
};
use laravel::{
    container::{Inject, Registrar},
    db::Json,
    event::Event,
    foundation::ServiceProvider,
    testing::{MakesConsoleRequests, TestCommand, TestRequest},
};
use serde_json::{Map, Value};
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

/// Orders the entries of every [`CreatedDatabases`], so a [`TestTenants`] can tell the databases
/// created during its life from older ones.
static SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// The tenant databases created while the application ran and not deleted since, as a typical app's
/// `DropsTestTenantDatabases` records them. Registered by [`service_provider`].
///
/// The listeners run when the event is dispatched, also inside a database transaction (such as
/// `refresh_database`'s), so a database is recorded even when the transaction that created its
/// tenant row rolls back.
#[derive(Debug, Default)]
pub struct CreatedDatabases(Mutex<Vec<(u64, CurrentTenant)>>);

impl CreatedDatabases {
    /// The tenants whose database was created and not deleted yet, oldest first.
    ///
    /// # Panics
    /// Panics when another thread panicked while holding the list.
    #[must_use]
    pub fn tenants(&self) -> Vec<CurrentTenant> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, tenant)| tenant.clone())
            .collect()
    }

    fn created(&self, tenant: CurrentTenant) {
        let mut tenants = self.0.lock().unwrap();
        tenants.retain(|(_, known)| known.id != tenant.id);
        tenants.push((SEQUENCE.fetch_add(1, Ordering::Relaxed), tenant));
    }

    fn deleted(&self, id: &str) {
        self.0.lock().unwrap().retain(|(_, known)| known.id != id);
    }

    /// Remove and return the entries recorded at or after `mark`.
    fn take_since(&self, mark: u64) -> Vec<(u64, CurrentTenant)> {
        let mut tenants = self.0.lock().unwrap();
        let start = tenants.partition_point(|(sequence, _)| *sequence < mark);
        if start == 0 {
            return std::mem::take(&mut *tenants);
        }
        let taken = tenants.split_off(start);
        tenants.shrink_to(start.saturating_mul(2));
        taken
    }

    /// Put back entries whose database could not be dropped, so a later call retries them.
    fn restore(&self, entries: Vec<(u64, CurrentTenant)>) {
        if entries.is_empty() {
            return;
        }
        let mut tenants = self.0.lock().unwrap();
        for entry in entries {
            if !tenants.iter().any(|(_, known)| known.id == entry.1.id) {
                tenants.push(entry);
            }
        }
        tenants.sort_by_key(|(sequence, _)| *sequence);
    }
}

/// Registers [`CreatedDatabases`] and the listeners that fill it. Add it to the test
/// application next to [`TenancyServiceProvider`](crate::TenancyServiceProvider).
#[derive(Debug, Default, Clone, Copy)]
pub struct TestTenancyServiceProvider;

/// The provider of the testing helpers.
#[must_use]
pub const fn service_provider() -> TestTenancyServiceProvider {
    TestTenancyServiceProvider
}

impl ServiceProvider for TestTenancyServiceProvider {
    fn register(&self, app: &mut Registrar) {
        app.instance(CreatedDatabases::default());
        let events = app.events();
        // The event carries the tenant with its generated credentials, which is what
        // `delete_database` needs to find the database again.
        // At dispatch: a listener deferred to the commit would be discarded with a rolled-back
        // transaction, while the database it should record stays.
        events.listen_at_dispatch(
            |event: Event<DatabaseCreated>, created: Inject<CreatedDatabases>| async move {
                created.created(event.tenant.clone());
                Ok::<_, laravel::Error>(())
            },
        );
        events.listen_at_dispatch(
            |event: Event<DatabaseDeleted>, created: Inject<CreatedDatabases>| async move {
                created.deleted(event.tenant_id());
                Ok::<_, laravel::Error>(())
            },
        );
    }
}

/// Drop every tenant database [`CreatedDatabases`] recorded that still exists, and return the keys
/// of the tenants whose database was dropped. Does nothing when [`service_provider`] isn't
/// registered.
///
/// Every database is attempted; the first error is returned after the others were dropped, and
/// the databases that failed stay recorded, so a later call retries them. To drop only the
/// databases created during one test body, use [`TestTenants::cleanup`].
///
/// # Errors
/// Returns database manager errors.
///
/// # Panics
/// Panics outside the application.
pub async fn drop_created_databases() -> laravel::Result<Vec<TenantId>> {
    drop_created_since(0).await
}

async fn drop_created_since(mark: u64) -> laravel::Result<Vec<TenantId>> {
    let Ok(created) = laravel::container::resolve::<CreatedDatabases>().await else {
        return Ok(Vec::new());
    };
    let mut dropped = Vec::new();
    let mut failed = Vec::new();
    let mut first = None;
    for (sequence, tenant) in created.take_since(mark).into_iter().rev() {
        match drop_if_exists(&tenant).await {
            Ok(true) => dropped.push(tenant.id),
            Ok(false) => {}
            Err(error) => {
                first.get_or_insert(error);
                failed.push((sequence, tenant));
            }
        }
    }
    created.restore(failed);
    first.map_or(Ok(dropped), Err)
}

async fn drop_if_exists(tenant: &CurrentTenant) -> laravel::Result<bool> {
    let database = TenantDatabase::of(tenant)?;
    if !database.manager.database_exists(&database).await? {
        return Ok(false);
    }
    // Central context: the database being dropped must not be the current tenant's connection.
    crate::central(async || database::delete_database(tenant).await).await??;
    Ok(true)
}

/// Create the tenant's database when it doesn't exist yet, run its pending migrations, and seed
/// it when `seed` is set and the database is new. Returns whether it was new: created now, an
/// in-memory SQLite database without tables, or one that had none of the configured migrations
/// before this call.
///
/// This is a typical app's `MaterialisesTenants`: a fixture tenant shared by several tests is built once,
/// and later tests find it ready. Migrations are idempotent; seeding is not, hence the flag. The
/// database is a fixture, so [`TestTenants::cleanup`] keeps it once built. When the migration or
/// seeding of a database this call started fails, the database is dropped again before the
/// error is returned, so the next call starts over. A tenant whose internal
/// `create_database` is `false` is left alone and returns `false`, as the `created` pipeline
/// stops for it.
///
/// # Errors
/// Returns database manager, migration and seeder errors.
///
/// # Panics
/// Panics outside the application.
pub async fn ensure_tenant_database(tenant: &CurrentTenant, seed: bool) -> laravel::Result<bool> {
    // The stored tenant, so credentials written by an earlier call are reused, not regenerated.
    let tenant = lifecycle::refreshed(tenant).await?;
    if tenant.internal("create_database") == Some(&Value::Bool(false)) {
        return Ok(false);
    }
    let tenant = database::make_credentials(&tenant).await?;
    let target = TenantDatabase::of(&tenant)?;
    let created = if target.manager.database_exists(&target).await? {
        false
    } else {
        if !database::create_database(&tenant).await? {
            return Ok(false);
        }
        true
    };
    // An in-memory database always "exists"; it is new when it has no schema objects yet.
    let empty_in_memory =
        SqliteDatabaseManager::is_in_memory(&target.name) && schema_is_empty(&target).await?;
    let started = created || empty_in_memory;
    let built = async {
        let ran = database::migrate_database(&tenant).await?;
        let configured = TenancyConfig::current().database.migrations.all().len();
        let fresh = started || (configured > 0 && ran.len() == configured);
        if fresh && seed {
            database::seed_database(&tenant).await?;
        }
        Ok::<_, laravel::Error>(fresh)
    }
    .await;
    let fresh = match built {
        Ok(fresh) => fresh,
        Err(error) => {
            // A half-built database this call started is dropped again, so the next call
            // builds it whole. If the drop fails, the registry keeps it for cleanup.
            if started {
                drop_if_exists(&tenant).await.ok();
            }
            return Err(error);
        }
    };
    // Built whole: a fixture from now on.
    if created && let Ok(registry) = laravel::container::resolve::<CreatedDatabases>().await {
        registry.deleted(&tenant.id);
    }
    Ok(fresh)
}

/// Whether the tenant's database has no tables, views, indexes or triggers yet.
async fn schema_is_empty(database: &TenantDatabase) -> laravel::Result<bool> {
    let name = database.register()?;
    let objects = laravel::db::connection(&name)?
        .query("SELECT count(*) FROM sqlite_master")
        .scalar::<i64>()
        .await?;
    Ok(objects.unwrap_or(0) == 0)
}

type Deleter =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> + Send>;

/// Tenants created for one test, deleted again by [`cleanup`](Self::cleanup), as the
/// `TempTenants` / `create_tenant` / `delete_all_tenants` helpers of other tenancy packages.
///
/// Create it inside the application (a `#[laravel::test]` body or `Application::scope`).
/// Rust has no async `Drop`: call [`cleanup`](Self::cleanup), or use [`with_test_tenants`],
/// which calls it however the body returns.
///
/// Values nest (a helper may use its own inside a test's), but two of one application must not
/// run concurrently (for example with `join!`): each one's cleanup drops the databases created
/// while it lived.
pub struct TestTenants {
    tracked: Vec<(TenantId, Deleter)>,
    /// The [`SEQUENCE`] when this value was created.
    mark: u64,
}

impl Default for TestTenants {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for TestTenants {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestTenants")
            .field(
                "tenants",
                &self.tracked.iter().map(|(id, _)| id).collect::<Vec<_>>(),
            )
            .field("mark", &self.mark)
            .finish()
    }
}

impl TestTenants {
    /// No tenants yet.
    #[must_use]
    pub fn new() -> Self {
        Self {
            tracked: Vec::new(),
            mark: SEQUENCE.load(Ordering::Relaxed),
        }
    }

    /// The keys of the tenants this value will delete, oldest first.
    #[must_use]
    pub fn ids(&self) -> Vec<TenantId> {
        self.tracked.iter().map(|(id, _)| id.clone()).collect()
    }

    /// Create a [`Tenant`] with `data` (virtual columns and internal `tenancy_*` keys). Its
    /// `created` pipeline runs, so a multi-database application gets the database too.
    ///
    /// # Errors
    /// Returns database, listener and pipeline errors.
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn create(&mut self, data: Value) -> laravel::Result<TestTenant> {
        self.create_with_domains(data, std::iter::empty::<&str>())
            .await
    }

    /// [`create`](Self::create) and give the tenant `domains`: hosts (`acme.com`) or subdomains
    /// of a central domain (`acme`).
    ///
    /// # Errors
    /// Returns database, listener and pipeline errors, and
    /// [`Error::DomainOccupiedByOtherTenant`](crate::Error::DomainOccupiedByOtherTenant).
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn create_with_domains(
        &mut self,
        data: Value,
        domains: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> laravel::Result<TestTenant> {
        let data = match data {
            Value::Null => Value::Object(Map::new()),
            data => data,
        };
        // Track the key before the insert: the `created` pipeline runs inside `create!`, and when
        // it fails the row is already stored.
        let id = laravel::str::uuid7().to_string();
        self.track_key::<Tenant>(id.clone());
        let model = crate::database::on_central(async move {
            laravel::model::create!(Tenant {
                id,
                data: Json(data)
            })
            .await
        })
        .await?;
        let mut tenant = TestTenant {
            model,
            domains: Vec::new(),
            central_domains: central_domains(),
        };
        for domain in domains {
            tenant.add_domain(domain.as_ref()).await?;
        }
        // The pipeline stored the database name; keep the model in step with the row.
        if let Some(fresh) = Tenant::find_tenant(tenant.id()).await? {
            tenant.model = fresh;
        }
        Ok(tenant)
    }

    /// Delete `tenant` on [`cleanup`](Self::cleanup), whoever created it (the code under test,
    /// a factory, …), and return a [`TestTenant`] for it with the domains it already has.
    ///
    /// Cleanup deletes the row with a query and then runs the tenancy side of a deletion
    /// ([`lifecycle::tenant_deleted`]: cache invalidation, `TenantDeleted`, the `deleted`
    /// pipeline), so `Deleted<T>` listeners of the application don't run.
    ///
    /// # Errors
    /// Returns database errors.
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn track<T: TenantModel + Clone + Send + Sync + 'static>(
        &mut self,
        tenant: &T,
    ) -> laravel::Result<TestTenant<T>> {
        let id = tenant.tenant_key();
        self.track_key::<T>(id.clone());
        let domains = Domain::of_tenant(id)
            .await?
            .into_iter()
            .map(|domain| domain.domain)
            .collect();
        Ok(TestTenant {
            model: tenant.clone(),
            domains,
            central_domains: central_domains(),
        })
    }

    fn track_key<T: TenantModel>(&mut self, id: TenantId) {
        if !self.tracked.iter().any(|(known, _)| *known == id) {
            let key = id.clone();
            self.tracked
                .push((id, Box::new(move || Box::pin(delete_tenant::<T>(key)))));
        }
    }

    /// Delete the tracked tenants, newest first, then drop every tenant database
    /// [`service_provider`] recorded since this value was created that still exists (tenants the
    /// code under test created and nobody tracked, rows a transaction rolled back, or a `deleted`
    /// pipeline without `DeleteDatabase`). Databases created before, or by
    /// [`ensure_tenant_database`], are kept.
    ///
    /// Every step is attempted; the first error is returned at the end.
    ///
    /// # Errors
    /// Returns database, listener and pipeline errors.
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn cleanup(mut self) -> laravel::Result<()> {
        let mut first = None;
        while let Some((_, delete)) = self.tracked.pop() {
            if let Err(error) = crate::central(async || delete().await)
                .await
                .and_then(|r| r)
            {
                first.get_or_insert(error);
            }
        }
        if let Err(error) = drop_created_since(self.mark).await {
            first.get_or_insert(error);
        }
        first.map_or(Ok(()), Err)
    }
}

async fn delete_tenant<T: TenantModel>(id: TenantId) -> laravel::Result<()> {
    let Some(tenant) = T::find_tenant(id.clone()).await? else {
        return Ok(());
    };
    let current = tenant.to_current()?;
    T::central_query()
        .filter(T::META.key.eq(id))
        .delete()
        .await?;
    Box::pin(lifecycle::tenant_deleted(current)).await
}

/// Run `body` with a fresh [`TestTenants`], then [`cleanup`](TestTenants::cleanup) whether the
/// body succeeded or failed, and return the body's result (or the cleanup error after a
/// successful body). A panic in the body skips cleanup; [`drop_created_databases`] in a later
/// step, or a temporary directory per test, covers that case.
///
/// # Errors
/// Returns the body's error, else the cleanup error.
///
/// # Panics
/// Panics outside the application.
pub async fn with_test_tenants<T, F>(body: F) -> laravel::Result<T>
where
    F: AsyncFnOnce(&mut TestTenants) -> laravel::Result<T>,
{
    let mut tenants = TestTenants::new();
    let outcome = body(&mut tenants).await;
    let cleaned = tenants.cleanup().await;
    let output = outcome?;
    cleaned?;
    Ok(output)
}

/// A tenant created or tracked by [`TestTenants`].
#[derive(Debug, Clone)]
pub struct TestTenant<T = Tenant> {
    /// The tenant model, as stored after creation.
    pub model: T,
    /// The domains added through this value, as written.
    pub domains: Vec<String>,
    central_domains: Vec<String>,
}

impl<T: TenantModel> TestTenant<T> {
    /// The tenant's key.
    pub fn id(&self) -> TenantId {
        self.model.tenant_key()
    }

    /// The tenant as the context stores it.
    ///
    /// # Errors
    /// Returns serialization errors.
    pub fn current(&self) -> serde_json::Result<CurrentTenant> {
        self.model.to_current()
    }

    /// The hosts that identify the tenant: each domain as written, and each subdomain (a domain
    /// without a dot) under the first central domain.
    #[must_use]
    pub fn hosts(&self) -> Vec<String> {
        self.domains
            .iter()
            .map(|domain| match self.central_domains.first() {
                Some(central) if !domain.contains('.') => format!("{domain}.{central}"),
                _ => domain.clone(),
            })
            .collect()
    }

    /// The first of [`hosts`](Self::hosts).
    ///
    /// # Panics
    /// Panics when the tenant has no domain.
    #[must_use]
    #[track_caller]
    pub fn host(&self) -> String {
        self.hosts()
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("test tenant {} has no domain", self.id()))
    }

    /// An absolute `http` URL on the tenant's first host, for `app.get(tenant.url("/notes"))`,
    /// as a typical app's `URL::forceRootUrl("http://{tenant}.localhost")`.
    ///
    /// # Panics
    /// Panics when the tenant has no domain.
    #[must_use]
    #[track_caller]
    pub fn url(&self, path: &str) -> String {
        let separator = if path.starts_with('/') { "" } else { "/" };
        format!("http://{}{separator}{path}", self.host())
    }

    /// Give the tenant another domain.
    ///
    /// # Errors
    /// Returns [`Error::DomainOccupiedByOtherTenant`](crate::Error::DomainOccupiedByOtherTenant)
    /// and database errors.
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn add_domain(&mut self, domain: &str) -> laravel::Result<()> {
        Domain::create_for(self.id(), domain).await?;
        self.domains.push(domain.to_owned());
        Ok(())
    }

    /// Run `callback` with the tenant current, as [`run`](crate::run).
    ///
    /// # Errors
    /// Returns lifecycle errors; the callback's result is returned as `Ok`.
    ///
    /// # Panics
    /// Panics outside the application.
    pub async fn run<F, Fut>(&self, callback: F) -> laravel::Result<Fut::Output>
    where
        F: FnOnce() -> Fut,
        Fut: Future,
    {
        crate::run(&self.model, callback).await
    }
}

/// Name the tenant of a test request.
pub trait TenantRequest: Sized {
    /// Send the tenant's key in the request-data header (`X-Tenant` unless configured otherwise),
    /// for routes behind [`InitializeTenancy::by_request_data`](crate::InitializeTenancy).
    ///
    /// The header name is read from the application's configuration when the request is built
    /// inside it (a `#[laravel::test]` body); outside, the default name is used.
    ///
    /// # Panics
    /// Panics when the configuration disables the header (`RequestDataConfig::header` is
    /// `None`): the middleware would ignore it.
    #[must_use]
    fn for_tenant(self, tenant: TenantId) -> Self;

    /// Send the request to the tenant's first host, for routes behind domain or subdomain
    /// identification. The request's path must be relative (`"/notes"`).
    ///
    /// # Panics
    /// Panics when the tenant has no domain.
    #[must_use]
    fn on_tenant_host<T: TenantModel>(self, tenant: &TestTenant<T>) -> Self;
}

impl TenantRequest for TestRequest {
    #[track_caller]
    fn for_tenant(self, tenant: TenantId) -> Self {
        let Some(header) = TenancyConfig::current_or_default().request_data.header else {
            panic!(
                "for_tenant sends the request-data header, but `RequestDataConfig::header` is None; \
                 name the tenant with the configured query parameter or cookie instead"
            );
        };
        self.header(&header, tenant)
    }

    #[track_caller]
    fn on_tenant_host<T: TenantModel>(self, tenant: &TestTenant<T>) -> Self {
        self.header("host", tenant.host())
    }
}

/// Run a `tenants:*` command for some tenants only.
pub trait TenantCommands {
    /// Run `command` (a command line such as `"tenants:migrate --step"`) with
    /// one quoted `--tenants=<key>` word per key appended.
    ///
    /// # Panics
    /// Panics when `tenants` is empty (the command would run for every tenant; use `command`
    /// for that), or when the command line has an unmatched quote or escape.
    fn command_for_tenants(
        &self,
        command: &str,
        tenants: impl IntoIterator<Item = TenantId>,
    ) -> TestCommand;
}

impl<A: MakesConsoleRequests> TenantCommands for A {
    #[track_caller]
    fn command_for_tenants(
        &self,
        command: &str,
        tenants: impl IntoIterator<Item = TenantId>,
    ) -> TestCommand {
        // Each key is one quoted `--tenants=<key>` word, so spaces, quotes and a leading `-` stay
        // part of the key.
        let ids: Vec<String> = tenants
            .into_iter()
            .map(|id| format!("'--tenants={}'", id.replace('\'', r#"'"'"'"#)))
            .collect();
        assert!(
            !ids.is_empty(),
            "command_for_tenants needs at least one tenant; use `command` to run `{command}` for \
             every tenant"
        );
        self.command(&format!("{command} {}", ids.join(" ")))
    }
}

/// A [`CurrentTenant`] with a fresh key and `attributes` (merged into a `data` object), for unit
/// tests of bootstrappers and listeners that need no database, as a typical app's
/// `tenantNamed('ayax')` mock. It has no model, so it is taken as a row of
/// [`TenancyConfig::model`](crate::TenancyConfig).
#[must_use]
pub fn fake_tenant(attributes: Value) -> CurrentTenant {
    let id = laravel::str::uuid().to_string();
    let data = match attributes {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        other => {
            let mut map = Map::new();
            map.insert("value".to_owned(), other);
            map
        }
    };
    let attributes = serde_json::json!({ "id": id, "data": data });
    CurrentTenant::new(id, attributes)
}

/// Assert that `tenant` is the current tenant.
///
/// # Panics
/// Panics when another tenant or no tenant is current, or outside the application.
#[track_caller]
pub fn assert_tenant(tenant: &str) {
    match crate::tenant_id() {
        Some(current) if current == tenant => {}
        Some(current) => panic!("expected tenant {tenant} to be current, but {current} is"),
        None => panic!("expected tenant {tenant} to be current, but the context is central"),
    }
}

/// Assert that no tenant is current.
///
/// # Panics
/// Panics when a tenant is current, or outside the application.
#[track_caller]
pub fn assert_central() {
    if let Some(current) = crate::tenant_id() {
        panic!("expected the central context, but tenant {current} is current");
    }
}

fn central_domains() -> Vec<String> {
    let app = laravel::config();
    TenancyConfig::for_app(&app)
        .resolved_central_domains(&app.app.url)
        .into_owned()
}
