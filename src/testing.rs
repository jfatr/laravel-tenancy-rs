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
    database::{self, DatabaseCreated, DatabaseDeleted, TenantDatabase},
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
use std::{fmt, future::Future, pin::Pin, sync::Mutex};

/// The tenant databases created while the application ran and not deleted since, as a typical app's
/// `DropsTestTenantDatabases` records them. Registered by [`service_provider`].
#[derive(Debug, Default)]
pub struct CreatedDatabases(Mutex<Vec<CurrentTenant>>);

impl CreatedDatabases {
    /// The tenants whose database was created and not deleted yet, oldest first.
    ///
    /// # Panics
    /// Panics when another thread panicked while holding the list.
    #[must_use]
    pub fn tenants(&self) -> Vec<CurrentTenant> {
        self.0.lock().unwrap().clone()
    }

    fn created(&self, tenant: CurrentTenant) {
        let mut tenants = self.0.lock().unwrap();
        tenants.retain(|known| known.id != tenant.id);
        tenants.push(tenant);
    }

    fn deleted(&self, id: TenantId) {
        self.0.lock().unwrap().retain(|known| known.id != id);
    }

    fn take(&self) -> Vec<CurrentTenant> {
        std::mem::take(&mut *self.0.lock().unwrap())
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
        events.listen(
            |event: Event<DatabaseCreated>, created: Inject<CreatedDatabases>| async move {
                created.created(event.tenant.clone());
                Ok::<_, laravel::Error>(())
            },
        );
        events.listen(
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
/// Every database is attempted; the first error is returned after the others were dropped.
///
/// # Errors
/// Returns database manager errors.
///
/// # Panics
/// Panics outside the application.
pub async fn drop_created_databases() -> laravel::Result<Vec<TenantId>> {
    let Ok(created) = laravel::container::resolve::<CreatedDatabases>().await else {
        return Ok(Vec::new());
    };
    let mut dropped = Vec::new();
    let mut first = None;
    for tenant in created.take().into_iter().rev() {
        match drop_if_exists(&tenant).await {
            Ok(true) => dropped.push(tenant.id),
            Ok(false) => {}
            Err(error) => {
                first.get_or_insert(error);
            }
        }
    }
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

/// Create the tenant's database when it doesn't exist yet, then run its pending migrations, and
/// seed it when `seed` is set and the database was just created. Returns whether it was created.
///
/// This is a typical app's `MaterialisesTenants`: a fixture tenant shared by several tests is built once,
/// and later tests find it ready. Migrations are idempotent; seeding is not, hence the flag.
///
/// # Errors
/// Returns database manager, migration and seeder errors.
///
/// # Panics
/// Panics outside the application.
pub async fn ensure_tenant_database(tenant: &CurrentTenant, seed: bool) -> laravel::Result<bool> {
    let tenant = database::make_credentials(tenant).await?;
    let target = TenantDatabase::of(&tenant)?;
    let created = if target.manager.database_exists(&target).await? {
        false
    } else {
        database::create_database(&tenant).await?;
        true
    };
    database::migrate_database(&tenant).await?;
    if created && seed {
        database::seed_database(&tenant).await?;
    }
    Ok(created)
}

type Deleter =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> + Send>;

/// Tenants created for one test, deleted again by [`cleanup`](Self::cleanup), as the
/// `TempTenants` / `create_tenant` / `delete_all_tenants` helpers of other tenancy packages.
///
/// Create it inside the application (a `#[laravel::test]` body or `Application::scope`).
/// Rust has no async `Drop`: call [`cleanup`](Self::cleanup), or use [`with_test_tenants`],
/// which calls it however the body returns.
#[derive(Default)]
pub struct TestTenants {
    tracked: Vec<(TenantId, Deleter)>,
}

impl fmt::Debug for TestTenants {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestTenants")
            .field(
                "tenants",
                &self.tracked.iter().map(|(id, _)| id).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl TestTenants {
    /// No tenants yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The keys of the tenants this value will delete, oldest first.
    #[must_use]
    pub fn ids(&self) -> Vec<TenantId> {
        self.tracked.iter().map(|(id, _)| *id).collect()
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
        let tenant = crate::database::on_central(async move {
            laravel::model::create!(Tenant { data: Json(data) }).await
        })
        .await;
        // Track before anything else can fail, so cleanup still removes the tenant.
        let mut tenant = match tenant {
            Ok(tenant) => self.track(&tenant)?,
            Err(error) => return Err(error),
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
    /// Returns serialization errors.
    ///
    /// # Panics
    /// Panics outside the application.
    pub fn track<T: TenantModel + Clone + Send + Sync + 'static>(
        &mut self,
        tenant: &T,
    ) -> laravel::Result<TestTenant<T>> {
        let current = tenant.to_current()?;
        let id = current.id;
        self.tracked
            .push((id, Box::new(move || Box::pin(delete_tenant::<T>(id)))));
        Ok(TestTenant {
            model: tenant.clone(),
            domains: Vec::new(),
            central_domains: TenancyConfig::current_or_default().resolved_central_domains(),
        })
    }

    /// Delete the tracked tenants, newest first, then drop any tenant database
    /// [`service_provider`] recorded that still exists (tenants the code under test created and
    /// nobody tracked, or a `deleted` pipeline without `DeleteDatabase`).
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
        if let Err(error) = drop_created_databases().await {
            first.get_or_insert(error);
        }
        first.map_or(Ok(()), Err)
    }
}

async fn delete_tenant<T: TenantModel>(id: TenantId) -> laravel::Result<()> {
    let Some(tenant) = T::find_tenant(id).await? else {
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
    fn for_tenant(self, tenant: TenantId) -> Self {
        let header = TenancyConfig::current_or_default()
            .request_data
            .header
            .unwrap_or_else(|| "X-Tenant".to_owned());
        self.header(&header, tenant.to_string())
    }

    #[track_caller]
    fn on_tenant_host<T: TenantModel>(self, tenant: &TestTenant<T>) -> Self {
        self.header("host", tenant.host())
    }
}

/// Run a `tenants:*` command for some tenants only.
pub trait TenantCommands {
    /// Run `command` (a command line such as `"tenants:migrate --step"`) with
    /// `--tenants <keys…>` appended.
    ///
    /// # Panics
    /// Panics when the command line has an unmatched quote or escape.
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
        // Tenant keys are UUIDs, which need no quoting.
        let ids: Vec<String> = tenants.into_iter().map(|id| id.to_string()).collect();
        if ids.is_empty() {
            self.command(command)
        } else {
            self.command(&format!("{command} --tenants {}", ids.join(" ")))
        }
    }
}

/// A [`CurrentTenant`] with a fresh key and `attributes` (merged into a `data` object), for unit
/// tests of bootstrappers and listeners that need no database, as a typical app's
/// `tenantNamed('ayax')` mock.
#[must_use]
pub fn fake_tenant(attributes: Value) -> CurrentTenant {
    let id = laravel::str::uuid();
    let data = match attributes {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        other => {
            let mut map = Map::new();
            map.insert("value".to_owned(), other);
            map
        }
    };
    CurrentTenant {
        id,
        attributes: serde_json::json!({ "id": id, "data": data }),
    }
}

/// Assert that `tenant` is the current tenant.
///
/// # Panics
/// Panics when another tenant or no tenant is current, or outside the application.
#[track_caller]
pub fn assert_tenant(tenant: TenantId) {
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
