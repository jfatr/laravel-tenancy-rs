//! Multi-database tenancy: a database (or schema) per tenant, as stancl/tenancy's
//! `DatabaseTenancyBootstrapper`, `DatabaseManager`, `DatabaseConfig` and database jobs.
//!
//! laravel-rust overrides the default connection per *future*
//! ([`laravel::db::using_connection`]), not per context. The tenancy entry points that take a
//! callback — [`run`](crate::run), [`central`](crate::central), the identification middleware and
//! [`InitializeTenancyForJob`](crate::InitializeTenancyForJob) — run it on the tenant's connection.
//! After a bare [`initialize`](crate::initialize), wrap the work in [`scoped`]. Models declared
//! with `#[model(connection = "..")]` always use their own connection; [`TenantModel`]s and
//! [`Domain`](crate::Domain) always use the central connection.

mod config;
mod connections;
mod managers;
mod migrations;

pub use config::{
    CredentialGenerator, DatabaseTenancyConfig, DriverKey, NameGenerator, TenantDatabase,
    connection_fingerprint, driver_of,
};
pub(crate) use connections::refuse_application_connection;
pub use connections::{
    ConnectionLease, TenantConnectionEvicted, lease_connection, register_connection,
};
pub(crate) use managers::statement_with_password;
pub use managers::{
    ALLOWED_PARAMETER_CHARACTERS, ALLOWED_PASSWORD_CHARACTERS, MySqlDatabaseManager,
    PermissionControlledMySqlDatabaseManager, PermissionControlledPostgresDatabaseManager,
    PostgresDatabaseManager, PostgresSchemaManager, SqliteDatabaseManager, TenantDatabaseManager,
    derive_connection, validate_parameter,
};
pub use migrations::{
    MIGRATIONS_TABLE, MigrationStatus, MigrationStep, TenantMigration, TenantMigrations,
    drop_all_tables,
};

use crate::{
    BoxFuture, CurrentTenant, Error, TenancyBootstrapper, TenancyConfig, TenantModel,
    TenantModelHandle, events::tenant_event, run_current,
};
use laravel::{config::app::Environment, db::Connection};
use serde_json::{Map, Value};

/// Hidden context key holding the tenant connection's name.
const CONNECTION: &str = "tenancy.connection";

/// Seeds a tenant database; runs with the tenant current and its connection as default.
pub type TenantSeeder =
    std::sync::Arc<dyn Fn() -> BoxFuture<'static, laravel::Result<()>> + Send + Sync>;

tenant_event!(
    /// A tenant database is about to be created.
    CreatingDatabase
);
tenant_event!(
    /// A tenant database was created.
    DatabaseCreated
);
tenant_event!(
    /// A tenant database is about to be deleted.
    DeletingDatabase
);
tenant_event!(
    /// A tenant database was deleted.
    DatabaseDeleted
);
tenant_event!(
    /// Tenant migrations are about to run.
    MigratingDatabase
);
tenant_event!(
    /// Tenant migrations ran.
    DatabaseMigrated
);
tenant_event!(
    /// A tenant database is about to be seeded.
    SeedingDatabase
);
tenant_event!(
    /// A tenant database was seeded.
    DatabaseSeeded
);
tenant_event!(
    /// Tenant migrations are about to be rolled back.
    RollingBackDatabase
);
tenant_event!(
    /// Tenant migrations were rolled back.
    DatabaseRolledBack
);

/// The name of the current tenant's connection, while [`DatabaseTenancyBootstrapper`] is active.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn tenant_connection_name() -> Option<String> {
    crate::state::get(CONNECTION)
}

/// The current tenant's connection.
///
/// # Errors
/// Returns [`Error::NotInitialized`] when no tenant database is active.
pub fn tenant_connection() -> laravel::Result<Connection> {
    let name = tenant_connection_name().ok_or(Error::NotInitialized)?;
    // Reopens the connection if the cap evicted it since the tenant was initialized, and keeps
    // it registered until the handle (which holds its pools) is taken.
    let _lease = lease_connection(&name);
    laravel::db::connection(&name)
}

/// The central connection's name.
#[must_use]
pub fn central_connection_name() -> String {
    TenancyConfig::for_app(&laravel::config())
        .database
        .central_connection_name()
}

pub(crate) fn uses_database_tenancy() -> bool {
    let app = laravel::config();
    let config = TenancyConfig::for_app(&app);
    let bootstrappers = &config.bootstrappers;
    bootstrappers.contains(DatabaseTenancyBootstrapper::NAME)
        || bootstrappers.contains(crate::rls::PostgresRlsBootstrapper::NAME)
}

/// Whether the registered connection `name` is an in-memory SQLite database, which only this
/// process can open. `false` when no connection has the name.
pub(crate) fn in_memory(name: &str) -> bool {
    laravel::db::manager()
        .configuration(name)
        .is_ok_and(|config| config::in_memory_sqlite(&config.source))
}

/// Whether [`DatabaseTenancyBootstrapper`] gives `tenant` an in-memory SQLite database.
///
/// # Errors
/// Fails when the tenant's database can't be resolved.
pub(crate) fn tenant_database_in_memory(tenant: &CurrentTenant) -> laravel::Result<bool> {
    if !TenancyConfig::for_app(&laravel::config())
        .bootstrappers
        .contains(DatabaseTenancyBootstrapper::NAME)
    {
        return Ok(false);
    }
    let config = TenantDatabase::of(tenant)?.connection_config()?;
    Ok(config::in_memory_sqlite(&config.source))
}

/// Record the tenant connection, for bootstrappers that provide one.
pub(crate) fn set_tenant_connection(name: &str) {
    crate::state::set(CONNECTION, name);
}

/// Forget the tenant connection.
pub(crate) fn forget_tenant_connection() {
    crate::state::forget(CONNECTION);
}

/// Run `future` with the current tenant's connection as the default connection, or the central
/// connection in the central context when database tenancy is configured.
pub async fn scoped<F: Future>(future: F) -> F::Output {
    let connection =
        tenant_connection_name().or_else(|| uses_database_tenancy().then(central_connection_name));
    match connection {
        Some(name) => {
            // Keeps the tenant connection open (and reopens it if evicted) while `future` runs.
            let _lease = lease_connection(&name);
            laravel::db::using_connection(name, future).await
        }
        None => future.await,
    }
}

/// Run `future` on the central connection, as `CentralConnection` models do.
pub async fn on_central<F: Future>(future: F) -> F::Output {
    if uses_database_tenancy() || tenant_connection_name().is_some() {
        laravel::db::using_connection(central_connection_name(), future).await
    } else {
        future.await
    }
}

/// Switches the default connection to the tenant's database, as `DatabaseTenancyBootstrapper`.
///
/// Registers one connection per tenant (`tenant_{key}`), derived from the template connection
/// by the driver's [`TenantDatabaseManager`], and records it in the context. In the `local` and
/// `testing` environments it first checks that the database exists. With
/// [`harden`](Self::harden), it refuses databases that contain the central tenants table.
#[derive(Debug, Clone, Copy, Default)]
pub struct DatabaseTenancyBootstrapper {
    /// Refuse a tenant database that holds the central tenants table.
    pub harden: bool,
}

impl DatabaseTenancyBootstrapper {
    /// The bootstrapper's name.
    pub const NAME: &'static str = "database";

    /// Also verify that the tenant database isn't the central database.
    #[must_use]
    pub const fn harden(mut self) -> Self {
        self.harden = true;
        self
    }
}

impl TenancyBootstrapper for DatabaseTenancyBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let database = TenantDatabase::of(tenant)?;
            if matches!(
                laravel::config().app.env,
                Environment::Local | Environment::Testing
            ) && !database.manager.database_exists(&database).await?
            {
                return Err(Error::TenantDatabaseDoesNotExist(database.name).into());
            }
            let name = database.register()?;
            if self.harden {
                let _lease = lease_connection(&name);
                let table = TenancyConfig::current().model.table;
                let connection = laravel::db::connection(&name)?;
                if connection.schema().has_table(table).await? {
                    return Err(Error::TenantUsesCentralDatabase(database.name).into());
                }
            }
            set_tenant_connection(&name);
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            forget_tenant_connection();
            Ok(())
        })
    }
}

/// Generate and persist the tenant's database name and, for managers that create users, its
/// credentials (`DatabaseConfig::makeCredentials`).
///
/// # Errors
/// Returns [`Error::Unsupported`] when the tenant model can't store internal attributes, or when
/// the model the tenant's copy names isn't known.
pub async fn make_credentials(tenant: &CurrentTenant) -> laravel::Result<CurrentTenant> {
    let config = TenancyConfig::current();
    let database = TenantDatabase::of(tenant)?;
    let mut values = Map::new();
    if tenant.internal("db_name").is_none() {
        values.insert(internal("db_name"), Value::String(database.name.clone()));
    }
    if database.manages_users() {
        if database.username.is_none() {
            let username = (config.database.username_generator)(tenant);
            values.insert(internal("db_username"), Value::String(username));
        }
        if database.password.is_none() {
            let password = (config.database.password_generator)(tenant);
            values.insert(internal("db_password"), Value::String(password));
        }
    }
    if values.is_empty() {
        return Ok(tenant.clone());
    }
    let model = TenantModelHandle::storing(tenant).ok_or(Error::Unsupported(
        "the tenant's model isn't known in this process (call TenantModelHandle::of::<Model>() at \
         boot) or shares its type path with another",
    ))?;
    model.write_internal(tenant.id.clone(), values).await
}

fn internal(key: &str) -> String {
    format!("{}{key}", crate::INTERNAL_PREFIX)
}

/// Create the tenant's database, as the `CreateDatabase` job. Returns `false` when the tenant's
/// internal `create_database` attribute is `false`.
///
/// # Errors
/// Returns [`Error::TenantDatabaseAlreadyExists`] or [`Error::TenantDatabaseUserAlreadyExists`]
/// (unless [`DatabaseTenancyConfig::ignore_existing`] is set), and manager errors.
pub async fn create_database(tenant: &CurrentTenant) -> laravel::Result<bool> {
    CreatingDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    if tenant.internal("create_database") == Some(&Value::Bool(false)) {
        return Ok(false);
    }
    let tenant = make_credentials(tenant).await?;
    let database = TenantDatabase::of(&tenant)?;
    let ignore_existing = TenancyConfig::current().database.ignore_existing;
    if database.manager.database_exists(&database).await? && database.name != ":memory:" {
        if ignore_existing {
            return Ok(true);
        }
        return Err(Error::TenantDatabaseAlreadyExists(database.name).into());
    }
    if database.manages_users() && database.manager.user_exists(&database).await? {
        if ignore_existing {
            return Ok(true);
        }
        return Err(Error::TenantDatabaseUserAlreadyExists(
            database.username.clone().unwrap_or_default(),
        )
        .into());
    }
    database.manager.create_database(&database).await?;
    DatabaseCreated { tenant }.dispatch().await?;
    Ok(true)
}

/// Delete the tenant's database, as the `DeleteDatabase` job. Skipped when the tenant's
/// internal `create_database` attribute is `false`.
///
/// # Errors
/// Returns manager errors.
pub async fn delete_database(tenant: &CurrentTenant) -> laravel::Result<()> {
    if tenant.internal("create_database") == Some(&Value::Bool(false)) {
        return Ok(());
    }
    DeletingDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let database = TenantDatabase::of(tenant)?;
    database.purge();
    database.manager.delete_database(&database).await?;
    DatabaseDeleted {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Runs `work` with `tenant` current ([`run_current`]), as the model its copy names.
async fn with_tenant_connection<T, F>(tenant: &CurrentTenant, work: F) -> laravel::Result<T>
where
    F: AsyncFnOnce(Connection) -> laravel::Result<T>,
{
    let database = TenantDatabase::of(tenant)?;
    let name = database.register()?;
    let _lease = lease_connection(&name);
    let connection = laravel::db::connection(&name)?;
    Box::pin(run_current(tenant.clone(), async || {
        laravel::db::using_connection(name.clone(), work(connection)).await
    }))
    .await?
}

/// Run the configured [`TenantMigrations`] in the tenant's database, as the `MigrateDatabase`
/// job / `tenants:migrate`. Returns the migrations that ran.
///
/// # Errors
/// Returns migration errors.
pub async fn migrate_database(tenant: &CurrentTenant) -> laravel::Result<Vec<&'static str>> {
    MigratingDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let migrations = TenancyConfig::current().database.migrations;
    let ran = with_tenant_connection(tenant, async |connection| {
        migrations.migrate(&connection).await
    })
    .await?;
    DatabaseMigrated {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    Ok(ran)
}

/// Drop every table and run every migration in the tenant's database (`tenants:migrate-fresh`).
///
/// # Errors
/// Returns migration errors.
pub async fn migrate_fresh_database(tenant: &CurrentTenant) -> laravel::Result<Vec<&'static str>> {
    MigratingDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let migrations = TenancyConfig::current().database.migrations;
    let ran = with_tenant_connection(tenant, async |connection| {
        migrations.fresh(&connection).await
    })
    .await?;
    DatabaseMigrated {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    Ok(ran)
}

/// Roll back tenant migrations (`tenants:rollback`). See [`TenantMigrations::rollback`].
///
/// # Errors
/// Returns migration errors.
pub async fn rollback_database(
    tenant: &CurrentTenant,
    batches: usize,
    steps: Option<usize>,
) -> laravel::Result<Vec<String>> {
    RollingBackDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let migrations = TenancyConfig::current().database.migrations;
    let reverted = with_tenant_connection(tenant, async |connection| {
        migrations.rollback(&connection, batches, steps).await
    })
    .await?;
    DatabaseRolledBack {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    Ok(reverted)
}

/// Run the configured [`TenantSeeder`] with the tenant current, as the `SeedDatabase` job /
/// `tenants:seed`. Does nothing without a seeder.
///
/// # Errors
/// Returns the seeder's error.
pub async fn seed_database(tenant: &CurrentTenant) -> laravel::Result<()> {
    let Some(seeder) = TenancyConfig::current().database.seeder else {
        return Ok(());
    };
    SeedingDatabase {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    with_tenant_connection(tenant, async |_| seeder().await).await?;
    DatabaseSeeded {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Convenience for [`create_database`] with a model.
///
/// # Errors
/// See [`create_database`].
pub async fn create_database_for<T: TenantModel>(tenant: &T) -> laravel::Result<bool> {
    create_database(&tenant.to_current()?).await
}
