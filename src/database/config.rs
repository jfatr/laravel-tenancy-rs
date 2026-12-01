//! Per-tenant database settings, as stancl/tenancy's `DatabaseConfig`.

use super::TenantDatabaseManager;
use crate::{CurrentTenant, Error, TenancyConfig};
use laravel::{
    config::database::{ConnectionConfig, Source},
    db::{AnyConnection, Driver},
};
use std::{collections::BTreeMap, fmt, path::PathBuf, sync::Arc};

/// Generates a tenant database (or schema) name.
pub type NameGenerator = Arc<dyn Fn(&CurrentTenant, Driver) -> String + Send + Sync>;
/// Generates credentials for permission-controlled managers.
pub type CredentialGenerator = Arc<dyn Fn(&CurrentTenant) -> String + Send + Sync>;

/// Multi-database settings, the `database` section of stancl/tenancy's config.
#[derive(Clone)]
pub struct DatabaseTenancyConfig {
    /// The central connection that stores tenants and domains. `None` uses the application's
    /// default connection as configured at boot (`DB_CONNECTION`).
    pub central_connection: Option<String>,
    /// The connection tenant connections are derived from. `None` uses the central connection.
    /// A tenant's internal `db_connection` attribute overrides it.
    pub template_tenant_connection: Option<String>,
    /// Prefix of generated database names.
    pub prefix: String,
    /// Suffix of generated database names (`.sqlite` is added for SQLite when empty).
    pub suffix: String,
    /// Directory of SQLite tenant databases. `None` uses `{base_path}/database`.
    pub sqlite_path: Option<PathBuf>,
    /// Managers by driver. Defaults: SQLite files, PostgreSQL databases, MySQL/MariaDB databases.
    pub managers: BTreeMap<DriverKey, Arc<dyn TenantDatabaseManager>>,
    /// Overrides the generated database name.
    pub name_generator: Option<NameGenerator>,
    /// Generates usernames for managers that create database users.
    pub username_generator: CredentialGenerator,
    /// Generates passwords for managers that create database users.
    pub password_generator: CredentialGenerator,
    /// Migrations of every tenant database.
    pub migrations: super::TenantMigrations,
    /// Seeds tenant databases.
    pub seeder: Option<super::TenantSeeder>,
    /// Treat an existing database or user as created instead of failing (`CreateDatabase::$ignoreExisting`).
    pub ignore_existing: bool,
}

/// A [`Driver`] usable as a map key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DriverKey {
    /// SQLite.
    Sqlite,
    /// PostgreSQL.
    Postgres,
    /// MySQL.
    MySql,
    /// MariaDB.
    MariaDb,
}

impl From<Driver> for DriverKey {
    fn from(driver: Driver) -> Self {
        match driver {
            Driver::Sqlite => Self::Sqlite,
            Driver::Postgres => Self::Postgres,
            Driver::MySql => Self::MySql,
            Driver::MariaDb => Self::MariaDb,
        }
    }
}

impl Default for DatabaseTenancyConfig {
    fn default() -> Self {
        let mut managers: BTreeMap<DriverKey, Arc<dyn TenantDatabaseManager>> = BTreeMap::new();
        managers.insert(DriverKey::Sqlite, Arc::new(super::SqliteDatabaseManager));
        managers.insert(
            DriverKey::Postgres,
            Arc::new(super::PostgresDatabaseManager),
        );
        managers.insert(
            DriverKey::MySql,
            Arc::new(super::MySqlDatabaseManager::default()),
        );
        managers.insert(
            DriverKey::MariaDb,
            Arc::new(super::MySqlDatabaseManager::default()),
        );
        Self {
            central_connection: None,
            template_tenant_connection: None,
            prefix: "tenant".into(),
            suffix: String::new(),
            sqlite_path: None,
            managers,
            name_generator: None,
            username_generator: Arc::new(|_| laravel::str::random(16)),
            password_generator: Arc::new(|_| laravel::str::random(32)),
            migrations: super::TenantMigrations::default(),
            seeder: None,
            ignore_existing: false,
        }
    }
}

impl DatabaseTenancyConfig {
    /// Use `manager` for every connection of `driver`.
    #[must_use]
    pub fn manager(mut self, driver: Driver, manager: impl TenantDatabaseManager) -> Self {
        self.managers.insert(driver.into(), Arc::new(manager));
        self
    }

    /// Set the tenant migrations.
    #[must_use]
    pub fn migrations(mut self, migrations: super::TenantMigrations) -> Self {
        self.migrations = migrations;
        self
    }

    /// Set the tenant seeder.
    #[must_use]
    pub fn seeder<F, Fut>(mut self, seeder: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        self.seeder = Some(Arc::new(move || Box::pin(seeder())));
        self
    }

    /// The central connection's name.
    #[must_use]
    pub fn central_connection_name(&self) -> String {
        self.central_connection
            .clone()
            .unwrap_or_else(|| laravel::config().database.default.clone())
    }
}

impl fmt::Debug for DatabaseTenancyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseTenancyConfig")
            .field("central_connection", &self.central_connection)
            .field(
                "template_tenant_connection",
                &self.template_tenant_connection,
            )
            .field("prefix", &self.prefix)
            .field("suffix", &self.suffix)
            .field("sqlite_path", &self.sqlite_path)
            .field("migrations", &self.migrations)
            .field("ignore_existing", &self.ignore_existing)
            .field("managers", &self.managers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// The database of one tenant: its name, credentials, template connection and manager.
#[derive(Clone)]
pub struct TenantDatabase {
    /// The tenant.
    pub tenant: CurrentTenant,
    /// Database name (or schema name for schema managers, or file name for SQLite).
    pub name: String,
    /// Username for permission-controlled managers.
    pub username: Option<String>,
    /// Password for permission-controlled managers.
    pub password: Option<String>,
    /// The template connection's name.
    pub template: String,
    /// The template connection's configuration.
    pub template_config: ConnectionConfig,
    /// The template connection's driver.
    pub driver: Driver,
    /// The manager for the template's driver.
    pub manager: Arc<dyn TenantDatabaseManager>,
    /// Directory of SQLite databases.
    pub sqlite_path: PathBuf,
}

impl fmt::Debug for TenantDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantDatabase")
            .field("tenant", &self.tenant.id)
            .field("name", &self.name)
            .field("username", &self.username)
            .field("template", &self.template)
            .field("driver", &self.driver)
            .finish_non_exhaustive()
    }
}

impl TenantDatabase {
    /// Resolve the database settings of `tenant` from its internal attributes (`tenancy_db_name`,
    /// `tenancy_db_username`, `tenancy_db_password`, `tenancy_db_connection`) and the configuration.
    ///
    /// # Errors
    /// Fails when the template connection doesn't exist or no manager handles its driver.
    pub fn of(tenant: &CurrentTenant) -> laravel::Result<Self> {
        let config = TenancyConfig::current().database;
        let template = tenant
            .internal("db_connection")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
            .or_else(|| config.template_tenant_connection.clone())
            .unwrap_or_else(|| config.central_connection_name());
        let template_config = laravel::db::manager().configuration(&template)?;
        let driver = driver_of(&template_config);
        let manager = config
            .managers
            .get(&driver.into())
            .cloned()
            .ok_or(Error::DatabaseManagerNotRegistered(driver.to_string()))?;
        let name = tenant
            .internal("db_name")
            .and_then(|value| value.as_str())
            .map_or_else(|| generate_name(&config, tenant, driver), str::to_owned);
        let sqlite_path = config
            .sqlite_path
            .clone()
            .unwrap_or_else(|| laravel::config().app.base_path.join("database"));
        Ok(Self {
            name,
            username: internal_string(tenant, "db_username"),
            password: internal_string(tenant, "db_password"),
            tenant: tenant.clone(),
            template,
            template_config,
            driver,
            manager,
            sqlite_path,
        })
    }

    /// The name of the application connection registered for this tenant.
    #[must_use]
    pub fn connection_name(&self) -> String {
        format!("tenant_{}", self.tenant.id.simple())
    }

    /// The configuration of the tenant's connection.
    ///
    /// # Errors
    /// Fails when the manager can't derive it, for example for an invalid database name.
    pub fn connection_config(&self) -> laravel::Result<ConnectionConfig> {
        self.manager
            .make_connection_config(self.template_config.clone(), self)
    }

    /// A connection to the template's server, outside any open transaction, for statements such
    /// as `CREATE DATABASE`.
    ///
    /// # Errors
    /// Fails when the template connection isn't registered.
    pub fn host(&self) -> laravel::Result<AnyConnection> {
        Ok(laravel::db::connection(&self.template)?.outside_transaction())
    }

    /// Register the tenant's connection with the database manager (replacing an older
    /// registration) and return its name.
    ///
    /// # Errors
    /// See [`connection_config`](Self::connection_config).
    pub fn register(&self) -> laravel::Result<String> {
        let name = self.connection_name();
        let manager = laravel::db::manager();
        if !manager.connection_names().contains(&name) {
            manager.add_connection(name.clone(), self.connection_config()?);
        }
        Ok(name)
    }

    /// Close and forget the tenant's connection pool, as `DB::purge('tenant')`.
    pub fn purge(&self) {
        let manager = laravel::db::manager();
        let name = self.connection_name();
        if manager.connection_names().contains(&name) {
            manager.remove_connection(&name);
        }
    }

    /// Whether the manager creates a database user for the tenant.
    #[must_use]
    pub fn manages_users(&self) -> bool {
        self.manager.manages_users()
    }
}

fn internal_string(tenant: &CurrentTenant, key: &str) -> Option<String> {
    tenant
        .internal(key)
        .and_then(|value| value.as_str())
        .map(str::to_owned)
}

fn generate_name(config: &DatabaseTenancyConfig, tenant: &CurrentTenant, driver: Driver) -> String {
    if let Some(generator) = &config.name_generator {
        return generator(tenant, driver);
    }
    let suffix = if config.suffix.is_empty() && driver == Driver::Sqlite {
        ".sqlite"
    } else {
        &config.suffix
    };
    format!("{}{}{suffix}", config.prefix, tenant.id)
}

/// The driver a connection configuration connects with.
#[must_use]
pub fn driver_of(config: &ConnectionConfig) -> Driver {
    match &config.source {
        Source::Url(url) => {
            let scheme = url.split(':').next().unwrap_or_default();
            match scheme {
                "sqlite" => Driver::Sqlite,
                "mysql" => Driver::MySql,
                "mariadb" => Driver::MariaDb,
                _ => Driver::Postgres,
            }
        }
        #[cfg(feature = "database-sqlite")]
        Source::Sqlite(_) => Driver::Sqlite,
        #[cfg(feature = "database-postgres")]
        Source::Postgres(_) => Driver::Postgres,
        #[cfg(feature = "database-mysql")]
        Source::MySql(_) => Driver::MySql,
        #[cfg(feature = "database-mysql")]
        Source::MariaDb(_) => Driver::MariaDb,
        #[allow(unreachable_patterns)]
        _ => Driver::Postgres,
    }
}
