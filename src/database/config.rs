//! Per-tenant database settings, as stancl/tenancy's `DatabaseConfig`.

use super::TenantDatabaseManager;
use crate::{CurrentTenant, Error, TenancyConfig};
use laravel::{
    config::database::{ConnectionConfig, Host, Source},
    db::{AnyConnection, Driver},
};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock},
};

/// The fingerprint and source text each tenant connection was registered with, by name.
fn registrations() -> &'static Mutex<HashMap<String, (u64, String)>> {
    static REGISTRATIONS: OnceLock<Mutex<HashMap<String, (u64, String)>>> = OnceLock::new();
    REGISTRATIONS.get_or_init(Mutex::default)
}

/// FNV-1a over the parts, each followed by a separator: stable across runs and Rust versions.
fn fnv<'a>(parts: impl IntoIterator<Item = &'a str>) -> u64 {
    parts
        .into_iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, part| {
            part.bytes().chain([0xff]).fold(hash, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
            })
        })
}

/// A fingerprint of everything that decides where and how a connection connects: the source
/// (URL text, or the typed options with their credentials; `ConnectionConfig`'s own `Debug`
/// redacts them), the init SQL, the pool settings and the replica endpoints.
#[must_use]
pub fn connection_fingerprint(config: &ConnectionConfig) -> u64 {
    let source = source_text(config);
    let init: Vec<&str> = config
        .init_sql
        .iter()
        .map(laravel::db::sqlx::SqlStr::as_str)
        .collect();
    let pool = format!(
        "{} {} {:?} {:?} {:?} {}",
        config.max_connections,
        config.time_precision,
        config.acquire_timeout,
        config.idle_timeout,
        config.max_lifetime,
        config.sticky,
    );
    // Hosts' Debug redacts URLs: hash their real text.
    let hosts: Vec<String> = [("read", &config.read), ("write", &config.write)]
        .into_iter()
        .flat_map(|(role, endpoint)| {
            endpoint.iter().flat_map(move |endpoint| {
                endpoint.hosts.iter().map(move |host| match host {
                    Host::Url(url) => format!("{role} url {url}"),
                    Host::Address(address) => format!("{role} address {address}"),
                })
            })
        })
        .collect();
    fnv([source.as_str(), pool.as_str()]
        .into_iter()
        .chain(init)
        .chain(hosts.iter().map(String::as_str)))
}

/// The source's real text: the URL, or the typed options with their credentials.
fn source_text(config: &ConnectionConfig) -> String {
    #[allow(unreachable_patterns)]
    match &config.source {
        Source::Url(url) => url.clone(),
        #[cfg(feature = "database-sqlite")]
        Source::Sqlite(options) => format!("{options:?}"),
        #[cfg(feature = "database-postgres")]
        Source::Postgres(options) => format!("{options:?}"),
        #[cfg(feature = "database-mysql")]
        Source::MySql(options) | Source::MariaDb(options) => format!("{options:?}"),
        other => format!("{other:?}"),
    }
}

/// An in-memory SQLite database lives only in its connections: replacing its pools would
/// destroy it.
pub(crate) fn in_memory_sqlite(source: &Source) -> bool {
    #[cfg(feature = "database-sqlite")]
    {
        use laravel::db::sqlx::sqlite::SqliteConnectOptions;
        use std::str::FromStr;
        // Decide as the driver opens the source: only SQLite sources, parsed the way the
        // framework parses them.
        let options = match source {
            Source::Url(url) if url.starts_with("sqlite:") => {
                SqliteConnectOptions::from_str(url).ok()
            }
            Source::Sqlite(options) => Some(options.clone()),
            _ => None,
        };
        options.is_some_and(|options| {
            // SQLite opens a database named `:memory:` in memory even when sqlx's flag is off,
            // as for `sqlite://%3Amemory%3A`.
            if options.get_filename() == std::path::Path::new(":memory:") {
                return true;
            }
            // sqlx exposes its flag only through Debug; `filename` is the first field and
            // `in_memory` the second, so the flag is read right after the filename and text
            // inside a path can't fake it.
            #[expect(
                clippy::unnecessary_debug_formatting,
                reason = "must match the escaped, quoted filename sqlx's Debug prints"
            )]
            let expected = format!(
                "SqliteConnectOptions {{ filename: {:?}, in_memory: true,",
                options.get_filename()
            );
            format!("{options:?}").starts_with(&expected)
        })
    }
    #[cfg(not(feature = "database-sqlite"))]
    {
        let _ = source;
        false
    }
}

/// Register `config` under `name` unless the same configuration is already registered there;
/// otherwise `add_connection` replaces the entry and closes its old pools. Tenant database and
/// RLS connections register through it, so a changed template or tenant setting takes effect.
///
/// An in-memory SQLite database is kept as long as its source is the same, whatever else
/// changed, because replacing its pools would destroy its only copy.
pub fn register_connection(name: &str, config: ConnectionConfig) {
    let manager = laravel::db::manager();
    let fingerprint = connection_fingerprint(&config);
    let source = source_text(&config);
    let mut registered = registrations()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let exists = manager
        .connection_names()
        .iter()
        .any(|existing| existing == name);
    let keep = exists
        && registered
            .get(name)
            .is_some_and(|(previous, previous_source)| {
                *previous == fingerprint
                    || (in_memory_sqlite(&config.source) && *previous_source == source)
            });
    if !keep {
        manager.add_connection(name.to_owned(), config);
        registered.insert(name.to_owned(), (fingerprint, source));
    }
}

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
        format!("tenant_{}", self.tenant.id)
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
    ///
    /// The registration is redone when the tenant's database name, template connection or
    /// credentials changed since it was registered; `add_connection` replaces the entry and
    /// closes its old pools.
    pub fn register(&self) -> laravel::Result<String> {
        let name = self.connection_name();
        register_connection(&name, self.connection_config()?);
        Ok(name)
    }

    /// Close and forget the tenant's connection pool, as `DB::purge('tenant')`.
    pub fn purge(&self) {
        let manager = laravel::db::manager();
        let name = self.connection_name();
        if manager.connection_names().contains(&name) {
            manager.remove_connection(&name);
        }
        registrations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&name);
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

#[cfg(all(test, feature = "database-sqlite"))]
mod tests {
    use super::in_memory_sqlite;
    use laravel::config::database::Source;

    #[test]
    fn in_memory_sqlite_follows_sqlx() {
        for url in [
            "sqlite::memory:",
            "sqlite://:memory:?cache=shared",
            "sqlite://?mode=memory",
            "sqlite:file:_tenancy_inmemory_x?mode=memory&cache=shared",
            "sqlite://%3Amemory%3A",
        ] {
            assert!(in_memory_sqlite(&Source::Url(url.into())), "{url}");
        }
        for url in [
            "sqlite:///tmp/mode=memory/tenant.sqlite?mode=rw",
            "sqlite:///tmp/in_memory: true/tenant.sqlite?mode=rw",
            "sqlite://tenant.sqlite",
            "postgres://localhost/app",
            "postgres://tenant:secret@localhost/tenant_db?mode=memory",
        ] {
            assert!(!in_memory_sqlite(&Source::Url(url.into())), "{url}");
        }
    }
}
