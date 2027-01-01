//! Per-tenant database settings, as stancl/tenancy's `DatabaseConfig`.

use super::TenantDatabaseManager;
use crate::{CurrentTenant, Error, TenancyConfig};
use laravel::{
    config::database::{ConnectionConfig, Host, Source},
    db::{Connection, Driver},
};
use std::{borrow::Cow, collections::BTreeMap, fmt, fmt::Write as _, path::PathBuf, sync::Arc};

/// FNV-1a over the parts, each followed by a separator: stable across runs and Rust versions.
struct Fingerprint(u64);

impl Fingerprint {
    fn byte(&mut self, byte: u8) {
        self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }

    fn part(&mut self, part: fmt::Arguments<'_>) {
        let _ = self.write_fmt(part);
        self.byte(0xff);
    }
}

impl fmt::Write for Fingerprint {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for byte in text.bytes() {
            self.byte(byte);
        }
        Ok(())
    }
}

/// A fingerprint of everything that decides where and how a connection connects: the source
/// (URL text, or the typed options with their credentials; `ConnectionConfig`'s own `Debug`
/// redacts them), the init SQL, the pool settings, the replica endpoints and whether a
/// [`password_provider`](ConnectionConfig::password_provider) is set. A provider is an opaque
/// closure, so replacing one provider by another leaves the fingerprint unchanged.
#[must_use]
pub fn connection_fingerprint(config: &ConnectionConfig) -> u64 {
    fingerprint_with_source(config, &source_text(config))
}

pub(super) fn fingerprint_with_source(config: &ConnectionConfig, source: &str) -> u64 {
    let mut hash = Fingerprint(0xcbf2_9ce4_8422_2325);
    hash.part(format_args!("{source}"));
    hash.part(format_args!(
        "{} {} {:?} {:?} {:?} {} password_provider={}",
        config.max_connections,
        config.time_precision,
        config.acquire_timeout,
        config.idle_timeout,
        config.max_lifetime,
        config.sticky,
        config.password_provider.is_some(),
    ));
    for sql in &config.init_sql {
        hash.part(format_args!("{}", sql.as_str()));
    }
    // Hosts' Debug redacts URLs: hash their real text.
    for (role, endpoint) in [("read", &config.read), ("write", &config.write)] {
        for host in endpoint.iter().flat_map(|endpoint| &endpoint.hosts) {
            match host {
                Host::Url(url) => hash.part(format_args!("{role} url {url}")),
                Host::Address(address) => hash.part(format_args!("{role} address {address}")),
            }
        }
    }
    hash.0
}

/// The source's real text: the URL, or the typed options with their credentials.
pub(super) fn source_text(config: &ConnectionConfig) -> Cow<'_, str> {
    #[allow(unreachable_patterns)]
    match &config.source {
        Source::Url(url) => Cow::Borrowed(url),
        #[cfg(feature = "database-sqlite")]
        Source::Sqlite(options) => format!("{options:?}").into(),
        // The options' Debug redacts the password and leaves fields out: list them all.
        #[cfg(feature = "database-postgres")]
        Source::Postgres(options) => format!(
            "postgres {:?} {} {:?} {:?} {:?} {:?} {} {:?} {:?} {:?} {:?} {:?} {}",
            options.host,
            options.port,
            options.socket,
            options.username,
            options.password,
            options.database,
            options.ssl_mode,
            options.ssl_root_cert,
            options.ssl_client_cert,
            options.ssl_client_key,
            options.application_name,
            options.options,
            options.statement_cache_capacity,
        )
        .into(),
        #[cfg(feature = "database-mysql")]
        Source::MySql(options) | Source::MariaDb(options) => format!(
            "{} {:?} {} {:?} {:?} {:?} {:?} {} {:?} {:?} {:?} {:?} {}",
            // The same options open MySQL or MariaDB, which compile SQL differently.
            if matches!(config.source, Source::MariaDb(_)) {
                "mariadb"
            } else {
                "mysql"
            },
            options.host,
            options.port,
            options.socket,
            options.username,
            options.password,
            options.database,
            options.ssl_mode,
            options.ssl_root_cert,
            options.ssl_client_cert,
            options.ssl_client_key,
            options.charset,
            options.statement_cache_capacity,
        )
        .into(),
        other => format!("{other:?}").into(),
    }
}

/// An in-memory SQLite database lives only in its connections: replacing its pools would
/// destroy it.
///
/// A relative `file:` filename whose URI SQLite would open in memory (`file::memory:`,
/// `?mode=memory`, `?vfs=memdb`) always counts as in-memory, whatever base path the database
/// manager joins it to: the manager's base path can't be read (laravel-rust doesn't expose it),
/// and only under an empty one does SQLite see the name as a URI. Under any other base path
/// such a name is a file on disk, which is then protected like an in-memory database and kept
/// out of the cap: a known limitation, chosen so that no in-memory database is ever closed.
pub(crate) fn in_memory_sqlite(source: &Source) -> bool {
    #[cfg(feature = "database-sqlite")]
    {
        sqlite_source(source).is_some_and(|sqlite| {
            if sqlite.driver_in_memory() {
                return true;
            }
            // Otherwise SQLite opens the name the database manager passes, as a URI when it starts
            // with `file:`. The manager joins every relative name other than `:memory:` to its base
            // path, which keeps a `file:` name a URI only under an empty base path; that path can't
            // be known here, so such a name is read as the URI it would be, and an absolute name is
            // never a `file:` URI.
            sqlite.filename.to_str().is_some_and(sqlite_uri_in_memory)
        })
    }
    #[cfg(not(feature = "database-sqlite"))]
    {
        let _ = source;
        false
    }
}

/// A SQLite source as laravel-rust's driver reads it.
struct SqliteSource {
    filename: PathBuf,
    /// The options' `in_memory` flag, which laravel-rust's pool keys its protection of the
    /// database's only connection on.
    in_memory: bool,
    shared_cache: bool,
}

impl SqliteSource {
    /// Whether the driver opens it in memory: its flag is set or its file name is `:memory:`,
    /// as for `sqlite://%3Amemory%3A`.
    fn driver_in_memory(&self) -> bool {
        self.in_memory || self.filename == std::path::Path::new(":memory:")
    }
}

/// The source's SQLite options, parsed the way the framework parses them (`None` for other
/// drivers and for URLs it rejects).
fn sqlite_source(source: &Source) -> Option<SqliteSource> {
    #[cfg(feature = "database-sqlite")]
    {
        match source {
            Source::Url(url) => url.strip_prefix("sqlite:").and_then(parse_sqlite_url).map(
                |(filename, in_memory, shared_cache)| SqliteSource {
                    filename,
                    in_memory,
                    shared_cache,
                },
            ),
            Source::Sqlite(options) => Some(SqliteSource {
                filename: options.filename.clone(),
                in_memory: options.in_memory,
                shared_cache: options.shared_cache,
            }),
            _ => None,
        }
    }
    #[cfg(not(feature = "database-sqlite"))]
    {
        let _ = source;
        None
    }
}

/// A `sqlite:` URL's file name, in-memory flag and shared-cache flag as laravel-rust parses them
/// (`None` when it rejects the URL): the part before `?`, without a leading `//`, is the
/// percent-decoded file name, in memory when empty or `:memory:`; the form-urlencoded query
/// applies in order, `mode=memory` switching to memory and `mode=ro` back off it, and the last
/// `cache` deciding the cache.
#[cfg(feature = "database-sqlite")]
fn parse_sqlite_url(rest: &str) -> Option<(PathBuf, bool, bool)> {
    use laravel::config::database::{SqliteJournalMode, SqliteSynchronous};
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    let path = path.strip_prefix("//").unwrap_or(path);
    let mut shared_cache = false;
    let (mut filename, mut in_memory) = if path.is_empty() || path == ":memory:" {
        (PathBuf::from(":memory:"), true)
    } else {
        (PathBuf::from(percent_decode(path, false)), false)
    };
    for parameter in query.split('&').filter(|parameter| !parameter.is_empty()) {
        let (key, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        let value = percent_decode(value, true);
        let valid = match percent_decode(key, true).as_str() {
            "mode" => match value.as_str() {
                "ro" => {
                    in_memory = false;
                    true
                }
                "memory" => {
                    in_memory = true;
                    filename = PathBuf::from(":memory:");
                    true
                }
                mode => ["rw", "rwc"].contains(&mode),
            },
            "cache" => match value.as_str() {
                "shared" => {
                    shared_cache = true;
                    true
                }
                "private" => {
                    shared_cache = false;
                    true
                }
                _ => false,
            },
            "journal_mode" => value.parse::<SqliteJournalMode>().is_ok(),
            "synchronous" => value.parse::<SqliteSynchronous>().is_ok(),
            "busy_timeout" => value.parse::<u64>().is_ok(),
            "foreign_keys" => ["1", "true", "on", "yes", "0", "false", "off", "no"]
                .contains(&value.to_ascii_lowercase().as_str()),
            "statement_cache_capacity" => value.parse::<usize>().is_ok(),
            _ => true,
        };
        if !valid {
            return None;
        }
    }
    Some((filename, in_memory, shared_cache))
}

/// Prepare an in-memory SQLite tenant source the way laravel-rust needs it.
///
/// Fails for a read or write endpoint that is an in-memory SQLite database, and for an in-memory
/// source with a shared cache, which the driver opens as
/// `file::memory:?cache=shared` whatever its name: one database for the whole process. Sets the
/// `in_memory` flag on a source the driver opens in memory by its `:memory:` file name alone,
/// because laravel-rust's pool only protects a flagged database's connection (a dropped
/// transaction is rolled back instead of the connection closed). Gives every in-memory source a
/// single connection that never expires, the database's only copy.
fn prepare_in_memory_sqlite(config: &mut ConnectionConfig, tenant: &str) -> laravel::Result<()> {
    // laravel-rust opens a read or write endpoint's URL instead of the source: an in-memory
    // endpoint would be a database of its own (or the process-wide one), out of reach of the
    // checks below, which judge the source.
    let source_in_memory = in_memory_sqlite(&config.source);
    for (role, endpoint) in [("read", &config.read), ("write", &config.write)] {
        // Any endpoint, even one without hosts (which opens the source), gets a pool of its own.
        if source_in_memory && endpoint.is_some() {
            return Err(Error::InvalidDatabaseParameter(format!(
                "tenant `{tenant}`: an in-memory SQLite database can't have a {role} endpoint: \
                 laravel-rust would open it in a pool of its own, a separate database"
            ))
            .into());
        }
        for host in endpoint.iter().flat_map(|endpoint| &endpoint.hosts) {
            if let Host::Url(url) = host
                && in_memory_sqlite(&Source::Url(url.clone()))
            {
                return Err(Error::InvalidDatabaseParameter(format!(
                    "tenant `{tenant}`: the {role} endpoint is an in-memory SQLite database, \
                     which can't be a replica: give the in-memory database as the source"
                ))
                .into());
            }
        }
    }
    if let Some(sqlite) = sqlite_source(&config.source)
        && sqlite.driver_in_memory()
    {
        if sqlite.shared_cache {
            return Err(Error::InvalidDatabaseParameter(format!(
                "tenant `{tenant}`: an in-memory SQLite source with a shared cache is one \
                 database for the whole process since laravel-rust 0.3, so tenants would share it: \
                 use `sqlite::memory:`"
            ))
            .into());
        }
        if !sqlite.in_memory {
            match &mut config.source {
                Source::Url(url) => {
                    // laravel-rust applies the query in order: a last `mode=memory` sets the flag.
                    url.push(if url.contains('?') { '&' } else { '?' });
                    url.push_str("mode=memory");
                }
                #[cfg(feature = "database-sqlite")]
                Source::Sqlite(options) => options.in_memory = true,
                _ => {}
            }
        }
    }
    if in_memory_sqlite(&config.source) {
        config.max_connections = 1;
        config.idle_timeout = None;
        config.max_lifetime = None;
    }
    Ok(())
}

/// Whether SQLite opens `filename` in memory, as laravel-rust's bundled SQLite (built with
/// `SQLITE_USE_URI`) reads it: a `file:` URI
/// whose path is `:memory:`, or whose last `mode` is `memory` or last `vfs` is `memdb`. Parsed
/// as `sqlite3ParseUri` does: the URI ends at the first `#`, and the path, keys and values are
/// percent-decoded.
#[cfg(feature = "database-sqlite")]
fn sqlite_uri_in_memory(filename: &str) -> bool {
    let Some(uri) = filename.strip_prefix("file:") else {
        return false;
    };
    let uri = uri.split_once('#').map_or(uri, |(uri, _)| uri);
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    if percent_decode(path, false) == ":memory:" {
        return true;
    }
    let (mut mode, mut vfs) = (None, None);
    for parameter in query.split('&').filter(|parameter| !parameter.is_empty()) {
        let (key, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        match percent_decode(key, false).as_str() {
            "mode" => mode = Some(percent_decode(value, false)),
            "vfs" => vfs = Some(percent_decode(value, false)),
            _ => {}
        }
    }
    mode.as_deref() == Some("memory") || vfs.as_deref() == Some("memdb")
}

/// Decode `%HH` escapes (and `+` as a space when `plus` is set, as form-urlencoded does);
/// invalid escapes stay as they are.
#[cfg(feature = "database-sqlite")]
fn percent_decode(text: &str, plus: bool) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escape = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(byte) = escape {
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(if plus && bytes[index] == b'+' {
                b' '
            } else {
                bytes[index]
            });
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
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
    /// The most tenant connections kept open at once (`TENANCY_MAX_OPEN_CONNECTIONS`). `None`
    /// (the default) keeps every tenant connection registered until its configuration changes.
    /// Beyond the cap, the least recently used connection that no scope is using is closed; see
    /// [`register_connection`](super::register_connection).
    pub max_open_connections: Option<usize>,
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
            max_open_connections: None,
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

    /// Keep at most `max` tenant connections open, closing the least recently used idle one
    /// beyond it. `None` removes the cap.
    #[must_use]
    pub const fn max_open_connections(mut self, max: Option<usize>) -> Self {
        self.max_open_connections = max;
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
            .field("max_open_connections", &self.max_open_connections)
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
    /// Fails when the template connection doesn't exist or no manager handles its driver, and when
    /// the tenant's [`connection_name`](Self::connection_name) is a connection of the application,
    /// which registering or purging it would replace or remove for every tenant.
    pub fn of(tenant: &CurrentTenant) -> laravel::Result<Self> {
        let app = laravel::config();
        let tenancy = TenancyConfig::for_app(&app);
        let config = &tenancy.database;
        let connection = connection_name(&tenant.id);
        if connection == config.central_connection_name()
            || config.template_tenant_connection.as_ref() == Some(&connection)
        {
            return Err(super::connections::application_connection(
                &tenant.id,
                &connection,
            ));
        }
        super::connections::refuse_application_connection(&tenant.id, &connection)?;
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
            .map_or_else(|| generate_name(config, tenant, driver), str::to_owned);
        let sqlite_path = config
            .sqlite_path
            .clone()
            .unwrap_or_else(|| app.app.base_path.join("database"));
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
        connection_name(&self.tenant.id)
    }

    /// The configuration of the tenant's connection.
    ///
    /// # Errors
    /// Fails when the manager can't derive it, for example for an invalid database name, and
    /// for an in-memory SQLite source with a shared cache: laravel-rust opens every such source
    /// as one database for the whole process, which tenants would share.
    ///
    /// An in-memory SQLite database lives in its connections (a private one in each physical
    /// connection), so whatever the manager returned, its pool keeps a single connection that
    /// never expires, and its source carries the `in_memory` flag laravel-rust's pool protects
    /// that connection by.
    pub fn connection_config(&self) -> laravel::Result<ConnectionConfig> {
        let mut config = self
            .manager
            .make_connection_config(self.template_config.clone(), self)?;
        prepare_in_memory_sqlite(&mut config, &self.tenant.id)?;
        Ok(config)
    }

    /// A connection to the template's server, outside any open transaction, for statements such
    /// as `CREATE DATABASE`.
    ///
    /// # Errors
    /// Fails when the template connection isn't registered.
    pub fn host(&self) -> laravel::Result<Connection> {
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
        super::register_connection(&name, self.connection_config()?);
        Ok(name)
    }

    /// Close and forget the tenant's connection pool, as `DB::purge('tenant')`.
    pub fn purge(&self) {
        let manager = laravel::db::manager();
        let name = self.connection_name();
        if manager.connection_names().contains(&name) {
            manager.remove_connection(&name);
        }
        super::connections::forget_connection(&name);
    }

    /// Whether the manager creates a database user for the tenant.
    #[must_use]
    pub fn manages_users(&self) -> bool {
        self.manager.manages_users()
    }
}

fn connection_name(tenant: &str) -> String {
    format!("tenant_{tenant}")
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
    use laravel::config::database::{Source, SqliteOptions};

    #[test]
    fn in_memory_sqlite_follows_the_driver() {
        for url in [
            "sqlite::memory:",
            "sqlite://:memory:?cache=shared",
            "sqlite://?mode=memory",
            "sqlite:file:_tenancy_inmemory_x?mode=memory&cache=shared",
            "sqlite://%3Amemory%3A",
            "sqlite::memory:?busy_timeout=5000",
            "sqlite:///tenant?journal_mode=wal&mode=memory",
            "sqlite:///tenant?mode=memory&mode=ro",
            "sqlite:file::memory:?cache=shared",
        ] {
            assert!(in_memory_sqlite(&Source::Url(url.into())), "{url}");
        }
        for url in [
            "sqlite:///tmp/mode=memory/tenant.sqlite?mode=rw",
            "sqlite:///tmp/in_memory: true/tenant.sqlite?mode=rw",
            "sqlite://tenant.sqlite",
            "sqlite:///tmp/vfs=memdb/tenant.sqlite?mode=rw",
            "sqlite:///tenant?mode=rwc&busy_timeout=5000",
            // laravel-rust ignores `vfs`: these are files on disk.
            "sqlite:///tmp/tenant?vfs=memdb&mode=rwc",
            "sqlite:///tenant?mode=rwc&vfs=memdb&busy_timeout=5000",
            "sqlite:file:/tenant?vfs=memdb",
            // laravel-rust rejects the URL, so it never opens.
            "sqlite::memory:?mode=bogus",
            "postgres://localhost/app",
            "postgres://tenant:secret@localhost/tenant_db?mode=memory",
        ] {
            assert!(!in_memory_sqlite(&Source::Url(url.into())), "{url}");
        }
    }

    #[test]
    fn relative_file_names_are_read_as_uris() {
        let typed = |filename: &str| SqliteOptions::new().filename(filename);
        let memory = |options: SqliteOptions| in_memory_sqlite(&Source::Sqlite(options));
        assert!(memory(SqliteOptions::new()));
        assert!(memory(typed("/tmp/tenant.sqlite").in_memory(true)));
        // Protected whatever the manager's base path: SQLite opens them in memory under an
        // empty one, and the base path can't be known (a file on disk under any other one is
        // the documented limitation).
        for filename in [
            "file:/tenant?vfs=%6demdb",
            "file:%3Amemory%3A",
            "file:/t?mode=memory#x",
            "file:tenant?vfs=memdb",
        ] {
            assert!(memory(typed(filename)), "{filename}");
        }
        for options in [
            typed("file:/tmp/t.sqlite#note?vfs=memdb"),
            typed("file:/tmp/t.sqlite?mode=memory&mode=rwc"),
            typed("file:/tmp/tenant.sqlite?mode=rwc"),
            typed("file:tenant.sqlite"),
            typed("/tmp/tenant.sqlite"),
        ] {
            assert!(!memory(options.clone()), "{options:?}");
        }
    }
}
