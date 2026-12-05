//! Tenant database managers, as stancl/tenancy's `TenantDatabaseManagers`.

use super::TenantDatabase;
use crate::{BoxFuture, Error};
use laravel::{
    config::database::{ConnectionConfig, Source},
    db::sqlx::AssertSqlSafe,
};
use std::fmt::Write as _;

/// Creates, deletes and connects to tenant databases on one driver.
///
/// Implement it for another strategy and register it with
/// [`DatabaseTenancyConfig::manager`](super::DatabaseTenancyConfig::manager).
pub trait TenantDatabaseManager: Send + Sync + 'static {
    /// Create the tenant's database (or schema).
    ///
    /// # Errors
    /// Returns database or filesystem errors.
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>>;

    /// Delete the tenant's database (or schema).
    ///
    /// # Errors
    /// Returns database or filesystem errors.
    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>>;

    /// Whether the tenant's database exists.
    ///
    /// # Errors
    /// Returns database errors.
    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>>;

    /// The tenant connection's configuration, derived from the template connection's.
    ///
    /// # Errors
    /// Fails for invalid names or unsupported connection sources.
    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig>;

    /// Whether the manager creates a database user per tenant (`ManagesDatabaseUsers`).
    fn manages_users(&self) -> bool {
        false
    }

    /// Whether a database user exists.
    ///
    /// # Errors
    /// Returns database errors.
    fn user_exists<'a>(
        &'a self,
        _database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(async { Ok(false) })
    }
}

/// Characters allowed in database, schema and user names.
pub const ALLOWED_PARAMETER_CHARACTERS: &str =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
/// Characters allowed in generated passwords.
pub const ALLOWED_PASSWORD_CHARACTERS: &str =
    " !#$%&()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_abcdefghijklmnopqrstuvwxyz{|}~";

/// Refuse names that could break out of a quoted identifier, as `ValidatesDatabaseParameters`.
///
/// # Errors
/// Returns [`Error::InvalidDatabaseParameter`].
pub fn validate_parameter(value: &str, allowed: &str) -> laravel::Result<()> {
    if value.is_empty() {
        return Err(Error::InvalidDatabaseParameter("parameter cannot be empty".into()).into());
    }
    if let Some(character) = value
        .chars()
        .find(|character| !allowed.contains(*character))
    {
        return Err(Error::InvalidDatabaseParameter(format!(
            "forbidden character '{character}' in parameter"
        ))
        .into());
    }
    Ok(())
}

fn credentials(database: &TenantDatabase) -> laravel::Result<(&str, &str)> {
    let username = database
        .username
        .as_deref()
        .ok_or_else(|| Error::InvalidDatabaseParameter("username is not set".into()))?;
    let password = database
        .password
        .as_deref()
        .ok_or_else(|| Error::InvalidDatabaseParameter("password is not set".into()))?;
    validate_parameter(username, ALLOWED_PARAMETER_CHARACTERS)?;
    validate_parameter(password, ALLOWED_PASSWORD_CHARACTERS)?;
    Ok((username, password))
}

/// Replace the database (path) and optionally the credentials of a server URL, dropping the
/// query parameters that would override them (`dbname`, `database`, `user`, `password`).
fn rewrite_url(
    url: &str,
    database: Option<&str>,
    credentials: Option<(&str, &str)>,
) -> laravel::Result<String> {
    let mut parsed = url::Url::parse(url).map_err(|error| {
        Error::InvalidDatabaseParameter(format!("invalid connection URL: {error}"))
    })?;
    let mut overriding: Vec<&str> = Vec::new();
    if let Some(database) = database {
        parsed.set_path(&format!("/{database}"));
        overriding.extend(["dbname", "database"]);
    }
    if let Some((username, password)) = credentials {
        parsed
            .set_username(username)
            .and_then(|()| parsed.set_password(Some(password)))
            .map_err(|()| {
                Error::InvalidDatabaseParameter("connection URL can't hold credentials".into())
            })?;
        overriding.extend(["user", "username", "password"]);
    }
    let kept: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(key, _)| !overriding.contains(&key.as_ref()))
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    if kept.is_empty() {
        parsed.set_query(None);
    } else {
        parsed.query_pairs_mut().clear().extend_pairs(kept);
    }
    Ok(parsed.into())
}

/// Derive a tenant connection from a template: use `database` and `credentials` when given,
/// and drop the template's read/write replica endpoints, which would keep pointing at the
/// template's database and role. Every manager and the RLS bootstrapper derive through here.
///
/// # Errors
/// Fails for URLs that can't be parsed or can't hold credentials.
pub fn derive_connection(
    mut base: ConnectionConfig,
    database: Option<&str>,
    credentials: Option<(&str, &str)>,
) -> laravel::Result<ConnectionConfig> {
    base.read = None;
    base.write = None;
    base.sticky = false;
    base.source = match base.source {
        Source::Url(url) => Source::Url(rewrite_url(&url, database, credentials)?),
        #[cfg(feature = "database-postgres")]
        Source::Postgres(options) => {
            let options = match database {
                Some(database) => options.database(database),
                None => options,
            };
            Source::Postgres(match credentials {
                Some((username, password)) => options.username(username).password(password),
                None => options,
            })
        }
        #[cfg(feature = "database-mysql")]
        Source::MySql(options) => {
            let options = match database {
                Some(database) => options.database(database),
                None => options,
            };
            Source::MySql(match credentials {
                Some((username, password)) => options.username(username).password(password),
                None => options,
            })
        }
        #[cfg(feature = "database-mysql")]
        Source::MariaDb(options) => {
            let options = match database {
                Some(database) => options.database(database),
                None => options,
            };
            Source::MariaDb(match credentials {
                Some((username, password)) => options.username(username).password(password),
                None => options,
            })
        }
        other => other,
    };
    Ok(base)
}

fn with_database(
    base: ConnectionConfig,
    database: &TenantDatabase,
    credentials: Option<(&str, &str)>,
) -> laravel::Result<ConnectionConfig> {
    derive_connection(base, Some(&database.name), credentials)
}

async fn exists(database: &TenantDatabase, sql: &'static str) -> laravel::Result<bool> {
    let rows = database
        .host()?
        .query(sql)
        .bind(database.name.clone())
        .select()
        .await?;
    Ok(!rows.is_empty())
}

async fn statement(database: &TenantDatabase, sql: String) -> laravel::Result<()> {
    database
        .host()?
        .query(AssertSqlSafe(sql))
        .unprepared()
        .await?;
    Ok(())
}

/// One SQLite file per tenant in [`DatabaseTenancyConfig::sqlite_path`](super::DatabaseTenancyConfig::sqlite_path).
/// Names starting with `:memory:` keep the database in memory, shared per tenant.
#[derive(Debug, Clone, Copy, Default)]
pub struct SqliteDatabaseManager;

impl SqliteDatabaseManager {
    const ALLOWED: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-.";

    pub(crate) fn is_in_memory(name: &str) -> bool {
        name == ":memory:"
    }

    /// The file of a tenant database.
    ///
    /// # Errors
    /// Fails for names with path separators or other forbidden characters.
    pub fn path(database: &TenantDatabase) -> laravel::Result<std::path::PathBuf> {
        validate_parameter(&database.name, Self::ALLOWED)?;
        if database.name.starts_with('.') {
            return Err(
                Error::InvalidDatabaseParameter("name cannot start with a dot".into()).into(),
            );
        }
        Ok(database.sqlite_path.join(&database.name))
    }
}

/// The lowercase hex of `key`'s bytes, for the in-memory database name: hex digits mean the same
/// to sqlx, which percent-decodes the name, and to SQLite, which parses it again as a URI under an
/// empty base path, so every key keeps a name of its own and can't add URI parameters.
fn hex_name(key: &str) -> String {
    use std::fmt::Write as _;
    let mut name = String::with_capacity(key.len() * 2);
    for byte in key.bytes() {
        let _ = write!(name, "{byte:02x}");
    }
    name
}

impl TenantDatabaseManager for SqliteDatabaseManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            if Self::is_in_memory(&database.name) {
                return Ok(());
            }
            let path = Self::path(database)?;
            if let Some(directory) = path.parent() {
                std::fs::create_dir_all(directory)?;
            }
            std::fs::File::create_new(&path)?;
            Ok(())
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            if Self::is_in_memory(&database.name) {
                return Ok(());
            }
            database.purge();
            let path = Self::path(database)?;
            for suffix in ["-journal", "-wal", "-shm"] {
                let mut sidecar = path.clone().into_os_string();
                sidecar.push(suffix);
                std::fs::remove_file(sidecar).ok();
            }
            std::fs::remove_file(path)?;
            Ok(())
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(async move {
            Ok(Self::is_in_memory(&database.name) || Self::path(database)?.is_file())
        })
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        let mut base = derive_connection(base, None, None)?;
        let url = if Self::is_in_memory(&database.name) {
            format!(
                "sqlite:file:_tenancy_inmemory_{}?mode=memory&cache=shared",
                hex_name(&database.tenant.id)
            )
        } else {
            format!("sqlite://{}?mode=rw", Self::path(database)?.display())
        };
        base.source = Source::Url(url);
        Ok(base)
    }
}

/// One PostgreSQL database per tenant, created from `template0`.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresDatabaseManager;

impl TenantDatabaseManager for PostgresDatabaseManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            statement(
                database,
                format!(
                    "CREATE DATABASE \"{}\" WITH TEMPLATE=template0",
                    database.name
                ),
            )
            .await
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            database.purge();
            statement(database, format!("DROP DATABASE \"{}\"", database.name)).await
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(exists(
            database,
            "SELECT datname FROM pg_database WHERE datname = $1",
        ))
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        with_database(base, database, None)
    }
}

/// One PostgreSQL schema per tenant in the template's database; the tenant connection sets
/// `search_path` to it.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresSchemaManager;

impl TenantDatabaseManager for PostgresSchemaManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            statement(database, format!("CREATE SCHEMA \"{}\"", database.name)).await
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            database.purge();
            statement(
                database,
                format!("DROP SCHEMA \"{}\" CASCADE", database.name),
            )
            .await
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(exists(
            database,
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = $1",
        ))
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
        Ok(
            derive_connection(base, None, None)?.initialize(AssertSqlSafe(format!(
                "SET search_path TO \"{}\"",
                database.name
            ))),
        )
    }
}

/// One MySQL or MariaDB database per tenant.
#[derive(Debug, Clone, Default)]
pub struct MySqlDatabaseManager {
    /// `CHARACTER SET` of created databases; the server default when `None`.
    pub charset: Option<String>,
    /// `COLLATE` of created databases; the server default when `None`.
    pub collation: Option<String>,
}

impl TenantDatabaseManager for MySqlDatabaseManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            let mut sql = format!("CREATE DATABASE `{}`", database.name);
            if let Some(charset) = &self.charset {
                validate_parameter(charset, ALLOWED_PARAMETER_CHARACTERS)?;
                write!(sql, " CHARACTER SET `{charset}`").ok();
            }
            if let Some(collation) = &self.collation {
                validate_parameter(collation, ALLOWED_PARAMETER_CHARACTERS)?;
                write!(sql, " COLLATE `{collation}`").ok();
            }
            statement(database, sql).await
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            validate_parameter(&database.name, ALLOWED_PARAMETER_CHARACTERS)?;
            database.purge();
            statement(database, format!("DROP DATABASE `{}`", database.name)).await
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(exists(
            database,
            "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ?",
        ))
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        with_database(base, database, None)
    }
}

/// [`PostgresDatabaseManager`] that also creates a login role per tenant with access to its
/// database only.
#[derive(Debug, Clone, Copy, Default)]
pub struct PermissionControlledPostgresDatabaseManager;

impl TenantDatabaseManager for PermissionControlledPostgresDatabaseManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            PostgresDatabaseManager.create_database(database).await?;
            let (username, password) = credentials(database)?;
            if !self.user_exists(database).await? {
                statement(
                    database,
                    format!("CREATE USER \"{username}\" LOGIN PASSWORD '{password}'"),
                )
                .await?;
            }
            statement(
                database,
                format!(
                    "GRANT CONNECT ON DATABASE \"{}\" TO \"{username}\"",
                    database.name
                ),
            )
            .await?;
            // Schema grants must run inside the tenant database itself.
            let admin = with_database(database.template_config.clone(), database, None)?;
            let connection = laravel::db::manager().connect(admin)?;
            connection
                .query(AssertSqlSafe(format!(
                    "GRANT USAGE, CREATE ON SCHEMA public TO \"{username}\"; \
                     GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO \"{username}\""
                )))
                .unprepared()
                .await?;
            connection.disconnect();
            Ok(())
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let (username, _) = credentials(database)?;
            database.purge();
            let admin = with_database(database.template_config.clone(), database, None)?;
            let connection = laravel::db::manager().connect(admin)?;
            connection
                .query(AssertSqlSafe(format!("DROP OWNED BY \"{username}\"")))
                .unprepared()
                .await?;
            connection.disconnect();
            PostgresDatabaseManager.delete_database(database).await?;
            statement(database, format!("DROP USER \"{username}\"")).await
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        PostgresDatabaseManager.database_exists(database)
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        let credentials = credentials(database)?;
        with_database(base, database, Some(credentials))
    }

    fn manages_users(&self) -> bool {
        true
    }

    fn user_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(async move {
            let Some(username) = database.username.clone() else {
                return Ok(false);
            };
            let rows = database
                .host()?
                .query("SELECT usename FROM pg_user WHERE usename = $1")
                .bind(username)
                .select()
                .await?;
            Ok(!rows.is_empty())
        })
    }
}

/// [`MySqlDatabaseManager`] that also creates a user per tenant with the configured grants on
/// its database only.
#[derive(Debug, Clone)]
pub struct PermissionControlledMySqlDatabaseManager {
    /// The database manager that creates the database itself.
    pub databases: MySqlDatabaseManager,
    /// Privileges granted on the tenant database.
    pub grants: Vec<&'static str>,
}

impl Default for PermissionControlledMySqlDatabaseManager {
    fn default() -> Self {
        Self {
            databases: MySqlDatabaseManager::default(),
            grants: vec![
                "ALTER",
                "ALTER ROUTINE",
                "CREATE",
                "CREATE ROUTINE",
                "CREATE TEMPORARY TABLES",
                "CREATE VIEW",
                "DELETE",
                "DROP",
                "EVENT",
                "EXECUTE",
                "INDEX",
                "INSERT",
                "LOCK TABLES",
                "REFERENCES",
                "SELECT",
                "SHOW VIEW",
                "TRIGGER",
                "UPDATE",
            ],
        }
    }
}

impl TenantDatabaseManager for PermissionControlledMySqlDatabaseManager {
    fn create_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            self.databases.create_database(database).await?;
            let (username, password) = credentials(database)?;
            statement(
                database,
                format!("CREATE USER `{username}`@`%` IDENTIFIED BY '{password}'"),
            )
            .await?;
            statement(
                database,
                format!(
                    "GRANT {} ON `{}`.* TO `{username}`@`%`",
                    self.grants.join(", "),
                    database.name
                ),
            )
            .await
        })
    }

    fn delete_database<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let (username, _) = credentials(database)?;
            statement(database, format!("DROP USER IF EXISTS `{username}`@`%`")).await?;
            self.databases.delete_database(database).await
        })
    }

    fn database_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        self.databases.database_exists(database)
    }

    fn make_connection_config(
        &self,
        base: ConnectionConfig,
        database: &TenantDatabase,
    ) -> laravel::Result<ConnectionConfig> {
        let credentials = credentials(database)?;
        with_database(base, database, Some(credentials))
    }

    fn manages_users(&self) -> bool {
        true
    }

    fn user_exists<'a>(
        &'a self,
        database: &'a TenantDatabase,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(async move {
            let Some(username) = database.username.clone() else {
                return Ok(false);
            };
            let rows = database
                .host()?
                .query("SELECT user FROM mysql.user WHERE user = ?")
                .bind(username)
                .select()
                .await?;
            Ok(!rows.is_empty())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{ALLOWED_PARAMETER_CHARACTERS, rewrite_url, validate_parameter};

    #[test]
    #[cfg(feature = "database-sqlite")]
    fn every_key_names_its_own_in_memory_database() {
        use laravel::db::sqlx::sqlite::SqliteConnectOptions;
        use std::str::FromStr;
        let keys = [
            "acme",
            "acme#x",
            "acme?x=1",
            "a%41",
            "aA",
            "x?vfs=memdb",
            "é",
        ];
        let names: Vec<String> = keys
            .iter()
            .map(|key| {
                let name = super::hex_name(key);
                assert!(name.bytes().all(|byte| byte.is_ascii_hexdigit()), "{name}");
                // The file name sqlx keeps after decoding the URL is the name itself.
                let url = format!("sqlite:file:_tenancy_inmemory_{name}?mode=memory&cache=shared");
                let options = SqliteConnectOptions::from_str(&url).unwrap();
                let filename = options.get_filename().to_string_lossy().into_owned();
                assert!(filename.ends_with(&name), "{filename}");
                name
            })
            .collect();
        for (index, name) in names.iter().enumerate() {
            assert!(!names[..index].contains(name), "{name}");
        }
    }

    #[test]
    fn parameters_cannot_escape_identifiers() {
        assert!(validate_parameter("tenant_1-a", ALLOWED_PARAMETER_CHARACTERS).is_ok());
        for bad in ["", "a\"b", "a`b", "a b", "a;b", "a'b", "../x"] {
            assert!(
                validate_parameter(bad, ALLOWED_PARAMETER_CHARACTERS).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn urls_switch_database_and_credentials() {
        assert_eq!(
            rewrite_url(
                "postgres://app:secret@db:5432/central?sslmode=disable&dbname=central",
                Some("tenant1"),
                None
            )
            .unwrap(),
            "postgres://app:secret@db:5432/tenant1?sslmode=disable"
        );
        assert_eq!(
            rewrite_url(
                "mysql://root@db/central?user=root",
                Some("tenant1"),
                Some(("u1", "p1"))
            )
            .unwrap(),
            "mysql://u1:p1@db/tenant1"
        );
    }
}
