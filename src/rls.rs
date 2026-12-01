//! PostgreSQL row-level security, as stancl/tenancy's `RLS` policy managers,
//! `PostgresRLSBootstrapper` and `tenants:rls`.
//!
//! RLS enforces single-database isolation in the database itself, which makes up for
//! laravel-rust having no global scopes: with [`PostgresRlsBootstrapper`] active, even
//! `Model::query()` only sees the current tenant's rows.

use crate::{BoxFuture, CurrentTenant, Error, TenancyBootstrapper, TenancyConfig, database};
use laravel::{
    config::database::{ConnectionConfig, Source},
    console::{Console, clap, command},
    db::{AnyConnection, sqlx::AssertSqlSafe},
};
use std::collections::{BTreeMap, BTreeSet};

/// RLS settings (`tenancy.rls`).
#[derive(Debug, Clone)]
pub struct RlsConfig {
    /// How policies are generated.
    pub manager: RlsManager,
    /// The role tenant connections log in as; it must not own the tables or bypass RLS.
    pub username: Option<String>,
    /// The role's password.
    pub password: Option<String>,
    /// The session variable holding the tenant key (`session_variable_name`).
    pub session_variable: String,
    /// Also `FORCE ROW LEVEL SECURITY`, so table owners are restricted too.
    pub force: bool,
}

impl Default for RlsConfig {
    fn default() -> Self {
        Self {
            manager: RlsManager::Table {
                scope_by_default: true,
            },
            username: None,
            password: None,
            session_variable: "my.current_tenant".into(),
            force: true,
        }
    }
}

/// How policies are generated.
#[derive(Debug, Clone)]
pub enum RlsManager {
    /// From foreign keys and column comments (`TableRLSManager`). Every table with a path of
    /// foreign keys to the tenants table is scoped. A column comment `no-rls` excludes its
    /// foreign key, `rls` includes it when `scope_by_default` is off, and `rls table.column`
    /// adds a path the schema has no foreign key for.
    Table {
        /// Follow every foreign key unless commented `no-rls`.
        scope_by_default: bool,
    },
    /// From the models the application lists (`TraitRLSManager`).
    Models(Vec<RlsModel>),
}

/// A model scoped by [`RlsManager::Models`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RlsModel {
    /// A `BelongsToTenant` model.
    Direct {
        /// The table.
        table: String,
        /// The tenant column, `tenant_id`.
        tenant_column: String,
    },
    /// A `BelongsToPrimaryModel` model.
    Indirect {
        /// The table.
        table: String,
        /// The column referencing the parent.
        foreign_key: String,
        /// The parent's table.
        parent_table: String,
        /// The parent's key column.
        parent_key: String,
        /// The parent's tenant column.
        parent_tenant_column: String,
    },
}

/// A foreign key (or comment constraint) of the schema graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Constraint {
    /// The referencing column.
    pub local_column: String,
    /// The referenced table.
    pub foreign_table: String,
    /// The referenced column.
    pub foreign_column: String,
    /// The referencing column's comment.
    pub comment: Option<String>,
    /// Whether the referencing column is nullable.
    pub nullable: bool,
}

/// The tables of a schema and their constraints.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaGraph {
    /// Constraints by table.
    pub tables: BTreeMap<String, Vec<Constraint>>,
}

#[derive(Debug, Clone, Default)]
struct Path {
    dead_end: bool,
    recursive: bool,
    steps: Vec<Constraint>,
}

impl SchemaGraph {
    /// Read the graph of a PostgreSQL schema, including comment constraints.
    ///
    /// # Errors
    /// Returns database errors and [`Error::RlsCommentConstraint`] for malformed comments.
    pub async fn load(connection: &AnyConnection) -> laravel::Result<Self> {
        let mut graph = Self::default();
        let tables = connection.schema().tables().await?;
        let names: BTreeSet<String> = tables.iter().map(|table| table.name.clone()).collect();
        for table in &tables {
            let columns = connection.schema().columns(&table.name).await?;
            let mut constraints = Vec::new();
            for key in connection.schema().foreign_keys(&table.name).await? {
                let ([local], [foreign]) = (key.columns.as_slice(), key.foreign_columns.as_slice())
                else {
                    continue;
                };
                let column = columns.iter().find(|column| column.name == *local);
                constraints.push(Constraint {
                    local_column: local.clone(),
                    foreign_table: key.foreign_table.clone(),
                    foreign_column: foreign.clone(),
                    comment: column.and_then(|column| column.comment.clone()),
                    nullable: column.is_some_and(|column| column.nullable),
                });
            }
            for column in &columns {
                let Some(target) = column
                    .comment
                    .as_deref()
                    .and_then(|comment| comment.strip_prefix("rls "))
                else {
                    continue;
                };
                let Some((foreign_table, foreign_column)) = target.split_once('.') else {
                    return Err(Error::RlsCommentConstraint(format!(
                        "malformed comment on {}.{}",
                        table.name, column.name
                    ))
                    .into());
                };
                if !names.contains(foreign_table) {
                    return Err(Error::RlsCommentConstraint(format!(
                        "{}.{} references the missing table `{foreign_table}`",
                        table.name, column.name
                    ))
                    .into());
                }
                constraints.push(Constraint {
                    local_column: column.name.clone(),
                    foreign_table: foreign_table.to_owned(),
                    foreign_column: foreign_column.to_owned(),
                    comment: column.comment.clone(),
                    nullable: column.nullable,
                });
            }
            graph.tables.insert(table.name.clone(), constraints);
        }
        Ok(graph)
    }

    fn followed(&self, table: &str, scope_by_default: bool) -> Vec<Constraint> {
        self.tables
            .get(table)
            .map(|constraints| {
                constraints
                    .iter()
                    .filter(|constraint| match constraint.comment.as_deref() {
                        Some("no-rls") => false,
                        _ if scope_by_default => true,
                        Some(comment) => comment == "rls" || comment.starts_with("rls "),
                        None => false,
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    fn shortest(
        &self,
        table: &str,
        tenants: &str,
        scope_by_default: bool,
        cache: &mut BTreeMap<String, Path>,
        visited: &[String],
    ) -> Path {
        if let Some(path) = cache.get(table) {
            return path.clone();
        }
        if table == tenants {
            return Path::default();
        }
        let constraints = self.followed(table, scope_by_default);
        if constraints.is_empty() {
            let path = Path {
                dead_end: true,
                ..Path::default()
            };
            cache.insert(table.to_owned(), path.clone());
            return path;
        }
        let mut visited = visited.to_vec();
        visited.push(table.to_owned());
        let (mut best, mut recursive, mut valid) = (None::<Path>, false, false);
        for constraint in constraints {
            if visited.contains(&constraint.foreign_table) {
                recursive = true;
                continue;
            }
            let through = self.shortest(
                &constraint.foreign_table,
                tenants,
                scope_by_default,
                cache,
                &visited,
            );
            if through.recursive {
                recursive = true;
                continue;
            }
            if through.dead_end {
                continue;
            }
            valid = true;
            let mut steps = vec![constraint];
            steps.extend(through.steps);
            let candidate = Path {
                steps,
                ..Path::default()
            };
            if best
                .as_ref()
                .is_none_or(|best| preferable(&candidate, best))
            {
                best = Some(candidate);
            }
        }
        if recursive && !valid {
            return Path {
                recursive: true,
                ..Path::default()
            };
        }
        let path = best.unwrap_or(Path {
            dead_end: true,
            ..Path::default()
        });
        cache.insert(table.to_owned(), path.clone());
        path
    }

    /// The shortest path from every table to the tenants table, preferring paths without
    /// nullable columns (`TableRLSManager::shortestPaths`).
    ///
    /// # Errors
    /// Returns [`Error::RlsCommentConstraint`] for a table whose only paths are recursive.
    pub fn shortest_paths(
        &self,
        tenants: &str,
        scope_by_default: bool,
    ) -> laravel::Result<BTreeMap<String, Vec<Constraint>>> {
        let mut cache = BTreeMap::new();
        let mut paths = BTreeMap::new();
        for table in self.tables.keys() {
            let path = self.shortest(table, tenants, scope_by_default, &mut cache, &[]);
            if path.recursive {
                return Err(Error::RlsCommentConstraint(format!(
                    "table `{table}` has recursive relationships with no other valid paths to the tenants table"
                ))
                .into());
            }
            if !path.dead_end && !path.steps.is_empty() {
                paths.insert(table.clone(), path.steps);
            }
        }
        Ok(paths)
    }
}

fn nullable(path: &Path) -> bool {
    path.steps.iter().any(|step| step.nullable)
}

fn preferable(path: &Path, best: &Path) -> bool {
    if nullable(path) != nullable(best) {
        return !nullable(path);
    }
    path.steps.len() < best.steps.len()
}

/// The `CREATE POLICY` statement for a table reached through `path` (`generateQuery`).
#[must_use]
pub fn policy_for_path(table: &str, path: &[Constraint], tenants: &str, variable: &str) -> String {
    let mut query = format!("CREATE POLICY {table}_rls_policy ON {table} USING (\n");
    for (index, step) in path.iter().enumerate() {
        let indentation = " ".repeat((index + 1) * 4);
        query.push_str(&indentation);
        if index != 0 {
            query.push_str("WHERE ");
        }
        if step.foreign_table == tenants {
            query.push_str(&format!(
                "{}::text = current_setting('{variable}')\n",
                step.local_column
            ));
            continue;
        }
        query.push_str(&format!("{} IN (\n", step.local_column));
        query.push_str(&format!(
            "{indentation}    SELECT {}\n",
            step.foreign_column
        ));
        query.push_str(&format!("{indentation}    FROM {}\n", step.foreign_table));
    }
    for depth in (1..path.len()).rev() {
        query.push_str(&format!("{})\n", " ".repeat(depth * 4)));
    }
    query.push_str(");");
    query
}

/// The policies of every listed model (`TraitRLSManager::generateQueries`).
#[must_use]
pub fn policies_for_models(models: &[RlsModel], variable: &str) -> BTreeMap<String, String> {
    models
        .iter()
        .map(|model| match model {
            RlsModel::Direct { table, tenant_column } => (
                table.clone(),
                format!(
                    "CREATE POLICY {table}_rls_policy ON {table} USING (\n    {tenant_column}::text = current_setting('{variable}')\n);"
                ),
            ),
            RlsModel::Indirect {
                table,
                foreign_key,
                parent_table,
                parent_key,
                parent_tenant_column,
            } => (
                table.clone(),
                format!(
                    "CREATE POLICY {table}_rls_policy ON {table} USING (\n    {foreign_key} IN (\n        SELECT {parent_key}\n        FROM {parent_table}\n        WHERE {parent_tenant_column}::text = current_setting('{variable}')\n    )\n);"
                ),
            ),
        })
        .collect()
}

/// Name the policy after a hash of its body, so changed policies are recreated
/// (`CreateUserWithRLSPolicies::hashPolicy`). Returns the hash and the renamed statement.
#[must_use]
pub fn hash_policy(query: &str) -> (String, String) {
    let mut lines: Vec<&str> = query.lines().collect();
    let first = lines.remove(0);
    let last = lines.pop().unwrap_or_default();
    let body = lines.join("\n");
    // FNV-1a: stable across Rust versions, unlike `DefaultHasher`.
    let hash = body.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    let hash = format!("{hash:016x}")[..6].to_owned();
    let first = first.replacen("_policy ON ", &format!("_policy_{hash} ON "), 1);
    (hash, format!("{first}\n{body}\n{last}"))
}

/// Generate the policies the configuration describes.
///
/// # Errors
/// Returns database and graph errors.
pub async fn generate_policies(
    connection: &AnyConnection,
) -> laravel::Result<BTreeMap<String, String>> {
    let config = TenancyConfig::current();
    let variable = &config.rls.session_variable;
    match &config.rls.manager {
        RlsManager::Models(models) => Ok(policies_for_models(models, variable)),
        RlsManager::Table { scope_by_default } => {
            let tenants = config.model.table;
            let graph = SchemaGraph::load(connection).await?;
            Ok(graph
                .shortest_paths(tenants, *scope_by_default)?
                .into_iter()
                .map(|(table, path)| {
                    let query = policy_for_path(&table, &path, tenants, variable);
                    (table, query)
                })
                .collect())
        }
    }
}

async fn policy_names(connection: &AnyConnection) -> laravel::Result<Vec<(String, String)>> {
    let rows = connection
        .query(
            "SELECT tablename, policyname FROM pg_policies WHERE policyname LIKE '%_rls_policy%'",
        )
        .select()
        .await?;
    rows.iter()
        .map(|row| Ok((row.try_get("tablename")?, row.try_get("policyname")?)))
        .collect()
}

/// Create or refresh every policy, enable RLS on their tables and drop policies of tables that
/// no longer need one. Returns a report line per change.
///
/// # Errors
/// Returns database errors.
pub async fn create_policies(
    connection: &AnyConnection,
    force: bool,
) -> laravel::Result<Vec<String>> {
    let config = TenancyConfig::current();
    let policies = generate_policies(connection).await?;
    let existing = policy_names(connection).await?;
    let mut report = Vec::new();
    for (table, policy) in &existing {
        if !policies.contains_key(table) {
            exec(connection, format!("DROP POLICY {policy} ON {table}")).await?;
            report.push(format!("Dropped zombie policy {policy} on {table}."));
        }
    }
    for (table, query) in policies {
        let (hash, statement) = hash_policy(&query);
        let expected = format!("{table}_rls_policy_{hash}");
        let current = existing
            .iter()
            .find(|(existing_table, policy)| {
                *existing_table == table && policy.starts_with(&format!("{table}_rls_policy"))
            })
            .map(|(_, policy)| policy.clone());
        let stale = current.as_ref().is_some_and(|policy| *policy != expected);
        if let Some(policy) = &current
            && (stale || force)
        {
            exec(connection, format!("DROP POLICY {policy} ON {table}")).await?;
        }
        if current.is_none() || stale || force {
            exec(connection, statement).await?;
            exec(
                connection,
                format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            )
            .await?;
            if config.rls.force {
                exec(
                    connection,
                    format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY"),
                )
                .await?;
            }
            report.push(format!("Created policy {expected}."));
        } else {
            report.push(format!("Table {table} already has an up to date policy."));
        }
    }
    Ok(report)
}

/// Create the RLS role if missing and grant it access to the schema's tables.
///
/// # Errors
/// Returns [`Error::Unsupported`] without configured credentials, and database errors.
pub async fn create_rls_user(connection: &AnyConnection) -> laravel::Result<bool> {
    let config = TenancyConfig::current().rls;
    let (Some(username), Some(password)) = (config.username, config.password) else {
        return Err(Error::Unsupported("tenancy RLS user credentials are not configured").into());
    };
    database::validate_parameter(&username, database::ALLOWED_PARAMETER_CHARACTERS)?;
    database::validate_parameter(&password, database::ALLOWED_PASSWORD_CHARACTERS)?;
    let exists = !connection
        .query("SELECT usename FROM pg_user WHERE usename = $1")
        .bind(username.clone())
        .select()
        .await?
        .is_empty();
    if !exists {
        exec(
            connection,
            format!("CREATE USER \"{username}\" LOGIN PASSWORD '{password}'"),
        )
        .await?;
    }
    exec(
        connection,
        format!(
            "GRANT USAGE ON SCHEMA public TO \"{username}\"; \
             GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO \"{username}\"; \
             GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{username}\""
        ),
    )
    .await?;
    Ok(!exists)
}

async fn exec(connection: &AnyConnection, sql: String) -> laravel::Result<()> {
    connection.query(AssertSqlSafe(sql)).unprepared().await?;
    Ok(())
}

/// Create the RLS user and policies for every table related to the tenants table.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:rls")]
pub struct CreateRlsPolicies {
    /// Recreate policies even when they are up to date.
    #[arg(long)]
    force: bool,
}

#[command]
impl CreateRlsPolicies {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let connection = laravel::db::connection(&database::central_connection_name())?;
        if create_rls_user(&connection).await? {
            console.info("RLS user created.");
        }
        for line in create_policies(&connection, self.force).await? {
            console.line(line);
        }
        Ok(())
    }
}

/// Connects tenants as the RLS role with the session variable set to the tenant's key
/// (`PostgresRLSBootstrapper`). Each tenant gets its own pool, whose connections run
/// `SET {variable} = '{tenant}'` when they open, so pooled connections can't leak another
/// tenant's setting.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresRlsBootstrapper;

impl PostgresRlsBootstrapper {
    /// The bootstrapper's name.
    pub const NAME: &'static str = "postgres_rls";

    fn connection_config(tenant: &CurrentTenant) -> laravel::Result<ConnectionConfig> {
        let config = TenancyConfig::current();
        let central =
            laravel::db::manager().configuration(&config.database.central_connection_name())?;
        let (Some(username), Some(password)) =
            (config.rls.username.clone(), config.rls.password.clone())
        else {
            return Err(
                Error::Unsupported("tenancy RLS user credentials are not configured").into(),
            );
        };
        let variable = config.rls.session_variable.clone();
        database::validate_parameter(
            &variable.replace('.', "_"),
            database::ALLOWED_PARAMETER_CHARACTERS,
        )?;
        let mut connection = central;
        connection.source = match connection.source {
            Source::Url(url) => {
                let mut parsed = url::Url::parse(&url)
                    .map_err(|error| Error::InvalidDatabaseParameter(error.to_string()))?;
                parsed
                    .set_username(&username)
                    .and_then(|()| parsed.set_password(Some(&password)))
                    .map_err(|()| {
                        Error::InvalidDatabaseParameter("URL can't hold credentials".into())
                    })?;
                Source::Url(parsed.into())
            }
            #[cfg(feature = "database-postgres")]
            Source::Postgres(options) => {
                Source::Postgres(options.username(&username).password(&password))
            }
            _ => return Err(Error::Unsupported("RLS needs a PostgreSQL connection").into()),
        };
        Ok(connection.initialize(AssertSqlSafe(format!("SET {variable} = '{}'", tenant.id))))
    }
}

impl TenancyBootstrapper for PostgresRlsBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            let name = format!("tenant_rls_{}", tenant.id.simple());
            let manager = laravel::db::manager();
            if !manager.connection_names().contains(&name) {
                manager.add_connection(name.clone(), Self::connection_config(tenant)?);
            }
            database::set_tenant_connection(&name);
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            database::forget_tenant_connection();
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn constraint(local: &str, table: &str, nullable: bool, comment: Option<&str>) -> Constraint {
        Constraint {
            local_column: local.into(),
            foreign_table: table.into(),
            foreign_column: "id".into(),
            comment: comment.map(Into::into),
            nullable,
        }
    }

    fn graph() -> SchemaGraph {
        let mut graph = SchemaGraph::default();
        graph.tables.insert("tenants".into(), vec![]);
        graph.tables.insert(
            "posts".into(),
            vec![constraint("tenant_id", "tenants", false, None)],
        );
        graph.tables.insert(
            "comments".into(),
            vec![
                constraint("post_id", "posts", false, None),
                constraint("author_tenant_id", "tenants", true, None),
            ],
        );
        graph.tables.insert("users".into(), vec![]);
        graph.tables.insert(
            "audits".into(),
            vec![constraint("tenant_id", "tenants", false, Some("no-rls"))],
        );
        graph
    }

    #[test]
    fn shortest_paths_prefer_non_nullable_and_skip_no_rls() {
        let paths = graph().shortest_paths("tenants", true).unwrap();
        assert_eq!(paths.keys().collect::<Vec<_>>(), ["comments", "posts"]);
        assert_eq!(paths["comments"].len(), 2, "the nullable direct path loses");
        let query = policy_for_path(
            "comments",
            &paths["comments"],
            "tenants",
            "my.current_tenant",
        );
        assert_eq!(
            query,
            "CREATE POLICY comments_rls_policy ON comments USING (\n    post_id IN (\n        SELECT id\n        FROM posts\n        WHERE tenant_id::text = current_setting('my.current_tenant')\n    )\n);"
        );
        let paths = graph().shortest_paths("tenants", false).unwrap();
        assert!(paths.is_empty(), "nothing is commented `rls`");
    }

    #[test]
    fn recursive_only_paths_fail_and_hashes_rename_policies() {
        let mut graph = SchemaGraph::default();
        graph.tables.insert("tenants".into(), vec![]);
        graph
            .tables
            .insert("a".into(), vec![constraint("b_id", "b", false, None)]);
        graph
            .tables
            .insert("b".into(), vec![constraint("a_id", "a", false, None)]);
        assert!(graph.shortest_paths("tenants", true).is_err());

        let (hash, statement) = hash_policy("CREATE POLICY t_rls_policy ON t USING (\n    x\n);");
        assert_eq!(hash.len(), 6);
        assert!(statement.starts_with(&format!("CREATE POLICY t_rls_policy_{hash} ON t USING (")));
    }
}
