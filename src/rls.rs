//! PostgreSQL row-level security, as stancl/tenancy's `RLS` policy managers,
//! `PostgresRLSBootstrapper` and `tenants:rls`.
//!
//! RLS enforces single-database isolation in the database itself, which makes up for
//! laravel-rust having no global scopes: with [`PostgresRlsBootstrapper`] active, even
//! `Model::query()` only sees the current tenant's rows.

use crate::{BoxFuture, CurrentTenant, Error, TenancyBootstrapper, TenancyConfig, database};
use laravel::{
    config::database::ConnectionConfig,
    console::{Console, clap, command},
    db::{AssertSqlSafe, Connection},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Write as _},
};

/// RLS settings (`tenancy.rls`). `Debug` redacts the password.
#[derive(Clone)]
pub struct RlsConfig {
    /// How policies are generated.
    pub manager: RlsManager,
    /// The role tenant connections log in as; it must not own the tables or bypass RLS.
    pub username: Option<String>,
    /// The role's password.
    pub password: Option<String>,
    /// The session variable holding the tenant key (`session_variable_name`).
    pub session_variable: String,
    /// The schema whose tables get policies and grants; every statement names its tables
    /// `"schema"."table"`, so grants and revokes always cover the same tables.
    pub schema: String,
    /// Also `FORCE ROW LEVEL SECURITY`, so table owners are restricted too.
    pub force: bool,
    /// Tables without a policy that tenants may still use (shared lookup tables). The RLS role
    /// gets privileges only on tables with a policy and these; the tenants table is refused.
    pub shared_tables: Vec<String>,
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
            schema: "public".into(),
            force: true,
            shared_tables: Vec::new(),
        }
    }
}

impl fmt::Debug for RlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RlsConfig")
            .field("manager", &self.manager)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("session_variable", &self.session_variable)
            .field("schema", &self.schema)
            .field("force", &self.force)
            .field("shared_tables", &self.shared_tables)
            .finish()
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

/// A foreign key (or comment constraint) of the schema graph. Composite keys keep their
/// columns in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Constraint {
    /// The referencing columns.
    pub local_columns: Vec<String>,
    /// The referenced table.
    pub foreign_table: String,
    /// The referenced columns, paired with `local_columns`.
    pub foreign_columns: Vec<String>,
    /// The comment of the (first) referencing column.
    pub comment: Option<String>,
    /// Whether any referencing column is nullable.
    pub nullable: bool,
}

/// Quote an SQL identifier with double quotes, doubling the quotes inside it.
#[must_use]
pub fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Quote an SQL string literal with single quotes, doubling the quotes inside it.
#[must_use]
pub fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// `"schema"."table"`, both parts quoted.
#[must_use]
pub fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Check that a session variable name is `prefix.name` with plain identifier characters, so it
/// can be written into `current_setting('…')` and `SET`.
///
/// # Errors
/// Returns [`Error::InvalidDatabaseParameter`] for any other name.
pub fn validate_variable(variable: &str) -> laravel::Result<()> {
    let plain = |part: &str| {
        part.chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && part
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
    };
    match variable.split_once('.') {
        Some((prefix, name)) if plain(prefix) && plain(name) => Ok(()),
        _ => Err(Error::InvalidDatabaseParameter(format!(
            "invalid RLS session variable `{variable}`"
        ))
        .into()),
    }
}

/// The column list of a step, quoted: `"a"` or `("a", "b")`.
fn columns(columns: &[String]) -> String {
    let quoted: Vec<String> = columns.iter().map(|column| quote_ident(column)).collect();
    if quoted.len() == 1 {
        quoted[0].clone()
    } else {
        format!("({})", quoted.join(", "))
    }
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
    /// Read the graph of the tables of PostgreSQL `schema`, including composite and comment
    /// constraints (references to other schemas are left out).
    /// Every reference into the tenants table is kept; [`shortest_paths`](Self::shortest_paths)
    /// prefers the ones that include the tenants key.
    ///
    /// # Errors
    /// Returns database errors and [`Error::RlsCommentConstraint`] for malformed comments.
    pub async fn load(connection: &Connection, schema: &str) -> laravel::Result<Self> {
        let mut graph = Self::default();
        // Straight from the catalog: `schema().tables()` only lists the search path's schemas.
        let rows = connection
            .query(
                "SELECT c.relname AS name FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') ORDER BY c.relname",
            )
            .bind(schema.to_owned())
            .use_write_connection()
            .select()
            .await?;
        let tables: Vec<String> = rows
            .iter()
            .map(|row| row.try_get("name"))
            .collect::<laravel::Result<_>>()?;
        let names: BTreeSet<String> = tables.iter().cloned().collect();
        for table in &tables {
            let name = format!("{schema}.{table}");
            let columns = connection.schema().columns(name.as_str()).await?;
            let mut constraints = Vec::new();
            for key in connection.schema().foreign_keys(name.as_str()).await? {
                if key.columns.is_empty()
                    || key.columns.len() != key.foreign_columns.len()
                    || key.foreign_schema != schema
                {
                    continue;
                }
                let local: Vec<_> = key
                    .columns
                    .iter()
                    .filter_map(|name| columns.iter().find(|column| column.name == *name))
                    .collect();
                constraints.push(Constraint {
                    local_columns: key.columns.clone(),
                    foreign_table: key.foreign_table.clone(),
                    foreign_columns: key.foreign_columns.clone(),
                    comment: local.first().and_then(|column| column.comment.clone()),
                    nullable: local.iter().any(|column| column.nullable),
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
                        table, column.name
                    ))
                    .into());
                };
                if !names.contains(foreign_table) {
                    return Err(Error::RlsCommentConstraint(format!(
                        "{}.{} references the missing table `{foreign_table}`",
                        table, column.name
                    ))
                    .into());
                }
                constraints.push(Constraint {
                    local_columns: vec![column.name.clone()],
                    foreign_table: foreign_table.to_owned(),
                    foreign_columns: vec![foreign_column.to_owned()],
                    comment: column.comment.clone(),
                    nullable: column.nullable,
                });
            }
            graph.tables.insert(table.clone(), constraints);
        }
        Ok(graph)
    }

    fn followed(&self, table: &str, scope_by_default: bool) -> Vec<Constraint> {
        self.tables.get(table).map_or_else(Vec::new, |constraints| {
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
    }

    fn shortest(
        &self,
        table: &str,
        tenants: (&str, &str),
        scope_by_default: bool,
        cache: &mut BTreeMap<String, Path>,
        visited: &[String],
    ) -> Path {
        if let Some(path) = cache.get(table) {
            return path.clone();
        }
        if table == tenants.0 {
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
                .is_none_or(|best| preferable(&candidate, best, tenants.1))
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
        tenants_key: &str,
        scope_by_default: bool,
    ) -> laravel::Result<BTreeMap<String, Vec<Constraint>>> {
        let mut cache = BTreeMap::new();
        let mut paths = BTreeMap::new();
        for table in self.tables.keys() {
            let path = self.shortest(
                table,
                (tenants, tenants_key),
                scope_by_default,
                &mut cache,
                &[],
            );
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

/// Whether the path's last step reaches the tenants table through its key column.
fn reaches_key(path: &Path, tenants_key: &str) -> bool {
    path.steps.last().is_some_and(|step| {
        step.foreign_columns
            .iter()
            .any(|column| column == tenants_key)
    })
}

/// Paths through the tenants key first, then paths without nullable columns, then shorter ones.
fn preferable(path: &Path, best: &Path, tenants_key: &str) -> bool {
    if reaches_key(path, tenants_key) != reaches_key(best, tenants_key) {
        return reaches_key(path, tenants_key);
    }
    if nullable(path) != nullable(best) {
        return !nullable(path);
    }
    path.steps.len() < best.steps.len()
}

/// The `CREATE POLICY` statement for a table reached through `path` (`generateQuery`). Every
/// identifier is quoted; `variable` must pass [`validate_variable`].
#[must_use]
pub fn policy_for_path(
    schema: &str,
    table: &str,
    path: &[Constraint],
    tenants: &str,
    tenants_key: &str,
    variable: &str,
) -> String {
    let mut query = format!(
        "CREATE POLICY {} ON {} USING (\n",
        quote_ident(&format!("{table}_rls_policy")),
        qualified(schema, table)
    );
    for (index, step) in path.iter().enumerate() {
        let indentation = " ".repeat((index + 1) * 4);
        query.push_str(&indentation);
        if index != 0 {
            query.push_str("WHERE ");
        }
        if step.foreign_table == tenants {
            let column = step
                .foreign_columns
                .iter()
                .position(|column| column == tenants_key)
                .map_or(&step.local_columns[0], |position| {
                    &step.local_columns[position]
                });
            writeln!(
                query,
                "{}::text = current_setting('{variable}')",
                quote_ident(column)
            )
            .ok();
            continue;
        }
        writeln!(query, "{} IN (", columns(&step.local_columns)).ok();
        let selected: Vec<String> = step
            .foreign_columns
            .iter()
            .map(|c| quote_ident(c))
            .collect();
        writeln!(query, "{indentation}    SELECT {}", selected.join(", ")).ok();
        writeln!(
            query,
            "{indentation}    FROM {}",
            qualified(schema, &step.foreign_table)
        )
        .ok();
    }
    for depth in (1..path.len()).rev() {
        writeln!(query, "{})", " ".repeat(depth * 4)).ok();
    }
    query.push_str(");");
    query
}

/// The policies of every listed model (`TraitRLSManager::generateQueries`). Every identifier
/// is quoted; `variable` must pass [`validate_variable`].
#[must_use]
pub fn policies_for_models(
    schema: &str,
    models: &[RlsModel],
    variable: &str,
) -> BTreeMap<String, String> {
    models
        .iter()
        .map(|model| match model {
            RlsModel::Direct { table, tenant_column } => (
                table.clone(),
                format!(
                    "CREATE POLICY {} ON {} USING (\n    {}::text = current_setting('{variable}')\n);",
                    quote_ident(&format!("{table}_rls_policy")),
                    qualified(schema, table),
                    quote_ident(tenant_column)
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
                    "CREATE POLICY {} ON {} USING (\n    {} IN (\n        SELECT {}\n        FROM {}\n        WHERE {}::text = current_setting('{variable}')\n    )\n);",
                    quote_ident(&format!("{table}_rls_policy")),
                    qualified(schema, table),
                    quote_ident(foreign_key),
                    quote_ident(parent_key),
                    qualified(schema, parent_table),
                    quote_ident(parent_tenant_column)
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
    // The policy name is the first quoted identifier: `"<table>_rls_policy" ON`.
    let first = first.replacen("_rls_policy\" ON ", &format!("_rls_policy_{hash}\" ON "), 1);
    (hash, format!("{first}\n{body}\n{last}"))
}

/// An indirect policy reads its parent table as the tenant role, so the parent needs a policy
/// of its own (it is listed as a model) or must be a shared table.
///
/// # Errors
/// Returns [`Error::RlsCommentConstraint`] naming the first model whose parent isn't covered.
pub fn validate_indirect(models: &[RlsModel], shared_tables: &[String]) -> laravel::Result<()> {
    for model in models {
        if let RlsModel::Indirect {
            table,
            parent_table,
            ..
        } = model
        {
            let covered = models.iter().any(|other| match other {
                RlsModel::Direct { table, .. } | RlsModel::Indirect { table, .. } => {
                    table == parent_table
                }
            }) || shared_tables.contains(parent_table);
            if !covered {
                return Err(Error::RlsCommentConstraint(format!(
                    "the indirect RLS model `{table}` reads `{parent_table}`, which has no policy and isn't a shared table"
                ))
                .into());
            }
        }
    }
    Ok(())
}

/// Generate the policies the configuration describes.
///
/// # Errors
/// Returns database and graph errors.
pub async fn generate_policies(
    connection: &Connection,
) -> laravel::Result<BTreeMap<String, String>> {
    let config = TenancyConfig::current();
    let variable = &config.rls.session_variable;
    validate_variable(variable)?;
    let schema = &config.rls.schema;
    match &config.rls.manager {
        RlsManager::Models(models) => {
            validate_indirect(models, &config.rls.shared_tables)?;
            Ok(policies_for_models(schema, models, variable))
        }
        RlsManager::Table { scope_by_default } => {
            let (tenants, key) = (config.model.table, config.model.key);
            let graph = SchemaGraph::load(connection, schema).await?;
            Ok(graph
                .shortest_paths(tenants, key, *scope_by_default)?
                .into_iter()
                .map(|(table, path)| {
                    let query = policy_for_path(schema, &table, &path, tenants, key, variable);
                    (table, query)
                })
                .collect())
        }
    }
}

async fn policy_names(
    connection: &Connection,
    schema: &str,
) -> laravel::Result<Vec<(String, String)>> {
    let rows = connection
        .query(
            "SELECT tablename, policyname FROM pg_policies \
             WHERE schemaname = $1 AND policyname LIKE '%_rls_policy%'",
        )
        .bind(schema.to_owned())
        .use_write_connection()
        .select()
        .await?;
    rows.iter()
        .map(|row| Ok((row.try_get("tablename")?, row.try_get("policyname")?)))
        .collect()
}

/// The tables of `schema` whose policies are in effect: with row-level security enabled, and forced
/// when `force` is set.
async fn secured_tables(
    connection: &Connection,
    schema: &str,
    force: bool,
) -> laravel::Result<BTreeSet<String>> {
    let rows = connection
        .query(
            "SELECT c.relname AS name FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relrowsecurity AND (c.relforcerowsecurity OR NOT $2)",
        )
        .bind(schema.to_owned())
        .bind(force)
        .use_write_connection()
        .select()
        .await?;
    rows.iter().map(|row| row.try_get("name")).collect()
}

/// What [`create_policies`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyReport {
    /// One line per change.
    pub lines: Vec<String>,
    /// The tables that have a policy.
    pub tables: Vec<String>,
}

/// Create or refresh every policy, enable RLS on their tables and drop policies of tables that
/// no longer need one. Returns a report line per change.
///
/// # Errors
/// Returns database errors.
pub async fn create_policies(
    connection: &Connection,
    force: bool,
) -> laravel::Result<PolicyReport> {
    let config = TenancyConfig::current();
    let policies = generate_policies(connection).await?;
    let tables: Vec<String> = policies.keys().cloned().collect();
    let schema = config.rls.schema.clone();
    let existing = policy_names(connection, &schema).await?;
    let secured = secured_tables(connection, &schema, config.rls.force).await?;
    let mut report = Vec::new();
    for (table, policy) in &existing {
        if !policies.contains_key(table) {
            exec(connection, drop_policy(policy, &schema, table)).await?;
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
            exec(connection, drop_policy(policy, &schema, &table)).await?;
        }
        let create = current.is_none() || stale || force;
        if create {
            exec(connection, statement).await?;
        }
        // A policy does nothing while row-level security is off, and the role gets its grants.
        if create || !secured.contains(&table) {
            exec(
                connection,
                format!(
                    "ALTER TABLE {} ENABLE ROW LEVEL SECURITY",
                    qualified(&schema, &table)
                ),
            )
            .await?;
            if config.rls.force {
                exec(
                    connection,
                    format!(
                        "ALTER TABLE {} FORCE ROW LEVEL SECURITY",
                        qualified(&schema, &table)
                    ),
                )
                .await?;
            }
        }
        if create {
            report.push(format!("Created policy {expected}."));
        } else if !secured.contains(&table) {
            report.push(format!("Enabled row-level security on {table}."));
        } else {
            report.push(format!("Table {table} already has an up to date policy."));
        }
    }
    Ok(PolicyReport {
        lines: report,
        tables,
    })
}

/// Create the RLS role if missing and grant it access to `policy_tables` (the tables with a
/// policy) and [`RlsConfig::shared_tables`] only: every other privilege on the schema's tables,
/// including grants of earlier runs, is revoked, so central tables such as `tenants` stay out
/// of reach.
///
/// # Errors
/// Returns [`Error::Unsupported`] without configured credentials or when `shared_tables` lists
/// the tenants table, and database errors.
pub async fn create_rls_user(
    connection: &Connection,
    policy_tables: &[String],
) -> laravel::Result<bool> {
    let tenancy = TenancyConfig::current();
    let config = tenancy.rls;
    if config
        .shared_tables
        .iter()
        .any(|table| table == tenancy.model.table)
    {
        return Err(Error::Unsupported("the tenants table can't be an RLS shared table").into());
    }
    let (Some(username), Some(password)) = (config.username, config.password) else {
        return Err(Error::Unsupported("tenancy RLS user credentials are not configured").into());
    };
    database::validate_parameter(&username, database::ALLOWED_PARAMETER_CHARACTERS)?;
    database::validate_parameter(&password, database::ALLOWED_PASSWORD_CHARACTERS)?;
    let exists = !connection
        .query("SELECT usename FROM pg_user WHERE usename = $1")
        .bind(username.clone())
        .use_write_connection()
        .select()
        .await?
        .is_empty();
    if !exists {
        database::statement_with_password(
            connection,
            format!("CREATE USER \"{username}\" LOGIN PASSWORD '{password}'"),
            &password,
        )
        .await?;
    }
    let role = quote_ident(&username);
    let schema = quote_ident(&config.schema);
    exec(
        connection,
        format!(
            "REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM {role}; \
             GRANT USAGE ON SCHEMA {schema} TO {role}; \
             GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {schema} TO {role}"
        ),
    )
    .await?;
    for table in policy_tables.iter().chain(&config.shared_tables) {
        exec(
            connection,
            format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {} TO {role}",
                qualified(&config.schema, table)
            ),
        )
        .await?;
    }
    Ok(!exists)
}

fn drop_policy(policy: &str, schema: &str, table: &str) -> String {
    format!(
        "DROP POLICY {} ON {}",
        quote_ident(policy),
        qualified(schema, table)
    )
}

async fn exec(connection: &Connection, sql: String) -> laravel::Result<()> {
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
        let force = self.force;
        // Policies first, then the grants, in one transaction: a failure never leaves tables
        // the RLS role can read without a policy.
        let (created, report) = connection
            .transaction(async |_| {
                let report = create_policies(&connection, force).await?;
                let created = create_rls_user(&connection, &report.tables).await?;
                Ok((created, report))
            })
            .await?;
        if report.tables.is_empty() {
            console.warn(
                "No table of the RLS schema references the tenants table: no policy created.",
            );
        }
        for line in report.lines {
            console.line(line);
        }
        if created {
            console.info("RLS user created.");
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
        let app = laravel::config();
        let config = TenancyConfig::for_app(&app);
        let central =
            laravel::db::manager().configuration(&config.database.central_connection_name())?;
        let (Some(username), Some(password)) = (
            config.rls.username.as_deref(),
            config.rls.password.as_deref(),
        ) else {
            return Err(
                Error::Unsupported("tenancy RLS user credentials are not configured").into(),
            );
        };
        let variable = &config.rls.session_variable;
        validate_variable(variable)?;
        database::validate_parameter(username, database::ALLOWED_PARAMETER_CHARACTERS)?;
        database::validate_parameter(password, database::ALLOWED_PASSWORD_CHARACTERS)?;
        if database::driver_of(&central) != laravel::db::Driver::Postgres {
            return Err(Error::Unsupported("RLS needs a PostgreSQL connection").into());
        }
        // Same database, RLS role, no replicas (which would connect as the central role).
        let connection = database::derive_connection(central, None, Some((username, password)))?;
        Ok(connection.initialize(AssertSqlSafe(format!(
            "SET {variable} = {}",
            quote_literal(&tenant.id)
        ))))
    }
}

impl TenancyBootstrapper for PostgresRlsBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            // Not `tenant_rls_{key}`: that is the `tenant_{key}` connection of the tenant `rls_{key}`.
            let name = format!("rls_tenant_{}", tenant.id);
            database::refuse_application_connection(&tenant.id, &name)?;
            database::register_connection(&name, Self::connection_config(tenant)?);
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
            local_columns: vec![local.into()],
            foreign_table: table.into(),
            foreign_columns: vec!["id".into()],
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
    fn quote_literal_doubles_single_quotes() {
        assert_eq!(quote_literal("acme"), "'acme'");
        assert_eq!(
            quote_literal("o'brien'; DROP TABLE x; --"),
            "'o''brien''; DROP TABLE x; --'"
        );
    }

    #[test]
    fn shortest_paths_prefer_non_nullable_and_skip_no_rls() {
        let paths = graph().shortest_paths("tenants", "id", true).unwrap();
        assert_eq!(paths.keys().collect::<Vec<_>>(), ["comments", "posts"]);
        assert_eq!(paths["comments"].len(), 2, "the nullable direct path loses");
        let query = policy_for_path(
            "public",
            "comments",
            &paths["comments"],
            "tenants",
            "id",
            "my.current_tenant",
        );
        assert_eq!(
            query,
            "CREATE POLICY \"comments_rls_policy\" ON \"public\".\"comments\" USING (\n    \"post_id\" IN (\n        SELECT \"id\"\n        FROM \"public\".\"posts\"\n        WHERE \"tenant_id\"::text = current_setting('my.current_tenant')\n    )\n);"
        );
        let paths = graph().shortest_paths("tenants", "id", false).unwrap();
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
        assert!(graph.shortest_paths("tenants", "id", true).is_err());

        let (hash, statement) =
            hash_policy("CREATE POLICY \"t_rls_policy\" ON \"t\" USING (\n    x\n);");
        assert_eq!(hash.len(), 6);
        assert!(statement.starts_with(&format!(
            "CREATE POLICY \"t_rls_policy_{hash}\" ON \"t\" USING ("
        )));
    }

    #[test]
    fn identifiers_are_quoted_and_variables_validated() {
        assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
        assert!(validate_variable("my.current_tenant").is_ok());
        for bad in [
            "current_tenant",
            "my.tenant'); DROP TABLE x; --",
            "1x.y",
            "a.b.c",
        ] {
            assert!(validate_variable(bad).is_err(), "{bad}");
        }
        let composite = Constraint {
            local_columns: vec!["order_id".into(), "region".into()],
            foreign_table: "orders".into(),
            foreign_columns: vec!["id".into(), "region".into()],
            comment: None,
            nullable: false,
        };
        let query = policy_for_path(
            "public",
            "lines",
            &[composite, constraint("tenant_id", "tenants", false, None)],
            "tenants",
            "id",
            "my.current_tenant",
        );
        assert!(
            query.contains("(\"order_id\", \"region\") IN (\n        SELECT \"id\", \"region\""),
            "{query}"
        );
    }

    #[test]
    fn references_to_another_tenants_column_keep_a_policy_and_the_key_wins() {
        let mut graph = SchemaGraph::default();
        graph.tables.insert("tenants".into(), vec![]);
        let mut alternate = constraint("tenant_ref", "tenants", false, None);
        alternate.foreign_columns = vec!["public_id".into()];
        graph
            .tables
            .insert("documents".into(), vec![alternate.clone()]);
        graph.tables.insert(
            "notes".into(),
            vec![alternate, constraint("tenant_id", "tenants", true, None)],
        );
        let paths = graph.shortest_paths("tenants", "id", true).unwrap();
        assert_eq!(
            paths["documents"][0].local_columns,
            ["tenant_ref"],
            "fails closed"
        );
        assert_eq!(
            paths["notes"][0].local_columns,
            ["tenant_id"],
            "the key wins over nullability"
        );
    }

    #[test]
    fn indirect_models_need_a_covered_parent() {
        let comments = RlsModel::Indirect {
            table: "comments".into(),
            foreign_key: "post_id".into(),
            parent_table: "posts".into(),
            parent_key: "id".into(),
            parent_tenant_column: "tenant_id".into(),
        };
        let posts = RlsModel::Direct {
            table: "posts".into(),
            tenant_column: "tenant_id".into(),
        };
        assert!(validate_indirect(std::slice::from_ref(&comments), &[]).is_err());
        assert!(validate_indirect(&[comments.clone(), posts], &[]).is_ok());
        assert!(validate_indirect(&[comments], &["posts".to_owned()]).is_ok());
    }
}
