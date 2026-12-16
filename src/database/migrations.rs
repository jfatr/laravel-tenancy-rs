//! Tenant migrations.
//!
//! laravel-rust's migrator only runs forward (it has no rollback) and records in a fixed
//! `migrations` table, so tenant migrations have their own runner: it records ran migrations in
//! each tenant database's `tenant_migrations` table, runs each migration in a transaction, and
//! rolls back migrations that declare a `down` step.

use std::collections::HashMap;

use crate::{BoxFuture, Error};
use laravel::db::{self, AssertSqlSafe, Connection, Transaction};

/// One step of a migration, usually `|tx| Box::pin(module::migrate(tx))`.
pub type MigrationStep =
    for<'a, 'c> fn(&'a mut Transaction<'c>) -> BoxFuture<'a, laravel::Result<()>>;

/// The table recording ran tenant migrations.
pub const MIGRATIONS_TABLE: &str = "tenant_migrations";

/// One tenant migration.
#[derive(Clone, Copy)]
pub struct TenantMigration {
    /// Unique name; migrations run in name order.
    pub name: &'static str,
    /// Applies the migration.
    pub up: MigrationStep,
    /// Reverts the migration, when it can be rolled back.
    pub down: Option<MigrationStep>,
}

impl std::fmt::Debug for TenantMigration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantMigration")
            .field("name", &self.name)
            .field("reversible", &self.down.is_some())
            .finish_non_exhaustive()
    }
}

/// The migrations of every tenant database, in name order.
///
/// ```ignore
/// let migrations = laravel_tenancy::tenant_migrations! {
///     "2026_12_01_000000_create_issues" => tenant::create_issues::migrate, down = tenant::create_issues::rollback;
///     "2026_12_02_000000_add_priority" => tenant::add_priority::migrate;
/// };
/// ```
#[derive(Clone, Default, Debug)]
pub struct TenantMigrations {
    migrations: Vec<TenantMigration>,
}

/// One row of [`TenantMigrations::status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    /// The migration's name.
    pub name: String,
    /// The batch it ran in, or `None` when pending.
    pub batch: Option<i64>,
}

impl TenantMigrations {
    /// No migrations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an irreversible migration.
    #[must_use]
    pub fn add(self, name: &'static str, up: MigrationStep) -> Self {
        self.push(TenantMigration {
            name,
            up,
            down: None,
        })
    }

    /// Add a migration that can be rolled back.
    #[must_use]
    pub fn add_reversible(
        self,
        name: &'static str,
        up: MigrationStep,
        down: MigrationStep,
    ) -> Self {
        self.push(TenantMigration {
            name,
            up,
            down: Some(down),
        })
    }

    fn push(mut self, migration: TenantMigration) -> Self {
        match self.index(migration.name) {
            Ok(index) => self.migrations[index] = migration,
            Err(index) => self.migrations.insert(index, migration),
        }
        self
    }

    fn index(&self, name: &str) -> Result<usize, usize> {
        self.migrations
            .binary_search_by(|migration| migration.name.cmp(name))
    }

    /// The migrations, in name order.
    #[must_use]
    pub fn all(&self) -> &[TenantMigration] {
        &self.migrations
    }

    async fn ensure_table(connection: &Connection) -> laravel::Result<()> {
        if !connection.schema().has_table(MIGRATIONS_TABLE).await? {
            connection
                .schema()
                .create(MIGRATIONS_TABLE, |table| {
                    table.id();
                    table.string("migration").unique();
                    table.big_integer("batch");
                })
                .await?;
        }
        Ok(())
    }

    async fn ran(connection: &Connection) -> laravel::Result<Vec<(String, i64)>> {
        let rows = db::query!(
            connection,
            "SELECT migration, batch FROM tenant_migrations ORDER BY batch, id"
        )
        .select()
        .await?;
        rows.iter()
            .map(|row| Ok((row.try_get("migration")?, row.try_get("batch")?)))
            .collect()
    }

    // Migration names are unique in tenant_migrations. Only rollback needs batch/id order.
    async fn batches(connection: &Connection) -> laravel::Result<HashMap<String, i64>> {
        Ok(Self::ran(connection).await?.into_iter().collect())
    }

    /// Run pending migrations on `connection` in a new batch and return their names.
    ///
    /// # Errors
    /// Returns the first failing migration's error; earlier migrations stay applied.
    pub async fn migrate(&self, connection: &Connection) -> laravel::Result<Vec<&'static str>> {
        Self::ensure_table(connection).await?;
        let ran = Self::batches(connection).await?;
        let batch = ran.values().copied().max().unwrap_or(0) + 1;
        let mut applied = Vec::new();
        for migration in &self.migrations {
            if ran.contains_key(migration.name) {
                continue;
            }
            let name = migration.name;
            let up = migration.up;
            connection
                .transaction(async |tx| {
                    up(tx).await?;
                    db::query!(
                        tx,
                        "INSERT INTO tenant_migrations (migration, batch) VALUES ({name}, {batch})"
                    )
                    .statement()
                    .await?;
                    Ok(())
                })
                .await?;
            applied.push(name);
        }
        Ok(applied)
    }

    /// Roll back the last `batches` batches (or the last `steps` migrations when `steps` is
    /// set) and return the names rolled back, newest first.
    ///
    /// # Errors
    /// Returns [`Error::IrreversibleMigration`] for a migration without `down`, before reverting it.
    pub async fn rollback(
        &self,
        connection: &Connection,
        batches: usize,
        steps: Option<usize>,
    ) -> laravel::Result<Vec<String>> {
        Self::ensure_table(connection).await?;
        // Equal batches are contiguous in the query's ORDER BY batch, id.
        let mut previous = None;
        let mut remaining = batches;
        let mut reverted = Vec::new();
        for (name, batch) in Self::ran(connection)
            .await?
            .into_iter()
            .rev()
            .take(steps.unwrap_or(usize::MAX))
        {
            if steps.is_none() && previous != Some(batch) {
                if remaining == 0 {
                    break;
                }
                remaining -= 1;
                previous = Some(batch);
            }
            let index = self
                .index(&name)
                .map_err(|_| Error::IrreversibleMigration(name.clone()))?;
            let migration = &self.migrations[index];
            let down = migration
                .down
                .ok_or_else(|| Error::IrreversibleMigration(name.clone()))?;
            let recorded = name.clone();
            connection
                .transaction(async |tx| {
                    down(tx).await?;
                    db::query!(
                        tx,
                        "DELETE FROM tenant_migrations WHERE migration = {recorded}"
                    )
                    .statement()
                    .await?;
                    Ok(())
                })
                .await?;
            reverted.push(name);
        }
        Ok(reverted)
    }

    /// Drop every table of the tenant database and run every migration, as `migrate:fresh`.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn fresh(&self, connection: &Connection) -> laravel::Result<Vec<&'static str>> {
        drop_all_tables(connection).await?;
        self.migrate(connection).await
    }

    /// Every migration with the batch it ran in.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn status(&self, connection: &Connection) -> laravel::Result<Vec<MigrationStatus>> {
        Self::ensure_table(connection).await?;
        let ran = Self::batches(connection).await?;
        Ok(self
            .migrations
            .iter()
            .map(|migration| MigrationStatus {
                name: migration.name.to_owned(),
                batch: ran.get(migration.name).copied(),
            })
            .collect())
    }
}

/// Drop every table of a database, as `db:wipe`.
///
/// # Errors
/// Returns database errors.
pub async fn drop_all_tables(connection: &Connection) -> laravel::Result<()> {
    let tables = connection.schema().tables().await?;
    let driver = connection.driver();
    let mysql = matches!(driver, db::Driver::MySql | db::Driver::MariaDb);
    let mut statements: Vec<String> = Vec::new();
    if mysql {
        // MySQL: drop the foreign keys first instead of toggling FOREIGN_KEY_CHECKS, a session
        // setting that would outlive a failure on the pooled connection.
        for table in &tables {
            for key in connection.schema().foreign_keys(&table.name).await? {
                if let Some(name) = &key.name {
                    statements.push(format!(
                        "ALTER TABLE {} DROP FOREIGN KEY {}",
                        quote(&table.name, '`'),
                        quote(name, '`')
                    ));
                }
            }
        }
    }
    statements.extend(
        tables
            .iter()
            .filter(|table| !(driver == db::Driver::Sqlite && table.name.starts_with("sqlite_")))
            .map(|table| match driver {
                db::Driver::Postgres => format!(
                    "DROP TABLE IF EXISTS {}.{} CASCADE",
                    quote(&table.schema, '"'),
                    quote(&table.name, '"')
                ),
                db::Driver::MySql | db::Driver::MariaDb => {
                    format!("DROP TABLE IF EXISTS {}", quote(&table.name, '`'))
                }
                db::Driver::Sqlite => format!("DROP TABLE IF EXISTS {}", quote(&table.name, '"')),
            }),
    );
    // One transaction runs every statement on one connection. SQLite's deferred foreign keys
    // last until that transaction ends; PostgreSQL cascades; nothing changes session settings.
    connection
        .transaction(async |tx| {
            if driver == db::Driver::Sqlite {
                tx.query("PRAGMA defer_foreign_keys = ON")
                    .unprepared()
                    .await?;
            }
            for statement in &statements {
                tx.query(AssertSqlSafe(statement.clone()))
                    .unprepared()
                    .await?;
            }
            Ok(())
        })
        .await
}

/// Quote an identifier with `quote`, doubling the quote character inside it.
fn quote(identifier: &str, quote: char) -> String {
    let doubled = identifier.replace(quote, &format!("{quote}{quote}"));
    format!("{quote}{doubled}{quote}")
}

/// Build [`TenantMigrations`] from `async fn(&mut Transaction<'_>) -> laravel::Result<()>`
/// functions, with optional `down` steps.
///
/// ```ignore
/// let migrations = laravel_tenancy::tenant_migrations! {
///     "2026_12_01_000000_create_issues" => create_issues::migrate, down = create_issues::rollback;
/// };
/// ```
#[macro_export]
macro_rules! tenant_migrations {
    ($($name:literal => $up:path $(, down = $down:path)?);* $(;)?) => {{
        let migrations = $crate::database::TenantMigrations::new();
        $(
            let migrations = $crate::tenant_migrations!(@add migrations, $name, $up $(, $down)?);
        )*
        migrations
    }};
    (@add $migrations:ident, $name:literal, $up:path) => {
        $migrations.add($name, |tx| ::std::boxed::Box::pin($up(tx)))
    };
    (@add $migrations:ident, $name:literal, $up:path, $down:path) => {
        $migrations.add_reversible(
            $name,
            |tx| ::std::boxed::Box::pin($up(tx)),
            |tx| ::std::boxed::Box::pin($down(tx)),
        )
    };
}
