//! `tenants:*` console commands, as stancl/tenancy's `Commands`.
//!
//! laravel-rust has no public way to call one command from another, so `tenants:run` (which runs
//! an arbitrary Artisan command per tenant) has no equivalent; use [`run_for_multiple`] in a
//! command of your own instead.
//!
//! [`run_for_multiple`]: crate::run_for_multiple

use crate::{CurrentTenant, Domain, TenancyConfig, TenantId, database, maintenance};
use laravel::console::{Console, clap, command};

/// Tenant selection shared by the commands (`HasTenantOptions`).
#[derive(Debug, Clone, clap::Args)]
pub struct TenantOptions {
    /// The tenants to run for. Every tenant when empty.
    #[arg(long = "tenants", num_args = 1..)]
    pub tenants: Vec<TenantId>,
    /// Tenants to skip.
    #[arg(long = "skip-tenants", num_args = 1..)]
    pub skip_tenants: Vec<TenantId>,
    /// Include pending tenants.
    #[arg(long = "with-pending")]
    pub with_pending: bool,
}

impl TenantOptions {
    /// The selected tenants, in key order.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn tenants(&self) -> laravel::Result<Vec<CurrentTenant>> {
        let all = TenancyConfig::current()
            .model
            .all(self.with_pending)
            .await?;
        Ok(all
            .into_iter()
            .filter(|tenant| self.tenants.is_empty() || self.tenants.contains(&tenant.id))
            .filter(|tenant| !self.skip_tenants.contains(&tenant.id))
            .collect())
    }
}

async fn for_each<F>(
    console: &mut Console,
    options: &TenantOptions,
    skip_failing: bool,
    verb: &str,
    mut work: F,
) -> laravel::Result<()>
where
    F: AsyncFnMut(&CurrentTenant) -> laravel::Result<Vec<String>>,
{
    let mut failed = 0;
    for tenant in options.tenants().await? {
        console.info(format!("{verb} tenant {}", tenant.id));
        match work(&tenant).await {
            Ok(lines) => {
                for line in lines {
                    console.line(format!("  {line}"));
                }
            }
            Err(error) if skip_failing => {
                console.error(format!("{verb} failed for tenant {}: {error}", tenant.id));
                failed += 1;
            }
            Err(error) => return Err(error),
        }
    }
    if failed > 0 {
        return Err(laravel::abort_with(
            500,
            format!("{failed} tenant(s) failed."),
        ));
    }
    Ok(())
}

/// List tenants and their domains.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:list")]
pub struct ListTenants {
    #[command(flatten)]
    options: TenantOptions,
}

#[command]
impl ListTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenants = self.options.tenants().await?;
        console.info(format!("Listing {} tenants.", tenants.len()));
        for tenant in tenants {
            let domains: Vec<String> = Domain::of_tenant(tenant.id.clone())
                .await?
                .into_iter()
                .map(|domain| domain.domain)
                .collect();
            console.line(format!("id: {}  {}", tenant.id, domains.join(" / ")));
        }
        Ok(())
    }
}

/// Run migrations for tenant(s).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:migrate")]
pub struct MigrateTenants {
    #[command(flatten)]
    options: TenantOptions,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
}

#[command]
impl MigrateTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Migrating",
            async |tenant| {
                let ran = database::migrate_database(tenant).await?;
                Ok(if ran.is_empty() {
                    vec!["Nothing to migrate.".into()]
                } else {
                    ran.into_iter()
                        .map(|name| format!("Migrated {name}"))
                        .collect()
                })
            },
        )
        .await
    }
}

/// Drop every table and re-run migrations for tenant(s).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:migrate-fresh")]
pub struct MigrateFreshTenants {
    #[command(flatten)]
    options: TenantOptions,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
}

#[command]
impl MigrateFreshTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Refreshing",
            async |tenant| {
                let ran = database::migrate_fresh_database(tenant).await?;
                Ok(ran
                    .into_iter()
                    .map(|name| format!("Migrated {name}"))
                    .collect())
            },
        )
        .await
    }
}

/// Roll back migrations for tenant(s).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:rollback")]
pub struct RollbackTenants {
    #[command(flatten)]
    options: TenantOptions,
    /// Roll back this many migrations instead of the last batch.
    #[arg(long)]
    step: Option<usize>,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
}

#[command]
impl RollbackTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let step = self.step;
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Rolling back",
            async move |tenant| {
                let reverted = database::rollback_database(tenant, 1, step).await?;
                Ok(reverted
                    .into_iter()
                    .map(|name| format!("Rolled back {name}"))
                    .collect())
            },
        )
        .await
    }
}

/// Seed tenant database(s).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:seed")]
pub struct SeedTenants {
    #[command(flatten)]
    options: TenantOptions,
}

#[command]
impl SeedTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        for_each(console, &self.options, false, "Seeding", async |tenant| {
            database::seed_database(tenant).await?;
            Ok(vec!["Seeded.".into()])
        })
        .await
    }
}

/// Put tenants into maintenance mode.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:down")]
pub struct DownTenants {
    #[command(flatten)]
    options: TenantOptions,
    /// Redirect every request to this path.
    #[arg(long)]
    redirect: Option<String>,
    /// `Retry-After` seconds.
    #[arg(long)]
    retry: Option<u64>,
    /// `Refresh` seconds.
    #[arg(long)]
    refresh: Option<u64>,
    /// Secret path that bypasses maintenance mode.
    #[arg(long)]
    secret: Option<String>,
    /// Response status.
    #[arg(long)]
    status: Option<u16>,
    /// Paths that stay reachable.
    #[arg(long, num_args = 1..)]
    except: Vec<String>,
}

#[command]
impl DownTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let mode = maintenance::MaintenanceMode {
            except: self.except.clone(),
            redirect: self.redirect.clone(),
            retry: self.retry,
            refresh: self.refresh,
            secret: self.secret.clone(),
            status: self.status,
        };
        for_each(
            console,
            &self.options,
            false,
            "Putting down",
            async move |tenant| {
                maintenance::put_down(tenant.id.clone(), mode.clone()).await?;
                Ok(vec!["Tenant is now in maintenance mode.".into()])
            },
        )
        .await
    }
}

/// Bring tenants out of maintenance mode.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:up")]
pub struct UpTenants {
    #[command(flatten)]
    options: TenantOptions,
}

#[command]
impl UpTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        for_each(
            console,
            &self.options,
            false,
            "Bringing up",
            async |tenant| {
                maintenance::bring_up(tenant.id.clone()).await?;
                Ok(vec!["Tenant is now live.".into()])
            },
        )
        .await
    }
}

/// Create pending tenants until the pool holds `--count` (default tenant model only).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:pending-create")]
pub struct CreatePendingTenants {
    /// Pending tenants to keep ready.
    #[arg(long, default_value_t = 5)]
    count: usize,
}

#[command]
impl CreatePendingTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let created = crate::Tenant::fill_pending_pool(self.count).await?;
        console.info(format!("{created} pending tenant(s) created."));
        Ok(())
    }
}

/// Delete pending tenants (default tenant model only).
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:pending-clear")]
pub struct ClearPendingTenants {
    /// Only delete tenants pending for more than this many days.
    #[arg(long = "older-than-days")]
    older_than_days: Option<i64>,
}

#[command]
impl ClearPendingTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        use laravel::time::ToSpan;
        let cutoff = self
            .older_than_days
            .map(|days| laravel::now().timestamp() - (days * 24).hours());
        let deleted = crate::pending::clear_pending::<crate::Tenant>(cutoff).await?;
        console.info(format!("{deleted} pending tenant(s) deleted."));
        Ok(())
    }
}

/// Delete expired impersonation tokens.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:purge-impersonation-tokens")]
pub struct PurgeImpersonationTokens {
    /// Token lifetime in seconds.
    #[arg(long)]
    ttl: Option<i64>,
}

#[command]
impl PurgeImpersonationTokens {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let deleted = crate::impersonation::purge_expired(self.ttl).await?;
        console.info(format!("{deleted} expired impersonation token(s) deleted."));
        Ok(())
    }
}

/// Register every `tenants:*` command.
pub fn register(commands: &mut laravel::console::Commands) {
    commands
        .add::<ListTenants>()
        .add::<MigrateTenants>()
        .add::<MigrateFreshTenants>()
        .add::<RollbackTenants>()
        .add::<SeedTenants>()
        .add::<DownTenants>()
        .add::<UpTenants>()
        .add::<CreatePendingTenants>()
        .add::<ClearPendingTenants>()
        .add::<PurgeImpersonationTokens>()
        .add::<crate::rls::CreateRlsPolicies>();
}
