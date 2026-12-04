//! `tenants:*` console commands, as stancl/tenancy's `Commands`.
//!
//! laravel-rust has no public way to call one command from another, so `tenants:run` (which runs
//! an arbitrary Artisan command per tenant) has no equivalent; use [`run_for_multiple`] in a
//! command of your own instead.
//!
//! [`run_for_multiple`]: crate::run_for_multiple
//!
//! `tenants:migrate`, `tenants:migrate-fresh`, `tenants:rollback` and `tenants:seed` take
//! `-p/--processes <N>` (alias `--parallel`), as stancl/tenancy v4: with `N > 1` each tenant runs
//! in a process of its own, a new run of this binary (see [`spawn_for_tenant`]), up to `N` at once.
//! Processes rather than tasks, because a context's values (where the current tenant lives) are
//! shared by every future of the context, so two tenants can't be current in one command at once.

use crate::{CurrentTenant, Domain, TenancyConfig, TenantId, database, maintenance};
use laravel::console::{Console, Verbosity, clap, command};
use std::path::Path;
use std::process::{ExitStatus, Stdio};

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
        let model = TenancyConfig::current().model;
        // `--tenants` filters in the query: a tenant's process (`--tenants <id>`) reads one row.
        let selected = if self.tenants.is_empty() {
            model.all(self.with_pending).await?
        } else {
            model.only(&self.tenants, self.with_pending).await?
        };
        Ok(selected
            .into_iter()
            .filter(|tenant| !self.skip_tenants.contains(&tenant.id))
            .collect())
    }
}

/// How many tenants run at once (`-p/--processes`, as stancl/tenancy v4's `HasProcessesOption`).
#[derive(Debug, Clone, clap::Args)]
pub struct ProcessOptions {
    /// Run this many tenants at once, each in a process of its own. 1 runs them one by one in
    /// this process.
    #[arg(
        short = 'p',
        long = "processes",
        visible_alias = "parallel",
        default_value_t = 1,
        value_parser = clap::value_parser!(u16).range(1..)
    )]
    pub processes: u16,
}

/// The tenant processes of a command: how many run at once, and the command line each one runs
/// (before `--tenants <id>`).
struct Processes {
    count: usize,
    arguments: Vec<String>,
}

impl Processes {
    /// `verbosity` is the parent's, passed on so `-q` and `-v` reach every tenant's process.
    fn new(
        processes: &ProcessOptions,
        verbosity: Verbosity,
        command: &str,
        options: &TenantOptions,
        extra: impl IntoIterator<Item = String>,
    ) -> Self {
        let mut arguments = vec![command.to_owned()];
        let verbosity = match verbosity {
            Verbosity::Quiet => Some("-q"),
            Verbosity::Normal => None,
            Verbosity::Verbose => Some("-v"),
            Verbosity::VeryVerbose => Some("-vv"),
            Verbosity::Debug => Some("-vvv"),
        };
        arguments.extend(verbosity.map(str::to_owned));
        if options.with_pending {
            arguments.push("--with-pending".into());
        }
        arguments.extend(extra);
        Self {
            count: usize::from(processes.processes),
            arguments,
        }
    }
}

/// What a tenant's process printed, and how it exited.
#[derive(Debug)]
pub struct TenantProcessOutput {
    /// The tenant the process ran for.
    pub tenant: TenantId,
    /// The process's exit status.
    pub status: ExitStatus,
    /// Its standard output.
    pub stdout: String,
    /// Its standard error.
    pub stderr: String,
}

/// Run `executable` (normally this binary, [`std::env::current_exe`]) for one tenant:
/// `<executable> <arguments…> --tenants <tenant>`, without standard input and with `NO_COLOR` set,
/// and wait for it, keeping its output. The process is killed if the returned future is dropped.
///
/// # Errors
/// Returns the error of starting or waiting for the process. A process that fails is not an
/// error: check [`TenantProcessOutput::status`].
pub async fn spawn_for_tenant(
    executable: &Path,
    arguments: &[String],
    tenant: TenantId,
) -> std::io::Result<TenantProcessOutput> {
    let output = tokio::process::Command::new(executable)
        .args(arguments)
        .arg("--tenants")
        .arg(tenant.to_string())
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await?;
    Ok(TenantProcessOutput {
        tenant,
        status: output.status,
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

async fn for_each<F>(
    console: &mut Console,
    options: &TenantOptions,
    skip_failing: bool,
    verb: &str,
    processes: Option<Processes>,
    mut work: F,
) -> laravel::Result<()>
where
    F: AsyncFnMut(&CurrentTenant) -> laravel::Result<Vec<String>>,
{
    if let Some(processes) = processes.filter(|processes| processes.count > 1) {
        let tenants = options.tenants().await?;
        return for_each_process(console, tenants, skip_failing, verb, &processes).await;
    }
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

/// [`for_each`] with each tenant in a process of its own, up to `processes.count` at once. Each
/// tenant's output is printed when its process ends, every line prefixed with the tenant's id.
/// Without `skip_failing`, no tenant starts after the first failure; the running ones finish.
async fn for_each_process(
    console: &mut Console,
    tenants: Vec<CurrentTenant>,
    skip_failing: bool,
    verb: &str,
    processes: &Processes,
) -> laravel::Result<()> {
    let executable = std::env::current_exe().map_err(|error| {
        laravel::abort_with(
            500,
            format!("Can't find this binary to run tenants in processes: {error}"),
        )
    })?;
    let total = tenants.len();
    let mut waiting = tenants.into_iter().map(|tenant| tenant.id);
    let mut running = tokio::task::JoinSet::new();
    let start = |running: &mut tokio::task::JoinSet<_>, tenant: TenantId| {
        let executable = executable.clone();
        let arguments = processes.arguments.clone();
        running.spawn(async move {
            (
                tenant,
                spawn_for_tenant(&executable, &arguments, tenant).await,
            )
        });
    };
    console.info(format!(
        "{verb} {total} tenant(s), {} at a time.",
        processes.count.min(total.max(1))
    ));
    for tenant in waiting.by_ref().take(processes.count) {
        start(&mut running, tenant);
    }
    let mut failed = Vec::new();
    let mut finished = 0;
    while let Some(joined) = running.join_next().await {
        let (tenant, outcome) =
            joined.map_err(|error| laravel::abort_with(500, error.to_string()))?;
        finished += 1;
        match outcome {
            Ok(output) => {
                // The console writes status lines (`info`, `error`) to stderr and the rest to
                // stdout; the two streams can't be interleaved again, so status comes first.
                // Plain stderr doesn't say which lines were errors: a failed tenant's are shown
                // as errors, and so is everything under `-q` (the process got `-q` too, so what it
                // wrote there is what it reports even then); otherwise they are status lines.
                let errors = !output.status.success() || console.is_quiet();
                for line in output.stderr.lines().filter(|line| !line.trim().is_empty()) {
                    let line = format!("[{tenant}] {}", line.trim_start());
                    if errors {
                        console.error(line);
                    } else {
                        console.info(line);
                    }
                }
                for line in output.stdout.lines().filter(|line| !line.trim().is_empty()) {
                    console.line(format!("[{tenant}] {}", line.trim_start()));
                }
                if !output.status.success() {
                    console.error(format!(
                        "[{tenant}] {verb} failed for tenant {tenant} ({}).",
                        output.status
                    ));
                    failed.push(tenant);
                }
            }
            Err(error) => {
                console.error(format!(
                    "[{tenant}] Can't run {}: {error}",
                    executable.display()
                ));
                failed.push(tenant);
            }
        }
        if (failed.is_empty() || skip_failing)
            && let Some(next) = waiting.next()
        {
            start(&mut running, next);
        }
    }
    if failed.is_empty() {
        return Ok(());
    }
    let ids: Vec<String> = failed.iter().map(ToString::to_string).collect();
    let not_started = total - finished;
    let not_started = if not_started > 0 {
        format!(" {not_started} tenant(s) not started.")
    } else {
        String::new()
    };
    let message = format!(
        "{} tenant(s) failed: {}.{not_started}",
        failed.len(),
        ids.join(", ")
    );
    Err(laravel::abort_with(500, message))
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
    #[command(flatten)]
    processes: ProcessOptions,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
}

#[command]
impl MigrateTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let verbosity = console.verbosity();
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Migrating",
            Some(Processes::new(
                &self.processes,
                verbosity,
                "tenants:migrate",
                &self.options,
                [],
            )),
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
    #[command(flatten)]
    processes: ProcessOptions,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
}

#[command]
impl MigrateFreshTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let verbosity = console.verbosity();
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Refreshing",
            Some(Processes::new(
                &self.processes,
                verbosity,
                "tenants:migrate-fresh",
                &self.options,
                [],
            )),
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
    #[command(flatten)]
    processes: ProcessOptions,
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
        let verbosity = console.verbosity();
        for_each(
            console,
            &self.options,
            self.skip_failing,
            "Rolling back",
            Some(Processes::new(
                &self.processes,
                verbosity,
                "tenants:rollback",
                &self.options,
                step.map(|step| ["--step".to_owned(), step.to_string()])
                    .into_iter()
                    .flatten(),
            )),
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
    #[command(flatten)]
    processes: ProcessOptions,
}

#[command]
impl SeedTenants {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let processes = Processes::new(
            &self.processes,
            console.verbosity(),
            "tenants:seed",
            &self.options,
            [],
        );
        for_each(
            console,
            &self.options,
            false,
            "Seeding",
            Some(processes),
            async |tenant| {
                database::seed_database(tenant).await?;
                Ok(vec!["Seeded.".into()])
            },
        )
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
            None,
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
            None,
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
