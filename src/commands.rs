//! `tenants:*` console commands, as stancl/tenancy's `Commands`.
//!
//! [`RunTenants`] (`tenants:run`) runs any command once per tenant. laravel-rust has no public
//! way to call one command from another inside the same context, so it runs the command in a
//! subprocess per tenant, or in-process for commands registered as [`TenantCommand`]s.
//!
//! `tenants:migrate`, `tenants:migrate-fresh`, `tenants:rollback` and `tenants:seed` take
//! `-p/--processes <N>` (alias `--parallel`), as stancl/tenancy v4: with `N > 1` each tenant runs
//! in a process of its own, a new run of this binary (see [`spawn_for_tenant`]), up to `N` at once.
//! Processes rather than tasks, because a context's values (where the current tenant lives) are
//! shared by every future of the context, so two tenants can't be current in one command at once.

use crate::{
    BoxFuture, CurrentTenant, Domain, TenancyConfig, TenantId, TenantModelHandle, database,
    maintenance,
};
use laravel::console::{Console, Verbosity, clap, command};
use laravel::container::Inject;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ffi::OsString,
    fmt,
    path::PathBuf,
    sync::Arc,
};

/// Environment variable naming the tenant a `tenants:run` subprocess runs for.
///
/// When it is set, [`TenancyServiceProvider`](crate::TenancyServiceProvider) initializes that
/// tenant at boot for the whole process: [`current`](crate::current) and the bootstrappers'
/// state fall back to it in every context, and with database tenancy its connection becomes the
/// default connection.
pub const RUN_TENANT_ENV: &str = "TENANCY_RUN_TENANT";

/// Environment variable naming, as the hex of its UTF-8 bytes, the tenant of a `tenants:run`
/// subprocess whose key holds a NUL, which [`RUN_TENANT_ENV`] can't carry. Read before
/// [`RUN_TENANT_ENV`]; the spawner sets only one of the two.
pub const RUN_TENANT_HEX_ENV: &str = "TENANCY_RUN_TENANT_HEX";

/// Environment variable overriding the executable `tenants:run` and `-p/--processes` spawn,
/// which is [`std::env::current_exe`] otherwise.
pub const RUN_EXECUTABLE_ENV: &str = "TENANCY_RUN_EXECUTABLE";

/// Tenant selection shared by the commands (`HasTenantOptions`). Built by clap (`#[command(flatten)]`)
/// or from [`Default`], then its fields set: it may gain fields.
#[derive(Debug, Clone, Default, clap::Args)]
#[non_exhaustive]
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
    /// A tenant to run for, as the hex of its key's UTF-8 bytes: how a tenant process gets a key
    /// holding a NUL, which a command line can't carry. Added to `--tenants`.
    #[arg(long = "tenant-hex", hide = true)]
    pub tenant_hex: Option<String>,
}

impl TenantOptions {
    /// The selected tenants, in key order.
    ///
    /// # Errors
    /// Returns database errors.
    pub async fn tenants(&self) -> laravel::Result<Vec<CurrentTenant>> {
        let tenants = self.named()?;
        // Both lists filter in the query, under the key column's collation, in one read: a
        // tenant's process (`--tenants=<key>`) reads one row.
        let ids = (!tenants.is_empty()).then_some(tenants.as_slice());
        TenancyConfig::current()
            .model
            .select(ids, &self.skip_tenants, self.with_pending)
            .await
    }

    /// The keys of [`tenants`](Self::tenants), without the rest of their rows.
    async fn keys(&self) -> laravel::Result<Vec<TenantId>> {
        let tenants = self.named()?;
        let ids = (!tenants.is_empty()).then_some(tenants.as_slice());
        TenancyConfig::current()
            .model
            .select_keys(ids, &self.skip_tenants, self.with_pending)
            .await
    }

    /// [`tenants`](Self::tenants), read a few at a time.
    async fn selected(&self) -> laravel::Result<Selected> {
        Ok(Selected {
            model: TenancyConfig::current().model,
            keys: self.keys().await?.into_iter(),
            read: VecDeque::new(),
        })
    }

    /// The keys `--tenants` and `--tenant-hex` name.
    fn named(&self) -> laravel::Result<Vec<TenantId>> {
        let mut tenants = self.tenants.clone();
        if let Some(hex) = &self.tenant_hex {
            tenants.push(crate::current::key_from_hex(hex).ok_or_else(|| {
                laravel::abort_with(
                    500,
                    format!("--tenant-hex is not a hex tenant key: `{hex}`"),
                )
            })?);
        }
        Ok(tenants)
    }
}

/// The tenants of a command, chosen when it starts and read a few at a time, so it holds the
/// attributes of a few tenants however many it runs for.
struct Selected {
    model: TenantModelHandle,
    keys: std::vec::IntoIter<TenantId>,
    read: VecDeque<CurrentTenant>,
}

impl Selected {
    /// Tenants read at once.
    const CHUNK: usize = 100;

    /// The next tenant, in key order. One deleted since the command started is left out.
    async fn next(&mut self) -> laravel::Result<Option<CurrentTenant>> {
        while self.read.is_empty() {
            let keys: Vec<TenantId> = self.keys.by_ref().take(Self::CHUNK).collect();
            if keys.is_empty() {
                return Ok(None);
            }
            // The keys were chosen with or without pending tenants already.
            let mut rows: HashMap<TenantId, CurrentTenant> = self
                .model
                .only(&keys, true)
                .await?
                .into_iter()
                .map(|tenant| (tenant.id.clone(), tenant))
                .collect();
            for key in keys {
                // A read replica other than the one that listed the keys may not have the row yet.
                let tenant = match rows.remove(&key) {
                    Some(tenant) => Some(tenant),
                    None => self.model.find_fresh(key).await?,
                };
                self.read.extend(tenant);
            }
        }
        Ok(self.read.pop_front())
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
/// (before `--tenants=<key>`).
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

/// The executable tenant processes run: [`RUN_EXECUTABLE_ENV`] when set, this binary otherwise.
fn executable() -> laravel::Result<PathBuf> {
    match std::env::var_os(RUN_EXECUTABLE_ENV) {
        Some(path) if !path.is_empty() => Ok(PathBuf::from(path)),
        _ => std::env::current_exe().map_err(|error| {
            laravel::abort_with(
                500,
                format!("Can't find this binary to run tenants in processes: {error}"),
            )
        }),
    }
}

/// How a tenant process is told its tenant.
#[derive(Debug, Clone, Copy)]
enum TenantSelection {
    /// `--tenants=<key>`, one argument, after the arguments, for a `tenants:*` command (a key
    /// holding a NUL, which no argument can carry, as `--tenant-hex=<hex of the key>`); the child
    /// boots central even when this process is a `tenants:run` subprocess.
    Option,
    /// [`RUN_TENANT_ENV`] (a key holding a NUL in [`RUN_TENANT_HEX_ENV`]), with `--no-interaction`
    /// before the arguments, for any command (`tenants:run`): the whole process belongs to the
    /// tenant.
    Environment,
}

/// The process that runs `executable <arguments…>` for `tenant`, killed when its handle (or the
/// future waiting for it) is dropped. Stdio is inherited unless the caller sets it.
fn tenant_process(
    executable: &Path,
    arguments: &[impl AsRef<std::ffi::OsStr>],
    tenant: &str,
    selection: TenantSelection,
) -> tokio::process::Command {
    let mut process = tokio::process::Command::new(executable);
    // A child of a `tenants:run` subprocess would boot as that process's tenant; the spawner
    // sets at most one of the two below.
    process
        .kill_on_drop(true)
        .env_remove(RUN_TENANT_ENV)
        .env_remove(RUN_TENANT_HEX_ENV);
    // A NUL can't be passed in an argument or an environment variable: such a key goes as hex.
    let hex = tenant
        .contains('\0')
        .then(|| crate::current::hex_key(tenant));
    match (selection, hex) {
        (TenantSelection::Option, None) => {
            // One argument, so a key that starts with `-` stays a value.
            process.args(arguments).arg(format!("--tenants={tenant}"));
        }
        (TenantSelection::Option, Some(hex)) => {
            process.args(arguments).arg(format!("--tenant-hex={hex}"));
        }
        (TenantSelection::Environment, hex) => {
            process.arg("--no-interaction").args(arguments);
            match hex {
                None => process.env(RUN_TENANT_ENV, tenant),
                Some(hex) => process.env(RUN_TENANT_HEX_ENV, hex),
            };
        }
    }
    process
}

/// Run `executable` (normally this binary, [`std::env::current_exe`]) for one tenant:
/// `<executable> <arguments…> --tenants=<key>` (one argument, so a key starting with `-` stays
/// a value; a key holding a NUL as `--tenant-hex=<hex of the key>`), without standard input and with `NO_COLOR` set,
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
    let output = tenant_process(executable, arguments, &tenant, TenantSelection::Option)
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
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
        let tenants = options.keys().await?;
        return for_each_process(console, tenants, skip_failing, verb, &processes).await;
    }
    let mut failed = 0;
    let mut tenants = options.selected().await?;
    while let Some(tenant) = tenants.next().await? {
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
    tenants: Vec<TenantId>,
    skip_failing: bool,
    verb: &str,
    processes: &Processes,
) -> laravel::Result<()> {
    let executable = executable()?;
    let total = tenants.len();
    let mut waiting = tenants.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let start = |running: &mut tokio::task::JoinSet<_>, tenant: TenantId| {
        let executable = executable.clone();
        let arguments = processes.arguments.clone();
        running.spawn(async move {
            (
                tenant.clone(),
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

/// The domains of each of `tenants`, in one query.
async fn domains_of(tenants: &[TenantId]) -> laravel::Result<Vec<Vec<String>>> {
    let rows = Domain::central_query()
        .filter(Domain::tenant_id.is_in(tenants.to_vec()))
        .order_by(Domain::id)
        .get()
        .await?;
    let mut domains: HashMap<TenantId, Vec<String>> = HashMap::new();
    for row in rows {
        domains.entry(row.tenant_id).or_default().push(row.domain);
    }
    let mut listed: Vec<Vec<String>> = tenants
        .iter()
        .map(|tenant| domains.remove(tenant).unwrap_or_default())
        .collect();
    if !domains.is_empty() {
        // A domain may spell its tenant's key otherwise (`ACME`, `acme`) under a case-insensitive
        // collation, by which only the database matches them.
        for (tenant, listed) in tenants.iter().zip(&mut listed) {
            let rows = Domain::of_tenant(tenant.clone()).await?;
            *listed = rows.into_iter().map(|row| row.domain).collect();
        }
    }
    Ok(listed)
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
        /// Tenants whose domains are read in one query.
        const CHUNK: usize = 500;
        let tenants = self.options.keys().await?;
        console.info(format!("Listing {} tenants.", tenants.len()));
        for chunk in tenants.chunks(CHUNK) {
            for (tenant, domains) in chunk.iter().zip(domains_of(chunk).await?) {
                console.line(format!("id: {tenant}  {}", domains.join(" / ")));
            }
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
    #[arg(long = "older-than-days", value_parser = clap::value_parser!(i64).range(0..=36_500))]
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

/// A command `tenants:run` runs in this process, inside [`run`](crate::run) for each tenant,
/// instead of in a subprocess. Register it with
/// [`TenancyServiceProvider::tenant_command`](crate::TenancyServiceProvider::tenant_command).
///
/// ```ignore
/// /// Recount every project's open issues.
/// #[derive(clap::Parser)]
/// #[command(name = "projects:recount")]
/// struct Recount {
///     #[arg(long)]
///     dry_run: bool,
/// }
///
/// impl TenantCommand for Recount {
///     async fn handle(self, console: &mut Console) -> laravel::Result<()> {
///         let projects = Project::query().count().await?; // the tenant's database
///         console.line(format!("{projects} projects"));
///         Ok(())
///     }
/// }
/// ```
pub trait TenantCommand: clap::Parser + Send + 'static {
    /// Run the command with the tenant current.
    fn handle(self, console: &mut Console) -> impl Future<Output = laravel::Result<()>> + Send;
}

type Runner = Arc<
    dyn for<'a> Fn(
            CurrentTenant,
            Vec<OsString>,
            &'a mut Console,
        ) -> BoxFuture<'a, laravel::Result<u8>>
        + Send
        + Sync,
>;

/// The [`TenantCommand`]s `tenants:run` runs in-process, by name.
#[derive(Clone, Default)]
pub struct TenantCommands {
    commands: BTreeMap<String, Runner>,
}

impl fmt::Debug for TenantCommands {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.commands.keys()).finish()
    }
}

impl TenantCommands {
    /// Register `C` under its clap name.
    pub fn add<C: TenantCommand>(&mut self) -> &mut Self {
        let name = <C as clap::CommandFactory>::command().get_name().to_owned();
        let program = name.clone();
        let runner: Runner = Arc::new(move |tenant, arguments, console| {
            let program = program.clone();
            Box::pin(async move {
                let parsed =
                    C::try_parse_from(std::iter::once(OsString::from(program)).chain(arguments));
                let command = match parsed {
                    Ok(command) => command,
                    Err(error) => {
                        let code = u8::try_from(error.exit_code()).unwrap_or(2);
                        if error.use_stderr() {
                            console.error(error.to_string());
                        } else {
                            console.line(error.to_string());
                        }
                        return Ok(code);
                    }
                };
                crate::tenancy::run_current(tenant, || command.handle(console)).await??;
                Ok(0)
            })
        });
        self.commands.insert(name, runner);
        self
    }

    /// Whether a command named `name` runs in-process.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.commands.contains_key(name)
    }

    /// The names of the in-process commands.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.commands.keys().map(String::as_str)
    }
}

/// Run a command for tenant(s), as stancl/tenancy's `tenants:run`.
///
/// ```text
/// app tenants:run --tenants <id> --skip-failing -- reports:send --since "last monday"
/// ```
///
/// Put `--` before the command when it follows `--tenants` or `--skip-tenants`, which take
/// several values. The command's arguments are passed on unchanged, without re-splitting.
///
/// A command registered as a [`TenantCommand`] runs in this process inside [`run`](crate::run).
/// Any other command runs in a subprocess per tenant: the application's own executable
/// ([`RUN_EXECUTABLE_ENV`] overrides it) with `--no-interaction <command> <arguments…>` and
/// [`RUN_TENANT_ENV`] set to the tenant's key, so the whole subprocess belongs to the tenant (see
/// [`RUN_TENANT_ENV`]). The subprocess inherits stdin, stdout and stderr.
///
/// In that subprocess the tenant's connection is the default for everything that names no
/// connection, so it refuses queue workers, schedulers and servers (`queue:work`,
/// `queue:listen`, `schedule:work`, `schedule:run`, `serve`): run them outside `tenants:run`.
///
/// Without `--skip-failing`, the first tenant whose command fails stops the run, and
/// `tenants:run` exits with that command's status. With it, every tenant runs and `tenants:run`
/// exits with status 1 when any failed.
///
/// [`TenancyServiceProvider`](crate::TenancyServiceProvider) registers it, because its boot is what
/// makes the subprocess belong to the tenant; [`register`] leaves it out.
#[derive(Debug, clap::Parser)]
#[command(name = "tenants:run")]
pub struct RunTenants {
    #[command(flatten)]
    options: TenantOptions,
    /// Continue with the next tenant when one fails.
    #[arg(long = "skip-failing")]
    skip_failing: bool,
    /// The command to run and its arguments.
    #[arg(
        value_name = "COMMAND",
        required = true,
        num_args = 1..,
        trailing_var_arg = true
    )]
    command: Vec<OsString>,
}

/// The exit status of a subprocess, as a command's exit status.
fn exit_code(status: std::process::ExitStatus) -> u8 {
    match status.code() {
        Some(code) => u8::try_from(code).unwrap_or(1),
        None => {
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                status
                    .signal()
                    .and_then(|signal| u8::try_from(128 + signal).ok())
                    .unwrap_or(1)
            }
            #[cfg(not(unix))]
            {
                1
            }
        }
    }
}

/// Run `command` for `tenant` in a subprocess with inherited stdio, and return its exit status.
async fn run_subprocess(
    executable: &Path,
    tenant: &str,
    command: &[OsString],
) -> std::io::Result<u8> {
    let status = tenant_process(executable, command, tenant, TenantSelection::Environment)
        .status()
        .await?;
    Ok(exit_code(status))
}

/// Whether a spawn error means the executable itself can't start, for every tenant alike.
fn unusable_executable(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
    )
}

/// Commands that run framework code outside tenancy's scoped blocks for as long as they live, so
/// in a `tenants:run` subprocess they would use the tenant's connection for all of it.
const OUTSIDE_TENANTS_RUN: [&str; 5] = [
    "queue:work",
    "queue:listen",
    "schedule:work",
    "schedule:run",
    "serve",
];

const IN_MEMORY: &str = "an in-memory SQLite database only this process can open; register the \
    command with `TenancyServiceProvider::tenant_command`, or use a file database";

#[command]
impl RunTenants {
    async fn handle(
        self,
        console: &mut Console,
        in_process: Inject<TenantCommands>,
    ) -> laravel::Result<u8> {
        let name = self.command[0].to_string_lossy().into_owned();
        if name.starts_with('-') {
            // After `--` an option lands here; forwarded alone, the child would start `serve`.
            console.error(format!(
                "tenants:run needs a command name before the command's options, got `{name}`."
            ));
            return Ok(2);
        }
        let arguments = self.command[1..].to_vec();
        let runner = in_process.commands.get(&name).cloned();
        if runner.is_none() && OUTSIDE_TENANTS_RUN.contains(&name.as_str()) {
            console.error(format!(
                "tenants:run doesn't run `{name}`: queue workers, schedulers and servers run \
                 outside tenants:run, where the tenant's connection would be the default for \
                 everything they run. See the `tenants:run` section of laravel-tenancy's README."
            ));
            return Ok(2);
        }
        let executable = if runner.is_some() {
            None
        } else {
            // The child keeps the default connection only when no bootstrapper gives it a
            // tenant connection.
            let mut connections = vec![database::central_connection_name()];
            if !database::uses_database_tenancy() {
                connections.push(laravel::db::manager().default_connection_name());
            }
            for connection in connections {
                if database::in_memory(&connection) {
                    return Err(laravel::abort_with(
                        500,
                        format!(
                            "tenants:run can't run `{name}` in a subprocess: the `{connection}` connection is {IN_MEMORY}."
                        ),
                    ));
                }
            }
            Some(executable()?)
        };
        let mut failed = Vec::new();
        let mut tenants = self.options.selected().await?;
        while let Some(tenant) = tenants.next().await? {
            let id = tenant.id.clone();
            console.info(format!("Tenant: {id}"));
            let code = match (&runner, &executable) {
                (Some(runner), _) => match runner(tenant, arguments.clone(), console).await {
                    Ok(code) => code,
                    Err(error) => {
                        console.error(error.to_string());
                        1
                    }
                },
                (None, Some(_))
                    if matches!(database::tenant_database_in_memory(&tenant), Ok(true)) =>
                {
                    console.error(format!(
                        "tenants:run can't run `{name}` in a subprocess for tenant {id}: its database is {IN_MEMORY}."
                    ));
                    1
                }
                (None, Some(executable)) => {
                    match run_subprocess(executable, &id, &self.command).await {
                        Ok(code) => code,
                        Err(error) if unusable_executable(&error) => {
                            return Err(laravel::abort_with(
                                500,
                                format!(
                                    "tenants:run can't start `{}`: {error}",
                                    executable.display()
                                ),
                            ));
                        }
                        Err(error) => {
                            console.error(format!(
                                "tenants:run can't run `{name}` for tenant {id}: {error}"
                            ));
                            1
                        }
                    }
                }
                (None, None) => unreachable!("a command runs in-process or in a subprocess"),
            };
            if code == 0 {
                continue;
            }
            console.error(format!(
                "`{name}` failed for tenant {id} with exit status {code}."
            ));
            if !self.skip_failing {
                return Ok(code);
            }
            failed.push(id);
        }
        if failed.is_empty() {
            return Ok(0);
        }
        console.error(format!("`{name}` failed for {} tenant(s).", failed.len()));
        Ok(1)
    }
}

/// Register every `tenants:*` command except `tenants:run` ([`RunTenants`]), which only works with
/// [`TenancyServiceProvider`](crate::TenancyServiceProvider) and is registered by it.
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

#[cfg(test)]
mod tests {
    use super::*;

    const TENANT: &str = "acme";

    /// The child's `RUN_TENANT_ENV` entry: `Some(value)` when set, `None` when removed.
    fn tenant_env(selection: TenantSelection) -> Vec<Option<String>> {
        let process = tenant_process(Path::new("app"), &["tenants:migrate"], TENANT, selection);
        process
            .as_std()
            .get_envs()
            .filter(|(name, _)| *name == RUN_TENANT_ENV)
            .map(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()))
            .collect()
    }

    #[test]
    fn option_children_drop_the_process_tenant() {
        assert_eq!(tenant_env(TenantSelection::Option), [None]);
        assert_eq!(
            tenant_env(TenantSelection::Environment),
            [Some(TENANT.to_owned())]
        );
    }

    #[test]
    fn a_key_that_starts_with_a_hyphen_stays_the_tenants_value() {
        #[derive(clap::Parser)]
        struct Child {
            #[command(flatten)]
            options: TenantOptions,
        }
        let process = tenant_process(
            Path::new("app"),
            &["tenants:migrate"],
            "-acme",
            TenantSelection::Option,
        );
        let arguments: Vec<_> = process
            .as_std()
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect();
        assert_eq!(arguments, ["tenants:migrate", "--tenants=-acme"]);
        let child = <Child as clap::Parser>::try_parse_from(["app", "--tenants=-acme"]).unwrap();
        assert_eq!(child.options.tenants, ["-acme"]);
    }

    #[test]
    fn a_key_with_a_nul_goes_as_hex() {
        let key = "ac\0me";
        let option = tenant_process(
            Path::new("app"),
            &["tenants:migrate"],
            key,
            TenantSelection::Option,
        );
        let arguments: Vec<_> = option
            .as_std()
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect();
        assert_eq!(arguments, ["tenants:migrate", "--tenant-hex=6163006d65"]);

        let environment =
            tenant_process(Path::new("app"), &["x"], key, TenantSelection::Environment);
        let envs: Vec<_> = environment
            .as_std()
            .get_envs()
            .map(|(name, value)| {
                (
                    name.to_string_lossy().into_owned(),
                    value.map(|value| value.to_string_lossy().into_owned()),
                )
            })
            .collect();
        assert!(
            envs.contains(&(RUN_TENANT_ENV.to_owned(), None)),
            "{envs:?}"
        );
        assert!(
            envs.contains(&(RUN_TENANT_HEX_ENV.to_owned(), Some("6163006d65".to_owned()))),
            "{envs:?}"
        );
        assert_eq!(
            crate::current::key_from_hex("6163006d65").as_deref(),
            Some(key)
        );
        assert_eq!(crate::current::key_from_hex("616"), None);
        assert_eq!(crate::current::key_from_hex("ff"), None);
    }

    #[test]
    fn a_bad_tenant_hex_fails_before_any_read() {
        #[derive(clap::Parser)]
        struct Child {
            #[command(flatten)]
            options: TenantOptions,
        }
        let child = <Child as clap::Parser>::try_parse_from(["app", "--tenant-hex=zz"]).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(runtime.block_on(child.options.tenants()).is_err());
    }
}
