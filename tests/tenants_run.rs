//! `tenants:run`, in both modes.
//!
//! This test has no libtest harness: the binary is also the application that `tenants:run`
//! spawns (its default executable is `current_exe()`). With `TENANCY_RUN_TENANT` set it runs as
//! that child application; otherwise it runs the scenarios below as the parent.
#![allow(
    missing_docs,
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unused_self
)]

use laravel::event::Event;
use laravel::{
    Application,
    console::{Console, clap, command},
    db::Json,
    model::{create, model},
    queue::{IntoMiddleware, Queueable, job},
    testing::MakesConsoleRequests,
    time::Timestamp,
};
use laravel_tenancy::{
    EndingTenancy, InitializeTenancyForJob, InitializingTenancy, TenancyConfig, Tenant, TenantId,
    commands::{RUN_EXECUTABLE_ENV, RUN_TENANT_ENV, TenantCommand},
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::{PipelineStep, Pipelines},
    logs::TenantLogs,
};
use std::{
    path::PathBuf,
    process::ExitCode,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

/// Child-process switches for `notes:fallback`'s failing listeners.
static FAIL_ENDING: AtomicBool = AtomicBool::new(false);
static FAIL_INITIALIZING: Mutex<Option<TenantId>> = Mutex::new(None);
static ENDINGS: Mutex<Vec<TenantId>> = Mutex::new(Vec::new());
static INITIALIZINGS: Mutex<Vec<TenantId>> = Mutex::new(Vec::new());
/// What each `CentralProbe` run saw, in the child.
static PROBES: Mutex<Vec<String>> = Mutex::new(Vec::new());

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

/// Shared by the parent and its children, which are the same binary.
fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("tenants_run")
}

/// The tenant log files of the parent and every child.
fn tenant_logs() -> TenantLogs {
    TenantLogs::new(directory().join("tenant-logs"))
}

mod tenant_schema {
    use laravel::db::AnyTransaction;

    pub async fn create_notes(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
                table.timestamps();
            })
            .await
    }
}

/// Lives in each tenant's database.
#[model]
pub struct Note {
    pub id: i64,
    pub body: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

fn tenant_label() -> String {
    laravel_tenancy::tenant::<Tenant>()
        .and_then(|tenant| {
            tenant
                .get("name")
                .and_then(|name| name.as_str().map(str::to_owned))
        })
        .unwrap_or_else(|| "central".to_owned())
}

/// Store a note with the arguments, the current tenant and the default connection, on the
/// default connection (no `scoped()`), to show the whole process belongs to the tenant.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:add")]
struct AddNote {
    #[arg(allow_hyphen_values = true)]
    words: Vec<String>,
}

#[command]
impl AddNote {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let connection = laravel::db::manager().default_connection_name();
        let body = format!(
            "{} @ {} via {}",
            self.words.join("|"),
            tenant_label(),
            connection.split('_').next().unwrap_or_default()
        );
        create!(Note { body: body.clone() }).await?;
        // `central()` still reaches the central database from the subprocess.
        let tenants = laravel_tenancy::central(async || Tenant::query().count().await).await??;
        console.line(format!("{body}, {tenants} tenants"));
        Ok(())
    }
}

/// Log a line before anything asks for the tenant.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:log")]
struct LogLine;

#[command]
impl LogLine {
    async fn handle(self) -> laravel::Result<()> {
        // The tenant from the environment: asking tenancy would adopt it first.
        let tenant = std::env::var(RUN_TENANT_ENV).unwrap_or_default();
        tracing::info!("logged by the child of {tenant}");
        Ok(())
    }
}

/// Exit with status 3 for globex.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:fail")]
struct FailForGlobex;

#[command]
impl FailForGlobex {
    async fn handle(self) -> laravel::Result<u8> {
        Ok(if tenant_label() == "globex" { 3 } else { 0 })
    }
}

/// Try to leave the process tenant: unscoped exits fail, scoped ones work and come back.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:escape")]
struct Escape;

#[command]
impl Escape {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        assert!(laravel_tenancy::end().await.is_err(), "end() is refused");
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        assert!(
            laravel_tenancy::initialize(&other).await.is_err(),
            "initializing another tenant is refused"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));
        let seen = laravel_tenancy::run(&other, async || laravel_tenancy::tenant_id()).await?;
        assert_eq!(seen, Some(other.id));
        // Back on the process tenant, an unscoped query still hits its database.
        create!(Note {
            body: format!("escape @ {}", tenant_label())
        })
        .await?;
        console.line("escape ok");
        Ok(())
    }
}

/// Lose the process tenant through failures: the context falls back to it, except inside
/// `central(..)`, which stays central.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:fallback")]
struct Fallback;

#[command]
impl Fallback {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");

        FAIL_ENDING.store(true, Ordering::SeqCst);
        let reinitialized = laravel_tenancy::reinitialize().await;
        FAIL_ENDING.store(false, Ordering::SeqCst);
        assert!(reinitialized.is_err(), "the EndingTenancy listener fails");
        assert_eq!(
            laravel_tenancy::tenant_id(),
            Some(me),
            "falls back to the process tenant"
        );

        *FAIL_INITIALIZING.lock().unwrap() = Some(me);
        let reinitialized = laravel_tenancy::reinitialize().await;
        *FAIL_INITIALIZING.lock().unwrap() = None;
        assert!(
            reinitialized.is_err(),
            "reinitialize initializes the tenant again"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));

        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let nested = laravel_tenancy::central(async || {
            let inside = laravel_tenancy::run(&other, async || laravel_tenancy::tenant_id()).await;
            (inside.ok().flatten(), laravel_tenancy::tenant_id())
        })
        .await?;
        assert_eq!(
            nested,
            (Some(other.id), None),
            "run inside central returns to central"
        );

        *FAIL_INITIALIZING.lock().unwrap() = Some(other.id);
        let failed = laravel_tenancy::central(async || {
            ENDINGS.lock().unwrap().clear();
            let ran = laravel_tenancy::run(&other, async || ()).await;
            let ended_me = ENDINGS.lock().unwrap().contains(&me);
            (ran.is_err(), ended_me, laravel_tenancy::tenant_id())
        })
        .await?;
        *FAIL_INITIALIZING.lock().unwrap() = None;
        assert_eq!(
            failed,
            (true, false, None),
            "a failed nested run neither ends the process tenant nor leaves central"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));

        let inside = laravel_tenancy::run(&other, async || {
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            (reinitialized.is_err(), laravel_tenancy::tenant_id())
        })
        .await?;
        assert_eq!(
            inside,
            (true, Some(other.id)),
            "inside run(..), a failed reinitialize falls back to the block's tenant"
        );

        let leaked = laravel_tenancy::run(&other, async || {
            let leaked = laravel_tenancy::central(async || {
                laravel::context::get_hidden::<serde_json::Value>("tenancy.fallback").is_some()
            })
            .await;
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            (
                leaked.ok(),
                reinitialized.is_err(),
                laravel_tenancy::tenant_id(),
            )
        })
        .await?;
        assert_eq!(
            leaked,
            (Some(false), true, Some(other.id)),
            "central(..) carries no fallback tenant; the run block gets it back"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));

        *FAIL_INITIALIZING.lock().unwrap() = Some(other.id);
        INITIALIZINGS.lock().unwrap().clear();
        let ran = laravel_tenancy::run(&other, async || ()).await;
        *FAIL_INITIALIZING.lock().unwrap() = None;
        assert!(ran.is_err(), "the InitializingTenancy listener fails");
        assert!(
            INITIALIZINGS.lock().unwrap().contains(&me),
            "the process tenant is initialized again after a failed run"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me));
        // Under a cap of one, registering another tenant's connection while the process tenant
        // stays current must not close the process tenant's, the default connection.
        let other_current = laravel_tenancy::TenantModel::to_current(&other).unwrap();
        laravel_tenancy::database::TenantDatabase::of(&other_current)?.register()?;
        Note::query().get().await?;
        console.line("fallback ok");
        Ok(())
    }
}

/// A job dispatched centrally: in a tenant subprocess it must still run central, on the central
/// database (which has no `notes` table).
#[derive(Queueable)]
pub struct CentralProbe;

#[job]
impl CentralProbe {
    fn middleware(&self) -> impl IntoMiddleware {
        InitializeTenancyForJob::new()
    }

    async fn handle(self) -> laravel::Result<()> {
        let central_db = Note::query().count().await.is_err();
        PROBES.lock().unwrap().push(format!(
            "tenant={:?} central_db={central_db}",
            laravel_tenancy::tenant_id()
        ));
        Ok(())
    }
}

/// Dispatch a chain of two `CentralProbe`s before any tenancy helper runs, so their payload
/// carries no tenant, as a job dispatched by a central process. Fails unless both ran central
/// without the process tenant being initialized again (the parent can't read this output).
#[derive(Debug, clap::Parser)]
#[command(name = "notes:central-job")]
struct CentralJob;

#[command]
impl CentralJob {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        INITIALIZINGS.lock().unwrap().clear();
        laravel::queue::chain((CentralProbe, CentralProbe)).await?;
        let probes = PROBES.lock().unwrap().clone();
        let initializings = INITIALIZINGS.lock().unwrap().len();
        let central = "tenant=None central_db=true";
        if probes != [central, central] || initializings != 0 {
            return Err(laravel::abort_with(
                500,
                format!("central jobs: {probes:?}, initializings: {initializings}"),
            ));
        }
        console.line("central job ok");
        Ok(())
    }
}

/// Count the tenant's notes, in-process.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:count")]
struct CountNotes {
    #[arg(long)]
    prefix: String,
    /// Fail for this tenant name.
    #[arg(long)]
    fail_for: Option<String>,
}

impl TenantCommand for CountNotes {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenant = tenant_label();
        if self.fail_for.as_deref() == Some(tenant.as_str()) {
            return Err(laravel::abort_with(500, format!("refusing {tenant}")));
        }
        let notes = Note::query().count().await?;
        console.line(format!("{}{tenant}: {notes} notes", self.prefix));
        Ok(())
    }
}

/// Child-mode switch: the parent runs this binary again with it to check `tenants:run` under an
/// environment the parent can't set on itself (`std::env::set_var` is unsafe).
const CHECK_ENV: &str = "TENANTS_RUN_CHECK";

fn application() -> Application {
    application_with(&format!(
        "sqlite://{}?mode=rwc",
        directory().join("central.sqlite").display()
    ))
}

fn application_with(central_url: &str) -> Application {
    let directory = directory();
    let tenants = directory.join("tenants");
    Application::configure()
        .for_testing(&directory)
        .with_env("DB_CONNECTION", "sqlite")
        .with_env("DATABASE_URL", central_url)
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider().tenant_command::<CountNotes>());
        })
        .with_config(move |config, _| {
            config.queue.default = "sync".into();
            let migrations = laravel_tenancy::tenant_migrations! {
                "2026_12_01_000000_create_notes" => tenant_schema::create_notes;
            };
            config.set(
                TenancyConfig::default()
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(tenants.clone()),
                        // Every tenant connection beyond one is evicted when idle, in the
                        // parent and in every `tenants:run` child.
                        max_open_connections: Some(1),
                        ..DatabaseTenancyConfig::default().migrations(migrations)
                    })
                    .pipelines(Pipelines {
                        created: vec![PipelineStep::CreateDatabase, PipelineStep::MigrateDatabase],
                        ..Pipelines::multi_database()
                    }),
            );
        })
        .with_commands(|commands, _| {
            commands
                .add::<AddNote>()
                .add::<FailForGlobex>()
                .add::<Escape>()
                .add::<Fallback>()
                .add::<CentralJob>()
                .add::<LogLine>();
        })
        .with_events(|events, _| {
            events.listen(|event: Event<EndingTenancy>| async move {
                ENDINGS.lock().unwrap().push(event.tenant_id());
                if FAIL_ENDING.load(Ordering::SeqCst) {
                    return Err(laravel::abort_with(500, "ending fails"));
                }
                Ok(())
            });
            events.listen(|event: Event<InitializingTenancy>| async move {
                INITIALIZINGS.lock().unwrap().push(event.tenant_id());
                if *FAIL_INITIALIZING.lock().unwrap() == Some(event.tenant_id()) {
                    return Err(laravel::abort_with(500, "initializing fails"));
                }
                Ok(())
            });
        })
        .with_logging(|logging, _| {
            logging.layer(tenant_logs().layer());
        })
        .with_migrations(central_migrations())
        .create()
}

fn main() -> ExitCode {
    if std::env::var_os(RUN_TENANT_ENV).is_some() {
        let code = application().run();
        laravel_tenancy::logs::flush().expect("the tenant logs are flushed");
        return code;
    }
    if let Some(check) = std::env::var_os(CHECK_ENV) {
        let check = check.to_string_lossy().into_owned();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(child_check(&check));
        return ExitCode::SUCCESS;
    }
    let directory = directory();
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(scenarios());
    println!("tenants_run: ok");
    ExitCode::SUCCESS
}

async fn notes(app: &Application, tenant: &Tenant) -> Vec<String> {
    app.scope(async || {
        laravel_tenancy::run(tenant, async || {
            Note::query().order_by(Note::id).get().await
        })
        .await
    })
    .await
    .unwrap()
    .unwrap()
    .into_iter()
    .map(|note| note.body)
    .collect()
}

#[expect(clippy::too_many_lines, reason = "the scenarios run one after another")]
async fn scenarios() {
    let app = application();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let create = |name: &'static str| {
        app.scope(async move || {
            create!(Tenant {
                data: Json(serde_json::json!({ "name": name }))
            })
            .await
            .unwrap()
        })
    };
    let acme = create("acme").await;
    let globex = create("globex").await;

    // Subprocess mode: every tenant, arguments passed on unsplit, the default connection switched.
    app.command_args([
        "tenants:run",
        "notes:add",
        "two words",
        "--looks-like-a-flag",
    ])
    .await
    .assert_successful()
    .assert_error_output_contains(&format!("Tenant: {}", acme.id))
    .assert_error_output_contains(&format!("Tenant: {}", globex.id));
    assert_eq!(
        notes(&app, &acme).await,
        ["two words|--looks-like-a-flag @ acme via tenant"]
    );
    assert_eq!(
        notes(&app, &globex).await,
        ["two words|--looks-like-a-flag @ globex via tenant"]
    );

    // `--tenants` selects; `--` separates the tenants from the command.
    let only_acme = acme.id.to_string();
    app.command_args([
        "tenants:run",
        "--tenants",
        &only_acme,
        "--",
        "notes:add",
        "again",
    ])
    .await
    .assert_successful()
    .assert_error_output_missing(&globex.id.to_string());
    assert_eq!(notes(&app, &acme).await.len(), 2);
    assert_eq!(notes(&app, &globex).await.len(), 1);
    let skip_acme = acme.id.to_string();
    app.command_args([
        "tenants:run",
        "--skip-tenants",
        &skip_acme,
        "--",
        "notes:add",
        "x",
    ])
    .await
    .assert_successful();
    assert_eq!(notes(&app, &acme).await.len(), 2);
    assert_eq!(notes(&app, &globex).await.len(), 2);

    // A failing child stops the run with its status; `--skip-failing` reports it and continues.
    app.command_args(["tenants:run", "notes:fail"])
        .await
        .assert_exit_code(3)
        .assert_error_output_contains(&format!(
            "`notes:fail` failed for tenant {} with exit status 3.",
            globex.id
        ));
    app.command_args(["tenants:run", "--skip-failing", "notes:fail"])
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("`notes:fail` failed for 1 tenant(s).");
    // A mistyped option of tenants:run itself is not taken as the command.
    app.command_args(["tenants:run", "--skip-faling", "notes:add", "typo"])
        .await
        .assert_exit_code(2);
    assert_eq!(notes(&app, &acme).await.len(), 2);

    // The subprocess stays the tenant's: unscoped exits are refused, scoped ones come back.
    app.command_args(["tenants:run", "--tenants", &only_acme, "--", "notes:escape"])
        .await
        .assert_successful();
    assert_eq!(notes(&app, &acme).await.last().unwrap(), "escape @ acme");
    assert_eq!(notes(&app, &globex).await.len(), 2);

    // Losing the process tenant through failures falls back to it, except inside `central(..)`.
    app.command_args([
        "tenants:run",
        "--tenants",
        &only_acme,
        "--",
        "notes:fallback",
    ])
    .await
    .assert_successful();

    refusals_and_central_jobs(&app, &acme, &globex).await;

    // An unknown command fails in the child with clap's status.
    app.command_args(["tenants:run", "--tenants", &only_acme, "--", "nope"])
        .await
        .assert_exit_code(2);

    in_process_mode(&app).await;
    child_logs(&app, &acme, &globex).await;
    executable_checks(&app, &acme, &globex).await;
    in_memory_tenant(&app, &acme, &globex).await;

    // The parent stays central throughout.
    app.scope(async || assert!(laravel_tenancy::current().is_none()))
        .await;
}

/// A line logged in the subprocess goes to the process tenant's log file.
async fn child_logs(app: &Application, acme: &Tenant, globex: &Tenant) {
    app.command_args(["tenants:run", "notes:log"])
        .await
        .assert_successful();
    for tenant in [acme, globex] {
        let directory = tenant_logs().directory(tenant.id);
        let logged: Vec<String> = std::fs::read_dir(&directory)
            .unwrap_or_else(|error| panic!("{}: {error}", directory.display()))
            .flat_map(|file| {
                let text = std::fs::read_to_string(file.unwrap().path()).unwrap();
                text.lines().map(str::to_owned).collect::<Vec<_>>()
            })
            .filter(|line| line.contains("logged by the child"))
            .collect();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(
            logged[0].contains(&format!("logged by the child of {}", tenant.id)),
            "{logged:?}"
        );
    }
}

/// No subprocess, the tenant current inside `run`, output on this console.
async fn in_process_mode(app: &Application) {
    app.command_args(["tenants:run", "notes:count", "--prefix", "> "])
        .await
        .assert_successful()
        .assert_output_contains("> acme: 3 notes")
        .assert_output_contains("> globex: 2 notes");
    app.command_args([
        "tenants:run",
        "notes:count",
        "--prefix",
        "-",
        "--fail-for",
        "acme",
    ])
    .await
    .assert_exit_code(1)
    .assert_error_output_contains("refusing acme")
    .assert_output_missing("globex");
    app.command_args([
        "tenants:run",
        "--skip-failing",
        "notes:count",
        "--prefix",
        "-",
        "--fail-for",
        "acme",
    ])
    .await
    .assert_exit_code(1)
    .assert_output_contains("-globex: 2 notes");
    app.command_args(["tenants:run", "notes:count", "--bogus"])
        .await
        .assert_exit_code(2);
}

/// Run this binary again as a [`CHECK_ENV`] child with `environment`, and require it to pass.
fn run_check(check: &str, environment: &[(&str, &std::ffi::OsStr)]) {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child.env(CHECK_ENV, check);
    for (name, value) in environment {
        child.env(name, value);
    }
    let status = child.status().unwrap();
    assert!(status.success(), "check `{check}` failed: {status}");
}

fn missing_binary() -> PathBuf {
    directory().join("missing-binary")
}

/// [`RUN_EXECUTABLE_ENV`] for both spawners, and a central database no subprocess can open.
async fn executable_checks(app: &Application, acme: &Tenant, globex: &Tenant) {
    let before = (notes(app, acme).await.len(), notes(app, globex).await.len());
    run_check(
        "bad-executable",
        &[(RUN_EXECUTABLE_ENV, missing_binary().as_os_str())],
    );
    assert_eq!(
        (notes(app, acme).await.len(), notes(app, globex).await.len()),
        before,
        "no tenant ran"
    );

    let acme_id = acme.id.to_string();
    run_check(
        "empty-executable",
        &[
            (RUN_EXECUTABLE_ENV, "".as_ref()),
            ("TENANTS_RUN_ACME", acme_id.as_ref()),
        ],
    );
    assert_eq!(
        notes(app, acme).await.last().unwrap(),
        "empty @ acme via tenant",
        "an empty override falls back to this binary"
    );

    run_check("memory-central", &[]);
}

async fn child_check(check: &str) {
    match check {
        "bad-executable" => {
            let app = application();
            let missing = missing_binary().display().to_string();
            // The executable can't start for any tenant, so `--skip-failing` doesn't go on.
            app.command_args(["tenants:run", "--skip-failing", "notes:add", "x"])
                .await
                .assert_failed()
                .assert_error_output_contains(&format!("tenants:run can't start `{missing}`"));
            let tenants = app
                .scope(async || Tenant::query().get().await)
                .await
                .unwrap();
            let output = app
                .command_args(["tenants:migrate", "-p", "2", "--skip-failing"])
                .await;
            output.assert_failed();
            for tenant in tenants {
                output
                    .assert_error_output_contains(&format!("[{}] Can't run {missing}", tenant.id));
            }
        }
        "empty-executable" => {
            let app = application();
            let acme = std::env::var("TENANTS_RUN_ACME").unwrap();
            app.command_args([
                "tenants:run",
                "--tenants",
                &acme,
                "--",
                "notes:add",
                "empty",
            ])
            .await
            .assert_successful();
        }
        "memory-central" => {
            // Refused before any tenant is read, so the empty database needs no migration.
            let app = application_with("sqlite::memory:");
            app.command_args(["tenants:run", "notes:add", "x"])
                .await
                .assert_failed()
                .assert_error_output_contains("connection is an in-memory SQLite database");
        }
        other => panic!("unknown check `{other}`"),
    }
}

/// A tenant whose database lives in memory is refused a subprocess; the others still run.
async fn in_memory_tenant(app: &Application, acme: &Tenant, globex: &Tenant) {
    let volatile = app
        .scope(async || {
            create!(Tenant {
                data: Json(
                    serde_json::json!({ "name": "volatile", "tenancy_db_name": ":memory:" })
                )
            })
            .await
        })
        .await
        .unwrap();
    let only_volatile = volatile.id.to_string();
    app.command_args([
        "tenants:run",
        "--tenants",
        &only_volatile,
        "--",
        "notes:add",
        "x",
    ])
    .await
    .assert_exit_code(1)
    .assert_error_output_contains("its database is an in-memory SQLite database");
    app.command_args(["tenants:run", "--skip-failing", "notes:add", "y"])
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("`notes:add` failed for 1 tenant(s).");
    assert_eq!(
        notes(app, acme).await.last().unwrap(),
        "y @ acme via tenant"
    );
    assert_eq!(
        notes(app, globex).await.last().unwrap(),
        "y @ globex via tenant"
    );
}

/// An option in the command's place, and a centrally dispatched job in a tenant subprocess.
async fn refusals_and_central_jobs(app: &Application, acme: &Tenant, globex: &Tenant) {
    // An option where the command goes is refused before any tenant runs.
    let before = (notes(app, acme).await.len(), notes(app, globex).await.len());
    app.command_args(["tenants:run", "--", "--quiet"])
        .await
        .assert_exit_code(2)
        .assert_error_output_contains(
            "tenants:run needs a command name before the command's options, got `--quiet`.",
        );
    assert_eq!(
        (notes(app, acme).await.len(), notes(app, globex).await.len()),
        before
    );

    // Workers, schedulers and servers run outside tenants:run.
    for name in [
        "queue:work",
        "queue:listen",
        "schedule:work",
        "schedule:run",
        "serve",
    ] {
        app.command_args(["tenants:run", name])
            .await
            .assert_exit_code(2)
            .assert_error_output_contains(&format!("tenants:run doesn't run `{name}`"))
            .assert_error_output_contains("run outside tenants:run");
    }
    assert_eq!(
        (notes(app, acme).await.len(), notes(app, globex).await.len()),
        before
    );

    // A centrally dispatched job (and the one chained after it) runs central in a tenant
    // subprocess, without ending or re-initializing the process tenant.
    app.command_args([
        "tenants:run",
        "--tenants",
        &acme.id.to_string(),
        "--",
        "notes:central-job",
    ])
    .await
    .assert_successful();
}
