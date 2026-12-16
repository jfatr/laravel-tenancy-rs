//! `tenants:run`, in both modes.
//!
//! This test has no libtest harness: the binary is also the application that `tenants:run`
//! spawns (its default executable is `current_exe()`). With `TENANCY_RUN_TENANT` (or
//! `TENANCY_RUN_TENANT_HEX`) set it runs as that child application; otherwise it runs the scenarios below as the parent.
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
    model::{Model, create, model},
    queue::{IntoMiddleware, Queueable, job},
    testing::MakesConsoleRequests,
    time::Timestamp,
};
use laravel_tenancy::{
    EndingTenancy, InitializeTenancyForJob, InitializingTenancy, TenancyConfig, TenancyEnded,
    Tenant, TenantId, TenantModel,
    commands::{RUN_EXECUTABLE_ENV, RUN_TENANT_ENV, RUN_TENANT_HEX_ENV, TenantCommand},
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
/// The tenant whose `TenancyEnded` listener writes an internal attribute of that same tenant.
static WRITE_ON_ENDED: Mutex<Option<TenantId>> = Mutex::new(None);
/// Makes `Shadow`'s fresh finder hang, so a reload can be cancelled while it runs.
static SLOW_FINDER: AtomicBool = AtomicBool::new(false);
/// What each `CentralProbe` run saw, in the child.
static PROBES: Mutex<Vec<String>> = Mutex::new(Vec::new());

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

const DIRECTORY_ENV: &str = "TENANTS_RUN_TEST_DIRECTORY";

/// Shared by a single scenario runner and its children, which are the same binary.
fn directory() -> PathBuf {
    PathBuf::from(std::env::var_os(DIRECTORY_ENV).expect("scenario directory"))
}

/// The tenant log files of the parent and every child.
fn tenant_logs() -> TenantLogs {
    TenantLogs::new(directory().join("tenant-logs"))
}

mod tenant_schema {
    use laravel::db::Transaction;

    pub async fn create_notes(tx: &mut Transaction<'_>) -> laravel::Result<()> {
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
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        assert!(
            laravel_tenancy::initialize(&other).await.is_err(),
            "initializing another tenant is refused"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));
        let seen = laravel_tenancy::run(&other, async || laravel_tenancy::tenant_id()).await?;
        assert_eq!(seen, Some(other.id.clone()));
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
            Some(me.clone()),
            "falls back to the process tenant"
        );

        *FAIL_INITIALIZING.lock().unwrap() = Some(me.clone());
        let reinitialized = laravel_tenancy::reinitialize().await;
        *FAIL_INITIALIZING.lock().unwrap() = None;
        assert!(
            reinitialized.is_err(),
            "reinitialize initializes the tenant again"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));

        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let nested = laravel_tenancy::central(async || {
            let inside = laravel_tenancy::run(&other, async || laravel_tenancy::tenant_id()).await;
            (inside.ok().flatten(), laravel_tenancy::tenant_id())
        })
        .await?;
        assert_eq!(
            nested,
            (Some(other.id.clone()), None),
            "run inside central returns to central"
        );

        *FAIL_INITIALIZING.lock().unwrap() = Some(other.id.clone());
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
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));

        let inside = laravel_tenancy::run(&other, async || {
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            (reinitialized.is_err(), laravel_tenancy::tenant_id())
        })
        .await?;
        assert_eq!(
            inside,
            (true, Some(other.id.clone())),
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
            (Some(false), true, Some(other.id.clone())),
            "central(..) carries no fallback tenant; the run block gets it back"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));

        *FAIL_INITIALIZING.lock().unwrap() = Some(other.id.clone());
        INITIALIZINGS.lock().unwrap().clear();
        let ran = laravel_tenancy::run(&other, async || ()).await;
        *FAIL_INITIALIZING.lock().unwrap() = None;
        assert!(ran.is_err(), "the InitializingTenancy listener fails");
        assert!(
            INITIALIZINGS.lock().unwrap().contains(&me),
            "the process tenant is initialized again after a failed run"
        );
        assert_eq!(laravel_tenancy::tenant_id(), Some(me.clone()));
        // Under a cap of one, registering another tenant's connection while the process tenant
        // stays current must not close the process tenant's, the default connection.
        let other_current = laravel_tenancy::TenantModel::to_current(&other).unwrap();
        laravel_tenancy::database::TenantDatabase::of(&other_current)?.register()?;
        Note::query().get().await?;
        console.line("fallback ok");
        Ok(())
    }
}

/// Write an internal attribute of `tenant` through the configured model, as `set_config` does.
async fn write_note(tenant: TenantId, note: &str) -> laravel::Result<()> {
    let mut values = serde_json::Map::new();
    values.insert("tenancy_note".into(), serde_json::json!(note));
    TenancyConfig::current_or_default()
        .model
        .write_internal(tenant, values)
        .await?;
    Ok(())
}

/// A nested `run` inside `central(..)` whose tenant is written while it ends returns to central.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:ending-write")]
struct EndingWrite;

#[command]
impl EndingWrite {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let after = laravel_tenancy::central(async || {
            *WRITE_ON_ENDED.lock().unwrap() = Some(other.id.clone());
            let ran = laravel_tenancy::run(&other, async || ()).await;
            *WRITE_ON_ENDED.lock().unwrap() = None;
            (ran.is_ok(), laravel_tenancy::tenant_id())
        })
        .await?;
        if after != (true, None) {
            return Err(laravel::abort_with(
                500,
                format!("inside central after the nested run: {after:?}, process tenant {me}"),
            ));
        }
        console.line("ending write ok");
        Ok(())
    }
}

/// A failed `reinitialize` inside `run(..)` falls back to the block's tenant as last written.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:fallback-write")]
struct FallbackWrite;

#[command]
impl FallbackWrite {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let note =
            || laravel_tenancy::current().and_then(|tenant| tenant.internal("note").cloned());
        let seen = laravel_tenancy::run(&other, async || {
            write_note(other.id.clone(), "fresh").await?;
            let written = note();
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            Ok::<_, laravel::Error>((written, reinitialized.is_err(), note()))
        })
        .await??;
        let fresh = Some(serde_json::json!("fresh"));
        if seen != (fresh.clone(), true, fresh) {
            return Err(laravel::abort_with(
                500,
                format!("written, reinitialize failed, after the fallback: {seen:?}"),
            ));
        }
        console.line("fallback write ok");
        Ok(())
    }
}

/// A failed `reinitialize` inside `run(..)` falls back to the block's tenant as written inside a
/// nested `run(..)` for the same tenant.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:nested-fallback-write")]
struct NestedFallbackWrite;

#[command]
impl NestedFallbackWrite {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let note =
            || laravel_tenancy::current().and_then(|tenant| tenant.internal("note").cloned());
        let seen = laravel_tenancy::run(&other, async || {
            laravel_tenancy::run(&other, async || {
                write_note(other.id.clone(), "nested").await
            })
            .await??;
            let written = note();
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            Ok::<_, laravel::Error>((written, reinitialized.is_err(), note()))
        })
        .await??;
        let nested = Some(serde_json::json!("nested"));
        if seen != (nested.clone(), true, nested) {
            return Err(laravel::abort_with(
                500,
                format!("written, reinitialize failed, after the fallback: {seen:?}"),
            ));
        }
        console.line("nested fallback write ok");
        Ok(())
    }
}

/// `central(..)` inside `run(..)`, dropped (as a timeout would) at each point it waits after its
/// callback ran, leaves the block's tenant current.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:cancelled-central")]
struct CancelledCentral;

#[command]
impl CancelledCentral {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        use std::task::Poll;
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let mut lost = Vec::new();
        for stop in 1..=16_usize {
            let (completed, seen) = laravel_tenancy::run(&other, async || {
                let finished = AtomicBool::new(false);
                let mut call = Box::pin(laravel_tenancy::central(|| async {
                    finished.store(true, Ordering::SeqCst);
                }));
                let mut waits = 0_usize;
                let completed = std::future::poll_fn(|cx| match call.as_mut().poll(cx) {
                    Poll::Ready(_) => Poll::Ready(true),
                    Poll::Pending if finished.load(Ordering::SeqCst) => {
                        waits += 1;
                        if waits >= stop {
                            Poll::Ready(false)
                        } else {
                            Poll::Pending
                        }
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
                drop(call);
                (completed, laravel_tenancy::tenant_id())
            })
            .await?;
            if completed {
                break;
            }
            if seen != Some(other.id.clone()) {
                lost.push((stop, seen));
            }
        }
        if !lost.is_empty() {
            return Err(laravel::abort_with(
                500,
                format!(
                    "tenant after dropping central at wait n: {lost:?}, block tenant {}",
                    other.id
                ),
            ));
        }
        console.line("cancelled central ok");
        Ok(())
    }
}

/// `reinitialize` inside a central transaction that rolls back leaves the block's tenant as
/// committed, not as the transaction wrote it.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:rolled-back-fallback")]
struct RolledBackFallback;

#[command]
impl RolledBackFallback {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        let note =
            || laravel_tenancy::current().and_then(|tenant| tenant.internal("note").cloned());
        let seen = laravel_tenancy::run(&other, async || {
            let rolled = central
                .transaction(async |_| {
                    write_note(other.id.clone(), "uncommitted").await?;
                    laravel_tenancy::reinitialize().await?;
                    Err::<(), _>(laravel::abort_with(500, "rolled back"))
                })
                .await;
            let stored = Tenant::find_tenant(other.id.clone())
                .await?
                .and_then(|tenant| tenant.data.0.get("tenancy_note").cloned());
            Ok::<_, laravel::Error>((rolled.unwrap_err().to_string(), stored, note()))
        })
        .await??;
        if seen.2 != seen.1 {
            return Err(laravel::abort_with(
                500,
                format!("transaction, committed note, note in the context: {seen:?}"),
            ));
        }
        console.line("rolled back fallback ok");
        Ok(())
    }
}

/// Another tenant model over the `tenants` table, whose fresh and committed finders read tenancy
/// first, as a finder that logs the current tenant would.
#[model(table = "tenants")]
#[derive(serde::Deserialize)]
pub struct Shadow {
    pub id: TenantId,
    pub data: Json<serde_json::Value>,
    pub pending_since: Option<Timestamp>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl TenantModel for Shadow {
    fn query() -> laravel::db::Builder<Self> {
        Self::query()
    }

    async fn find_tenant_fresh(id: TenantId) -> laravel::Result<Option<Self>> {
        let _ = laravel_tenancy::tenant_id();
        if SLOW_FINDER.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
        Self::central_query()
            .filter(Self::META.key.eq(id))
            .use_write_connection()
            .first()
            .await
    }

    async fn find_tenant_committed(id: TenantId) -> laravel::Result<Option<Self>> {
        let _ = laravel_tenancy::tenant_id();
        if SLOW_FINDER.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
        laravel::db::connection(&laravel_tenancy::database::central_connection_name())?
            .outside_transaction()
            .table(Self::META.table)
            .filter(Self::META.key.eq(id))
            .use_write_connection()
            .first::<Self>()
            .await
    }
}

/// The note the current tenant's context copy carries.
fn context_note() -> Option<serde_json::Value> {
    laravel_tenancy::current().and_then(|tenant| tenant.internal("note").cloned())
}

/// A write to the process tenant reaches the process copy, which a failed `reinitialize` outside
/// any block falls back to.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:process-write")]
struct ProcessWrite;

#[command]
impl ProcessWrite {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        write_note(me.clone(), "process").await?;
        let written = context_note();
        FAIL_ENDING.store(true, Ordering::SeqCst);
        let reinitialized = laravel_tenancy::reinitialize().await;
        FAIL_ENDING.store(false, Ordering::SeqCst);
        let seen = (written, reinitialized.is_err(), context_note());
        let process = Some(serde_json::json!("process"));
        if seen != (process.clone(), true, process) {
            return Err(laravel::abort_with(
                500,
                format!("written, reinitialize failed, after the fallback: {seen:?}"),
            ));
        }
        console.line("process write ok");
        Ok(())
    }
}

/// Another model's row with the process tenant's key is refused, and the process's default
/// connection still reaches the process tenant's database.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:same-key")]
struct SameKey;

#[command]
impl SameKey {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let shadow = laravel_tenancy::central(async || Shadow::find_tenant(me.clone()).await)
            .await??
            .expect("the process tenant's row");
        let ran = laravel_tenancy::run(&shadow, async || ()).await;
        let initialized = laravel_tenancy::initialize(&shadow).await;
        let refused = |result: &laravel::Result<()>| {
            result.as_ref().is_err_and(|error| {
                matches!(
                    error.downcast_ref::<laravel_tenancy::Error>(),
                    Some(laravel_tenancy::Error::Unsupported(_))
                )
            })
        };
        let notes = Note::query().count().await;
        let seen = (
            refused(&ran),
            refused(&initialized),
            laravel_tenancy::tenant_id(),
            notes.is_ok(),
        );
        if seen != (true, true, Some(me.clone()), true) {
            return Err(laravel::abort_with(
                500,
                format!("run refused, initialize refused, tenant, notes reachable: {seen:?}"),
            ));
        }
        console.line("same key ok");
        Ok(())
    }
}

/// `reinitialize` inside `run(..)` initializes the tenant again from the database, even when its
/// model's fresh finder reads tenancy while the context is between two tenants.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:finder-read")]
struct FinderRead;

#[command]
impl FinderRead {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let shadows = laravel_tenancy::central(async || Shadow::query().get().await).await??;
        let other = shadows.into_iter().find(|tenant| tenant.id != me).unwrap();
        let seen = laravel_tenancy::run(&other, async || {
            // Written through the configured model: the context's `Shadow` copy isn't refreshed.
            write_note(other.id.clone(), "finder").await?;
            let before = context_note();
            INITIALIZINGS.lock().unwrap().clear();
            laravel_tenancy::reinitialize().await?;
            let initialized = INITIALIZINGS.lock().unwrap().contains(&other.id);
            Ok::<_, laravel::Error>((before, initialized, context_note()))
        })
        .await??;
        if !seen.1 || seen.2 != Some(serde_json::json!("finder")) || seen.0 == seen.2 {
            return Err(laravel::abort_with(
                500,
                format!("before, initialized again, after: {seen:?}"),
            ));
        }
        console.line("finder read ok");
        Ok(())
    }
}

/// A block's fallback tenant keeps the writes made to it while it wasn't current: inside a nested
/// block for another tenant, and while a failing `reinitialize` ended it.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:fallback-reload")]
struct FallbackReload;

#[command]
impl FallbackReload {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let tenants = laravel_tenancy::central(async || Tenant::query().get().await).await??;
        let process = tenants
            .iter()
            .find(|tenant| tenant.id == me)
            .unwrap()
            .clone();
        let other = tenants.into_iter().find(|tenant| tenant.id != me).unwrap();
        let failed_reinitialize = || async {
            FAIL_ENDING.store(true, Ordering::SeqCst);
            let reinitialized = laravel_tenancy::reinitialize().await;
            FAIL_ENDING.store(false, Ordering::SeqCst);
            reinitialized.is_err()
        };
        let seen = laravel_tenancy::run(&other, async || {
            laravel_tenancy::run(&process, async || {
                write_note(other.id.clone(), "inner").await
            })
            .await??;
            let inner = (failed_reinitialize().await, context_note());
            *WRITE_ON_ENDED.lock().unwrap() = Some(other.id.clone());
            let ended = (failed_reinitialize().await, context_note());
            *WRITE_ON_ENDED.lock().unwrap() = None;
            Ok::<_, laravel::Error>((inner, ended))
        })
        .await??;
        let expected = (
            (true, Some(serde_json::json!("inner"))),
            (true, Some(serde_json::json!("written while ending"))),
        );
        if seen != expected {
            return Err(laravel::abort_with(
                500,
                format!("after an inner block, after an ending write: {seen:?}"),
            ));
        }
        console.line("fallback reload ok");
        Ok(())
    }
}

/// A `reinitialize` cancelled while it reloads the block's fallback tenant leaves no central mark:
/// the context still falls back to the block's tenant.
#[derive(Debug, clap::Parser)]
#[command(name = "notes:cancelled-reload")]
struct CancelledReload;

#[command]
impl CancelledReload {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let me = laravel_tenancy::tenant_id().expect("the process tenant");
        let shadows = laravel_tenancy::central(async || Shadow::query().get().await).await??;
        let other = shadows.into_iter().find(|tenant| tenant.id != me).unwrap();
        let seen = laravel_tenancy::run(&other, async || {
            FAIL_ENDING.store(true, Ordering::SeqCst);
            SLOW_FINDER.store(true, Ordering::SeqCst);
            let timed_out = tokio::time::timeout(
                std::time::Duration::from_millis(200),
                laravel_tenancy::reinitialize(),
            )
            .await
            .is_err();
            SLOW_FINDER.store(false, Ordering::SeqCst);
            FAIL_ENDING.store(false, Ordering::SeqCst);
            let marked = laravel::context::get_hidden::<bool>("tenancy.central").is_some();
            (timed_out, marked, laravel_tenancy::tenant_id())
        })
        .await?;
        if seen != (true, false, Some(other.id.clone())) {
            return Err(laravel::abort_with(
                500,
                format!("timed out, marked central, tenant: {seen:?}"),
            ));
        }
        console.line("cancelled reload ok");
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
                .add::<EndingWrite>()
                .add::<FallbackWrite>()
                .add::<NestedFallbackWrite>()
                .add::<CancelledCentral>()
                .add::<RolledBackFallback>()
                .add::<ProcessWrite>()
                .add::<SameKey>()
                .add::<FinderRead>()
                .add::<FallbackReload>()
                .add::<CancelledReload>()
                .add::<LogLine>();
        })
        .with_events(|events, _| {
            events.listen(|event: Event<EndingTenancy>| async move {
                ENDINGS.lock().unwrap().push(event.tenant_id().to_owned());
                if FAIL_ENDING.load(Ordering::SeqCst) {
                    return Err(laravel::abort_with(500, "ending fails"));
                }
                Ok(())
            });
            events.listen(|event: Event<TenancyEnded>| async move {
                let write = {
                    let mut target = WRITE_ON_ENDED.lock().unwrap();
                    if target.as_deref() == Some(event.tenant_id()) {
                        target.take()
                    } else {
                        None
                    }
                };
                if let Some(tenant) = write {
                    write_note(tenant, "written while ending").await?;
                }
                Ok::<_, laravel::Error>(())
            });
            events.listen(|event: Event<InitializingTenancy>| async move {
                INITIALIZINGS
                    .lock()
                    .unwrap()
                    .push(event.tenant_id().to_owned());
                if FAIL_INITIALIZING.lock().unwrap().as_deref() == Some(event.tenant_id()) {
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
    if std::env::var_os(RUN_TENANT_ENV).is_some() || std::env::var_os(RUN_TENANT_HEX_ENV).is_some()
    {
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
    // Give each run its own database and logs. Launch the runner with a child-local
    // environment so its tenant commands and checks inherit the same directory.
    if std::env::var_os(DIRECTORY_ENV).is_none() {
        let root = tempfile::tempdir().expect("create scenario directory");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env(DIRECTORY_ENV, root.path())
            .status()
            .expect("start scenario runner");
        return if status.success() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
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
    let only_acme = acme.id.clone();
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
    .assert_error_output_missing(&globex.id.clone());
    assert_eq!(notes(&app, &acme).await.len(), 2);
    assert_eq!(notes(&app, &globex).await.len(), 1);
    let skip_acme = acme.id.clone();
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

    // Writes to the tenant of a nested block keep the context where the block leaves it.
    let ending_write = app
        .command_args([
            "tenants:run",
            "--tenants",
            &only_acme,
            "--",
            "notes:ending-write",
        ])
        .await;
    let fallback_write = app
        .command_args([
            "tenants:run",
            "--tenants",
            &only_acme,
            "--",
            "notes:fallback-write",
        ])
        .await;
    ending_write.assert_successful();
    fallback_write.assert_successful();
    for command in [
        "notes:process-write",
        "notes:same-key",
        "notes:finder-read",
        "notes:nested-fallback-write",
        "notes:fallback-reload",
        "notes:cancelled-reload",
        "notes:cancelled-central",
        "notes:rolled-back-fallback",
    ] {
        app.command_args(["tenants:run", "--tenants", &only_acme, "--", command])
            .await
            .assert_successful();
    }

    // An unknown command fails in the child with clap's status.
    app.command_args(["tenants:run", "--tenants", &only_acme, "--", "nope"])
        .await
        .assert_exit_code(2);

    in_process_mode(&app).await;
    child_logs(&app, &acme, &globex).await;
    executable_checks(&app, &acme, &globex).await;
    in_memory_tenant(&app, &acme, &globex).await;
    nul_key_tenant(&app).await;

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
        let directory = tenant_logs().directory(&tenant.id);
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

    let acme_id = acme.id.clone();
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
    let only_volatile = volatile.id.clone();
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

/// A tenant whose key holds a NUL, which no argument or environment variable can carry, reaches
/// its subprocess intact (as hex).
async fn nul_key_tenant(app: &Application) {
    let tenant = app
        .scope(async || {
            create!(Tenant {
                id: "nul\0key",
                data: Json(
                    serde_json::json!({ "name": "nul", "tenancy_db_name": "nulkey.sqlite" })
                )
            })
            .await
        })
        .await
        .unwrap();
    app.command_args([
        "tenants:run",
        "--tenants",
        "nul\0key",
        "--",
        "notes:add",
        "z",
    ])
    .await
    .assert_successful();
    assert_eq!(notes(app, &tenant).await, ["z @ nul via tenant"]);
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
        &acme.id.clone(),
        "--",
        "notes:central-job",
    ])
    .await
    .assert_successful();
}
