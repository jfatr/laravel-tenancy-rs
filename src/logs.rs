//! Per-tenant log files, the counterpart of stancl/tenancy's `LogChannelBootstrapper`.
//!
//! laravel-rust builds its log channels once at boot, so a channel can't be re-pointed per
//! tenant. Every line written while a tenant is current already carries `tenant_id` (the
//! tenancy lifecycle adds it to Laravel's context). [`TenantLogs`] adds an opt-in `tracing`
//! layer that also copies those lines into a file per tenant and day, as JSON lines:
//!
//! ```text
//! {base_path}/storage/logs/tenants/{tenant id}/{YYYY-MM-DD}.log
//! ```
//!
//! The application's own channels keep receiving every line; central lines (no tenant current)
//! only go to them.
//!
//! ```no_run
//! use laravel_tenancy::logs::TenantLogs;
//!
//! laravel::Application::configure().with_logging(|logging, config| {
//!     logging.layer(TenantLogs::from_config(config).layer());
//! });
//! ```
//!
//! Lines are written by a background thread that keeps a bounded number of files open, and are
//! flushed whenever its queue is empty. The thread lives as long as the process, so lines still
//! queued when the process exits are lost: call [`flush`] once the application has stopped.
//!
//! ```no_run
//! # fn application() -> laravel::Application { unimplemented!() }
//! fn main() -> std::process::ExitCode {
//!     let code = application().run();
//!     if let Err(error) = laravel_tenancy::logs::flush() {
//!         eprintln!("tenant logs couldn't be flushed: {error}");
//!     }
//!     code
//! }
//! ```
//!
//! Add [`PipelineStep::DeleteLogs`] to the `deleted` pipeline to remove a tenant's log files with
//! the tenant.
//!
//! [`PipelineStep::DeleteLogs`]: crate::lifecycle::PipelineStep::DeleteLogs

use crate::TenantId;
use laravel::config::Config;
use laravel::context::{self, Context};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{FilterExt, LevelFilter, filter_fn};
use tracing_subscriber::layer::Context as LayerContext;
use tracing_subscriber::registry::LookupSpan;

/// The target of the [`span`] this module creates. A tenant span created by hand must use this
/// target and [`SPAN_NAME`] and record `tenant_id` as the key's text: `tenant_id = %key` or
/// `tenant_id = key.as_str()`. `tenant_id = ?key` records the key's `Debug` text, quotes
/// included, which names another directory. At `INFO` level or above, as [`span`] is, it is
/// seen whatever the layer's level; a more verbose one only when the layer's level allows it.
pub const SPAN_TARGET: &str = "laravel_tenancy";
/// The name of the [`span`] this module creates; see [`SPAN_TARGET`].
pub const SPAN_NAME: &str = "tenant";

/// Lines waiting for the writer thread; further lines are dropped, as `tracing-appender`'s
/// non-blocking writer does, rather than slowing the application down.
const QUEUE: usize = 65_536;

/// Where each tenant's log files live.
#[derive(Debug, Clone)]
enum Directory {
    /// `{root}/{tenant id}`.
    PerTenant(PathBuf),
    /// `{storage}/{suffix_base}{tenant id}/logs`, inside the tenant's storage directory.
    TenantStorage {
        storage: PathBuf,
        suffix_base: String,
    },
}

impl Directory {
    fn of(&self, tenant: &str) -> PathBuf {
        match self {
            Self::PerTenant(root) => root.join(tenant),
            Self::TenantStorage {
                storage,
                suffix_base,
            } => storage.join(format!("{suffix_base}{tenant}")).join("logs"),
        }
    }
}

/// Settings of the per-tenant log sink. Build its layer with [`TenantLogs::layer`].
#[derive(Debug, Clone)]
pub struct TenantLogs {
    directory: Directory,
    level: LevelFilter,
    max_open_files: usize,
}

impl TenantLogs {
    /// Write each tenant's lines to `{directory}/{tenant id}/{YYYY-MM-DD}.log`.
    #[must_use]
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: Directory::PerTenant(directory.into()),
            level: LevelFilter::INFO,
            max_open_files: 128,
        }
    }

    /// [`new`](Self::new) with `{base_path}/storage/logs/tenants`.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        Self::new(
            config
                .app
                .base_path
                .join("storage")
                .join("logs")
                .join("tenants"),
        )
    }

    /// Write each tenant's lines inside its storage directory, as
    /// [`tenant_storage_path`](crate::filesystem::tenant_storage_path) names it:
    /// `{base_path}/storage/{suffix_base}{tenant id}/logs/{YYYY-MM-DD}.log`. Deleting the tenant's
    /// storage then deletes its logs too.
    #[must_use]
    pub fn in_tenant_storage(config: &Config) -> Self {
        let suffix_base = config.get::<crate::TenancyConfig>().map_or_else(
            || crate::TenancyConfig::default().storage_suffix_base,
            |tenancy| tenancy.storage_suffix_base.clone(),
        );
        Self {
            directory: Directory::TenantStorage {
                storage: config.app.base_path.join("storage"),
                suffix_base,
            },
            ..Self::new(PathBuf::new())
        }
    }

    /// The most verbose level written to tenant files; `INFO` by default.
    #[must_use]
    pub const fn level(mut self, level: LevelFilter) -> Self {
        self.level = level;
        self
    }

    /// How many tenant files stay open at once; the least recently written one is closed when
    /// another tenant's file must open. 128 by default.
    #[must_use]
    pub fn max_open_files(mut self, max: usize) -> Self {
        self.max_open_files = max.max(1);
        self
    }

    /// The directory holding `tenant`'s log files. A key that can't name a directory (empty,
    /// starting with a dot, or with a path separator or a NUL) gets no files: its lines are
    /// dropped and reported on stderr, and deleting its logs fails. Keys that differ only in case
    /// share a directory on a case-insensitive file system.
    #[must_use]
    pub fn directory(&self, tenant: &str) -> PathBuf {
        self.directory.of(tenant)
    }

    /// The `tracing` layer: add it with `LogLayers::layer`, from `with_logging` or a service
    /// provider's `Registrar::logging`. It starts the writer thread. The layer is installed in
    /// the global subscriber, which is never dropped, so the thread lives as long as the process:
    /// call [`flush`] after `Application::run` returns, or the lines still queued are lost (see
    /// the [module](self) docs).
    ///
    /// # Panics
    /// Panics if the writer thread can't be spawned.
    #[must_use]
    pub fn layer<S>(self) -> impl Layer<S> + Send + Sync + 'static
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let (sender, receiver) = sync_channel(QUEUE);
        let directory = self.directory.clone();
        let max_open_files = self.max_open_files;
        std::thread::Builder::new()
            .name("tenant-logs".into())
            .spawn(move || Writer::new(directory, max_open_files).run(&receiver))
            .expect("the tenant log writer thread starts");
        let sink = Arc::new(Sink {
            sender,
            in_storage: matches!(self.directory, Directory::TenantStorage { .. }),
        });
        sinks().push(Arc::downgrade(&sink));
        // An `INFO` tenant span is seen whatever the level, so lines outside the application still
        // find it. The `INFO` hint keeps the global maximum level from rising to `TRACE`, so the
        // filter must not accept a more verbose span.
        let tenant_span =
            filter_fn(|metadata| *metadata.level() <= Level::INFO && is_tenant_span(metadata))
                .with_max_level_hint(LevelFilter::INFO);
        let filter = self.level.or(tenant_span);
        TenantLogLayer { sink }.with_filter(filter)
    }
}

/// A `tenant` span for the current tenant, or a disabled span in the central context and
/// outside the application.
///
/// Tenancy doesn't open this span itself: every line in a tenant's context already carries
/// `tenant_id`, and the channels would print the span on every line too. Instrument work with it
/// when spans are exported (OpenTelemetry), or before handing work to a task spawned outside the
/// application's context, which [`TenantLogs`] then still routes to the tenant's file:
///
/// ```ignore
/// use tracing::Instrument;
/// tokio::spawn(work.instrument(laravel_tenancy::logs::span()));
/// ```
#[must_use]
pub fn span() -> tracing::Span {
    match Context::current().and_then(|_| context_tenant()) {
        Some(tenant) => tracing::info_span!(target: SPAN_TARGET, SPAN_NAME, tenant_id = %tenant),
        None => tracing::Span::none(),
    }
}

/// A `tenant` span that sends its lines to `tenant`'s file whatever the context, without the
/// context's values: for a line about another tenant's work, such as a [pinned](crate::mail::pinned)
/// email's failure. At `ERROR` level, so a level filter that lets a line inside it through lets
/// the span through too; a span some filter still disables routes nothing, which callers check.
pub(crate) fn span_for(tenant: &str) -> tracing::Span {
    tracing::error_span!(target: SPAN_TARGET, SPAN_NAME, tenant_id = %tenant, routed = true)
}

/// Wait until every line logged so far is in its tenant's file. Call it before the process
/// exits (see the [module](self) docs).
///
/// It blocks until the writer threads answer, so async code calls it through
/// `laravel::task::spawn_blocking`.
///
/// # Errors
/// Returns the first error a writer got writing a line or flushing a file since the previous
/// `flush` (a line that couldn't be written is dropped); every writer is flushed.
pub fn flush() -> io::Result<()> {
    let mut first = None;
    for sink in live_sinks() {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Flush(done)).is_ok()
            && let Ok(Err(error)) = wait.recv()
        {
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(()), Err)
}

/// Held while slow work is handed to the writers that store files in tenant storage (a pause, a
/// log deletion), so none enters such a writer's queue while another is paused waiting for it, and
/// two callers never pause them in crossed order. Only those writers are ever paused, so work for
/// the others doesn't take it; writer threads never do.
fn slow_work() -> std::sync::MutexGuard<'static, ()> {
    static SLOW_WORK: Mutex<()> = Mutex::new(());
    SLOW_WORK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run `f` while no writer has `tenant`'s files open in its storage directory: each sink writing
/// there first writes out its queue, then closes them and pauses, so lines keep their order in its
/// queue, until `f` returns or unwinds. Keep `f` short (a rename): every tenant's lines wait
/// meanwhile, and are dropped once the queue is full. `f` must not wait for the writers
/// ([`flush`], [`delete_tenant_logs`]).
pub(crate) fn while_closed<T>(tenant: &str, f: impl FnOnce() -> T) -> T {
    let sinks: Vec<_> = live_sinks()
        .into_iter()
        .filter(|sink| sink.in_storage)
        .collect();
    if sinks.is_empty() {
        return f();
    }
    let _slow_work = slow_work();
    // Drain every queue while no writer is paused, so none waits for another's backlog.
    let synced: Vec<_> = sinks
        .iter()
        .filter_map(|sink| {
            let (done, wait) = sync_channel(1);
            sink.sender.send(Message::Sync(done)).ok().map(|()| wait)
        })
        .collect();
    for wait in synced {
        let _ = wait.recv();
    }
    // Dropping a sender, after `f` returns or while it unwinds, resumes its writer.
    let mut paused_sinks = Vec::new();
    let mut acknowledgements = Vec::new();
    for sink in &sinks {
        let (paused, wait) = sync_channel(1);
        let (resume, resumed) = sync_channel(1);
        let pause = Message::Pause {
            tenant: tenant.to_owned(),
            paused,
            resume: resumed,
        };
        if sink.sender.send(pause).is_ok() {
            paused_sinks.push(resume);
            acknowledgements.push(wait);
        }
    }
    for wait in acknowledgements {
        let _ = wait.recv();
    }
    let result = f();
    drop(paused_sinks);
    result
}

/// Delete `tenant`'s log files (`PipelineStep::DeleteLogs`). Lines the tenant logs afterwards
/// start new files.
///
/// It blocks until the writer threads answer, so async code calls it through
/// `laravel::task::spawn_blocking`.
///
/// It needs the [`TenantLogs`] layer installed in the calling process, the queue worker's too when
/// the pipeline is queued.
///
/// # Errors
/// Returns the first filesystem error other than a missing directory; every sink deletes its
/// files. Fails when no `TenantLogs` layer is installed in this process, since it then doesn't
/// know where the files are.
pub fn delete_tenant_logs(tenant: &str) -> io::Result<()> {
    delete_from(live_sinks(), tenant)
}

fn delete_from(sinks: Vec<Arc<Sink>>, tenant: &str) -> io::Result<()> {
    if sinks.is_empty() {
        return Err(io::Error::other(
            "no TenantLogs layer is installed in this process, so the tenant's log files weren't \
             deleted",
        ));
    }
    let delete = |sinks: &[Arc<Sink>]| {
        let mut first = None;
        for sink in sinks {
            let (done, wait) = sync_channel(1);
            if sink
                .sender
                .send(Message::Delete(tenant.to_owned(), done))
                .is_ok()
                && let Ok(Err(error)) = wait.recv()
            {
                first.get_or_insert(error);
            }
        }
        first
    };
    let (in_storage, elsewhere): (Vec<_>, Vec<_>) =
        sinks.into_iter().partition(|sink| sink.in_storage);
    let mut first = delete(&elsewhere);
    if !in_storage.is_empty() {
        let _slow_work = slow_work();
        let error = delete(&in_storage);
        first = first.or(error);
    }
    first.map_or(Ok(()), Err)
}

/// The tenant of the current context, which must exist; `None` in the central context. In a
/// `tenants:run` subprocess, a fresh context counts as the process tenant's, as the accessors do.
fn context_tenant() -> Option<TenantId> {
    crate::tenancy::current_id()
}

fn is_tenant_span(metadata: &Metadata<'_>) -> bool {
    metadata.is_span() && metadata.name() == SPAN_NAME && metadata.target() == SPAN_TARGET
}

struct Sink {
    sender: SyncSender<Message>,
    /// Whether its files live in the tenants' storage directories.
    in_storage: bool,
}

fn sinks() -> std::sync::MutexGuard<'static, Vec<Weak<Sink>>> {
    static SINKS: Mutex<Vec<Weak<Sink>>> = Mutex::new(Vec::new());
    SINKS.lock().unwrap_or_else(PoisonError::into_inner)
}

fn live_sinks() -> Vec<Arc<Sink>> {
    let mut sinks = sinks();
    sinks.retain(|sink| sink.strong_count() > 0);
    sinks.iter().filter_map(Weak::upgrade).collect()
}

enum Message {
    Line {
        tenant: TenantId,
        date: String,
        line: String,
    },
    Flush(SyncSender<io::Result<()>>),
    /// Answer once every earlier message is handled.
    Sync(SyncSender<()>),
    /// Close the tenant's file, answer `paused`, and wait until `resume`'s sender is dropped.
    Pause {
        tenant: TenantId,
        paused: SyncSender<()>,
        resume: Receiver<()>,
    },
    Delete(TenantId, SyncSender<io::Result<()>>),
}

/// The layer [`TenantLogs::layer`] builds.
struct TenantLogLayer {
    sink: Arc<Sink>,
}

/// The tenant of a [`span`], kept in the span's extensions, and whether the span routes its lines
/// whatever the context ([`span_for`]).
struct SpanTenant {
    tenant: TenantId,
    routed: bool,
}

impl<S> Layer<S> for TenantLogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: LayerContext<'_, S>) {
        if !is_tenant_span(attrs.metadata()) {
            return;
        }
        let mut visitor = TenantField::default();
        attrs.record(&mut visitor);
        if let (Some(tenant), Some(span)) = (visitor.tenant, ctx.span(id)) {
            // Every `TenantLogs` layer sees the span, and they share its extensions.
            span.extensions_mut().replace(SpanTenant {
                tenant,
                routed: visitor.routed,
            });
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: LayerContext<'_, S>) {
        let span_tenant = |routed_only: bool| {
            ctx.event_scope(event).and_then(|scope| {
                scope.into_iter().find_map(|span| {
                    let extensions = span.extensions();
                    let found = extensions.get::<SpanTenant>()?;
                    (found.routed || !routed_only).then(|| found.tenant.clone())
                })
            })
        };
        // A routed span wins. Otherwise the context decides when there is one, so `central()`
        // inside a tenant span stays central.
        let routed = span_tenant(true);
        let tenant = if routed.is_some() {
            routed.clone()
        } else if Context::current().is_some() {
            context_tenant()
        } else {
            span_tenant(false)
        };
        let Some(tenant) = tenant else {
            return;
        };
        let (date, time) = now();
        let routed = routed.is_some();
        let line = json_line(event, &tenant, time, routed);
        // A full queue drops the line rather than blocking the application.
        let _ = self
            .sink
            .sender
            .try_send(Message::Line { tenant, date, line });
    }
}

#[derive(Default)]
struct TenantField {
    tenant: Option<TenantId>,
    routed: bool,
}

impl Visit for TenantField {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "routed" {
            self.routed = value;
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "tenant_id" {
            self.tenant = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "tenant_id" {
            // `tenant_id = %key` records through `Debug` with the key's `Display` text, which is
            // kept as is. A `?key` field's quotes can't be told from a key's own, so they stay too
            // (see `SPAN_TARGET`).
            self.tenant = Some(format!("{value:?}"));
        }
    }
}

/// An event's message and fields as JSON values.
#[derive(Default)]
struct Fields {
    message: Option<String>,
    fields: Map<String, Value>,
}

impl Fields {
    fn insert(&mut self, field: &Field, value: Value) {
        if field.name() == "message" {
            self.message = Some(match value {
                Value::String(message) => message,
                other => other.to_string(),
            });
        } else {
            self.fields.insert(field.name().to_owned(), value);
        }
    }
}

impl Visit for Fields {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, value.into());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, value.to_string().into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, format!("{value:?}").into());
    }
}

/// `{"time","level","message","target","tenant_id","fields","context"}`, as laravel-rust's JSON
/// channel format names them.
/// The JSON line of `event`. A `routed` line belongs to another tenant than the context's, so it
/// carries none of the context's values.
fn json_line(event: &Event<'_>, tenant: &str, time: String, routed: bool) -> String {
    #[derive(serde::Serialize)]
    struct Line<'a> {
        time: String,
        level: &'static str,
        message: String,
        target: &'a str,
        tenant_id: &'a str,
        #[serde(skip_serializing_if = "Map::is_empty")]
        fields: Map<String, Value>,
        #[serde(skip_serializing_if = "Map::is_empty")]
        context: Map<String, Value>,
    }

    let metadata = event.metadata();
    let mut fields = Fields::default();
    event.record(&mut fields);
    let level = match *metadata.level() {
        Level::TRACE => "trace",
        Level::DEBUG => "debug",
        Level::INFO => "info",
        Level::WARN => "warning",
        Level::ERROR => "error",
    };

    let context = if !routed && Context::current().is_some() {
        let mut values = context::all();
        values.remove(crate::tenancy::LOGGED_TENANT_ID);
        values
    } else {
        Map::new()
    };
    let mut line = serde_json::to_string(&Line {
        time,
        level,
        message: fields.message.unwrap_or_default(),
        target: metadata.target(),
        tenant_id: tenant,
        fields: fields.fields,
        context,
    })
    .expect("a tenant log line serializes");
    line.push('\n');
    line
}

/// Today's UTC date (`YYYY-MM-DD`) and the time (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
fn now() -> (String, String) {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = since_epoch.as_secs();
    let days = i64::try_from(seconds / 86_400).unwrap_or(i64::MAX);
    let (year, month, day) = civil_from_days(days);
    let date = format!("{year:04}-{month:02}-{day:02}");
    let of_day = seconds % 86_400;
    let time = format!(
        "{date}T{:02}:{:02}:{:02}.{:06}Z",
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60,
        since_epoch.subsec_micros()
    );
    (date, time)
}

/// The proleptic Gregorian date of a day count since 1970-01-01 (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = u32::try_from(day_of_year - (153 * month_index + 2) / 5 + 1).unwrap_or(1);
    let month = u32::try_from(if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    })
    .unwrap_or(1);
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// A tenant's open file for one day.
struct Open {
    date: String,
    file: BufWriter<File>,
    used: u64,
}

/// The writer thread's state: the open files, by tenant.
struct Writer {
    directory: Directory,
    max_open_files: usize,
    open: HashMap<TenantId, Open>,
    /// The first error writing a line or flushing a file since the last `Flush` reply.
    failed: Option<io::Error>,
    tick: u64,
}

impl Writer {
    fn new(directory: Directory, max_open_files: usize) -> Self {
        Self {
            directory,
            max_open_files,
            open: HashMap::new(),
            failed: None,
            tick: 0,
        }
    }

    fn run(mut self, receiver: &Receiver<Message>) {
        while let Ok(message) = receiver.recv() {
            self.handle(message);
            while let Ok(message) = receiver.try_recv() {
                self.handle(message);
            }
            let _ = self.flush();
        }
        let _ = self.flush();
    }

    fn handle(&mut self, message: Message) {
        match message {
            Message::Line { tenant, date, line } => {
                let result = self.write(&tenant, date, &line);
                let _ = Self::report(
                    &mut self.failed,
                    &tenant,
                    "line couldn't be written",
                    result,
                );
            }
            Message::Flush(done) => {
                let result = self.flush();
                let _ = done.send(self.failed.take().map_or(result, Err));
            }
            Message::Sync(done) => {
                let _ = done.send(());
            }
            Message::Pause {
                tenant,
                paused,
                resume,
            } => {
                self.close(&tenant);
                if paused.send(()).is_ok() {
                    // Returns once the sender is dropped.
                    let _ = resume.recv();
                }
            }
            Message::Delete(tenant, done) => {
                self.close(&tenant);
                let result = crate::filesystem::check_path_key(&tenant).and_then(|()| {
                    match std::fs::remove_dir_all(self.directory.of(&tenant)) {
                        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
                        _ => Ok(()),
                    }
                });
                let _ = done.send(result);
            }
        }
    }

    /// Report a failed write or flush on stderr, since a logger can't report its own failures
    /// through `tracing`, and keep the first one for the next `Flush` reply. Failed lines are
    /// dropped rather than retried.
    fn report(
        failed: &mut Option<io::Error>,
        tenant: &str,
        what: &str,
        result: io::Result<()>,
    ) -> io::Result<()> {
        if let Err(error) = &result {
            eprintln!("tenant {tenant}'s log {what}: {error}");
        }
        match result {
            Err(error) if failed.is_none() => {
                // `Flush` answers with the original, which keeps the OS error code.
                let copy = copy(&error);
                *failed = Some(error);
                Err(copy)
            }
            result => result,
        }
    }

    fn write(&mut self, tenant: &str, date: String, line: &str) -> io::Result<()> {
        self.tick += 1;
        let tick = self.tick;
        let current = self.open.get(tenant).is_some_and(|open| open.date == date);
        if !current {
            self.close(tenant);
            if self.open.len() >= self.max_open_files {
                self.evict();
            }
            crate::filesystem::check_path_key(tenant)?;
            let file = open_file(&self.directory.of(tenant), &date)?;
            self.open.insert(
                tenant.to_owned(),
                Open {
                    date,
                    file: BufWriter::new(file),
                    used: tick,
                },
            );
        }
        let open = self
            .open
            .get_mut(tenant)
            .expect("the tenant's file is open");
        open.used = tick;
        open.file.write_all(line.as_bytes())
    }

    /// Close the least recently written file.
    fn evict(&mut self) {
        let oldest = self
            .open
            .iter()
            .min_by_key(|(_, open)| open.used)
            .map(|(tenant, _)| tenant.clone());
        if let Some(tenant) = oldest {
            self.close(&tenant);
        }
    }

    /// Flush and close `tenant`'s open file, if any.
    fn close(&mut self, tenant: &str) {
        if let Some(mut open) = self.open.remove(tenant) {
            let result = open.file.flush();
            let _ = Self::report(
                &mut self.failed,
                tenant,
                "lines couldn't be written",
                result,
            );
        }
    }

    /// Flush every open file, returning the first error.
    fn flush(&mut self) -> io::Result<()> {
        let mut first = None;
        for (tenant, open) in &mut self.open {
            let result = open.file.flush();
            if let Err(error) = Self::report(
                &mut self.failed,
                tenant,
                "lines couldn't be written",
                result,
            ) {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }
}

/// A copy of `error` with its OS error code, or its kind and message when it has none.
fn copy(error: &io::Error) -> io::Error {
    error.raw_os_error().map_or_else(
        || io::Error::new(error.kind(), error.to_string()),
        io::Error::from_raw_os_error,
    )
}

fn open_file(directory: &Path, date: &str) -> io::Result<File> {
    std::fs::create_dir_all(directory)?;
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join(format!("{date}.log")))
}

#[cfg(test)]
mod tests {
    use super::{
        Directory, Message, SPAN_NAME, SPAN_TARGET, TenantLogs, Writer, civil_from_days,
        delete_from,
    };
    use crate::TenantId;
    use std::sync::mpsc::sync_channel;
    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::layer::SubscriberExt;

    fn tenant() -> TenantId {
        "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69".to_owned()
    }

    fn contents(directory: &std::path::Path) -> String {
        std::fs::read_dir(directory).map_or_default(|files| {
            files
                .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
                .collect()
        })
    }

    #[test]
    fn a_key_that_can_not_name_a_directory_writes_and_deletes_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let mut writer = Writer::new(Directory::PerTenant(root.clone()), 8);
        let escape = "../escape";
        assert!(writer.write(escape, "2026-12-05".into(), "line\n").is_err());
        assert!(!directory.path().join("escape").exists());
        std::fs::create_dir_all(directory.path().join("escape")).unwrap();
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Delete(escape.to_owned(), done));
        assert!(wait.recv().unwrap().is_err());
        assert!(directory.path().join("escape").exists());
    }

    #[test]
    fn two_sinks_share_a_tenant_span() {
        let directory = tempfile::tempdir().unwrap();
        let first = TenantLogs::new(directory.path().join("first"));
        let second = TenantLogs::new(directory.path().join("second"));
        let subscriber = tracing_subscriber::registry()
            .with(first.clone().layer())
            .with(second.clone().layer());
        // Keep the layers, and so their sinks, alive until the lines are flushed.
        let _subscriber = tracing::subscriber::set_default(subscriber);
        tracing::info_span!(target: SPAN_TARGET, SPAN_NAME, tenant_id = %tenant())
            .in_scope(|| tracing::info!("both"));
        super::flush().unwrap();
        assert!(contents(&first.directory(&tenant())).contains("both"));
        assert!(contents(&second.directory(&tenant())).contains("both"));
    }

    #[test]
    fn a_verbose_tenant_span_routes_when_the_level_allows_it() {
        let directory = tempfile::tempdir().unwrap();
        let sink = TenantLogs::new(directory.path()).level(LevelFilter::DEBUG);
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(sink.clone().layer()),
        );
        tracing::debug_span!(target: SPAN_TARGET, SPAN_NAME, tenant_id = %tenant())
            .in_scope(|| tracing::info!("verbose span"));
        super::flush().unwrap();
        assert!(contents(&sink.directory(&tenant())).contains("verbose span"));
    }

    #[test]
    fn a_routed_span_wins_over_an_enclosing_tenant_span() {
        let directory = tempfile::tempdir().unwrap();
        let sink = TenantLogs::new(directory.path());
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(sink.clone().layer()),
        );
        let other: TenantId = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a70".to_owned();
        tracing::info_span!(target: SPAN_TARGET, SPAN_NAME, tenant_id = %other).in_scope(|| {
            super::span_for(&tenant()).in_scope(|| tracing::info!("routed"));
        });
        super::flush().unwrap();
        assert!(contents(&sink.directory(&tenant())).contains("routed"));
        assert!(!contents(&sink.directory(&other)).contains("routed"));
    }

    #[test]
    fn deleting_without_a_layer_fails() {
        assert!(delete_from(Vec::new(), &tenant()).is_err());
    }

    fn line(text: &str) -> Message {
        Message::Line {
            tenant: tenant(),
            date: "2026-12-04".into(),
            line: format!("{text}\n"),
        }
    }

    #[test]
    fn a_flush_reports_a_line_that_couldnt_be_written() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        // The tenant's directory can't be created where a file is.
        std::fs::write(root.join(tenant()), "").unwrap();
        let mut writer = Writer::new(Directory::PerTenant(root), 4);
        writer.handle(line("lost"));
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Flush(done));
        // The OS error, code included.
        assert!(wait.recv().unwrap().unwrap_err().raw_os_error().is_some());
        // Reported once.
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Flush(done));
        wait.recv().unwrap().unwrap();
    }

    #[test]
    fn a_paused_writer_keeps_the_order_of_its_lines() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let logs = root.join(tenant());
        let tombstone = directory.path().join("tombstone");
        let (sender, receiver) = sync_channel(16);
        let writer = Writer::new(Directory::PerTenant(root), 4);
        let thread = std::thread::spawn(move || writer.run(&receiver));
        sender.send(line("before")).unwrap();
        let (paused, wait) = sync_channel(1);
        let (resume, resumed) = sync_channel(1);
        sender
            .send(Message::Pause {
                tenant: tenant(),
                paused,
                resume: resumed,
            })
            .unwrap();
        wait.recv().unwrap();
        // The file is closed and the writer waits: the directory moves with every earlier line,
        // and a later line stays queued.
        std::fs::rename(&logs, &tombstone).unwrap();
        sender.send(line("after")).unwrap();
        assert!(!logs.exists());
        drop(resume);
        let (done, flushed) = sync_channel(1);
        sender.send(Message::Flush(done)).unwrap();
        flushed.recv().unwrap().unwrap();
        drop(sender);
        thread.join().unwrap();
        assert_eq!(contents(&tombstone), "before\n");
        assert_eq!(contents(&logs), "after\n");
    }

    #[test]
    fn days_map_to_gregorian_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(20_791), (2026, 12, 4));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }
}
