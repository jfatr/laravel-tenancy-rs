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
use std::collections::{HashMap, HashSet};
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
/// target and [`SPAN_NAME`] and record `tenant_id`. At `INFO` level or above, as [`span`] is, it is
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
    fn of(&self, tenant: TenantId) -> PathBuf {
        match self {
            Self::PerTenant(root) => root.join(tenant.to_string()),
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

    /// The directory holding `tenant`'s log files.
    #[must_use]
    pub fn directory(&self, tenant: TenantId) -> PathBuf {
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

/// Wait until every line logged so far is in its tenant's file. Call it before the process
/// exits (see the [module](self) docs). While a tenant's storage is being deleted, its lines wait
/// for the deletion to end, and so does this.
///
/// It blocks until the writer threads answer, so async code calls it through
/// `laravel::task::spawn_blocking`.
///
/// # Errors
/// Returns the first error a writer got while writing its files out; every writer is flushed.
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

/// Run `delete` while no writer has `tenant`'s files open in its storage directory: each sink
/// writing there closes them and keeps the tenant's lines in memory until `delete` returns, then
/// writes them to new files. Other tenants' lines are written meanwhile.
pub(crate) fn while_closed<T>(tenant: TenantId, delete: impl FnOnce() -> T) -> T {
    /// Releases the held sinks once `delete` returns or unwinds.
    struct Held(TenantId, Vec<Arc<Sink>>);

    impl Drop for Held {
        fn drop(&mut self) {
            for sink in &self.1 {
                let _ = sink.sender.send(Message::Release(self.0));
            }
        }
    }

    let mut held = Held(tenant, Vec::new());
    for sink in live_sinks().into_iter().filter(|sink| sink.in_storage) {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Hold(tenant, done)).is_ok() && wait.recv().is_ok() {
            held.1.push(sink);
        }
    }
    delete()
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
pub fn delete_tenant_logs(tenant: TenantId) -> io::Result<()> {
    delete_from(live_sinks(), tenant)
}

fn delete_from(sinks: Vec<Arc<Sink>>, tenant: TenantId) -> io::Result<()> {
    if sinks.is_empty() {
        return Err(io::Error::other(
            "no TenantLogs layer is installed in this process, so the tenant's log files weren't \
             deleted",
        ));
    }
    let mut first = None;
    for sink in sinks {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Delete(tenant, done)).is_ok()
            && let Ok(Err(error)) = wait.recv()
        {
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(()), Err)
}

/// The tenant of the current context, which must exist; `None` in the central context.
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
    /// Close the tenant's file and keep its lines in memory until `Release`.
    Hold(TenantId, SyncSender<()>),
    Release(TenantId),
    Delete(TenantId, SyncSender<io::Result<()>>),
}

/// The layer [`TenantLogs::layer`] builds.
struct TenantLogLayer {
    sink: Arc<Sink>,
}

/// The tenant of a [`span`], kept in the span's extensions.
struct SpanTenant(TenantId);

impl<S> Layer<S> for TenantLogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: LayerContext<'_, S>) {
        if !is_tenant_span(attrs.metadata()) {
            return;
        }
        let mut visitor = TenantField(None);
        attrs.record(&mut visitor);
        if let (Some(tenant), Some(span)) = (visitor.0, ctx.span(id)) {
            // Every `TenantLogs` layer sees the span, and they share its extensions.
            span.extensions_mut().replace(SpanTenant(tenant));
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: LayerContext<'_, S>) {
        // The context decides when there is one, so `central()` inside a tenant span stays central.
        let tenant = if Context::current().is_some() {
            context_tenant()
        } else {
            ctx.event_scope(event).and_then(|scope| {
                scope
                    .into_iter()
                    .find_map(|span| span.extensions().get::<SpanTenant>().map(|found| found.0))
            })
        };
        let Some(tenant) = tenant else {
            return;
        };
        let (date, time) = now();
        let line = json_line(event, tenant, time);
        // A full queue drops the line rather than blocking the application.
        let _ = self
            .sink
            .sender
            .try_send(Message::Line { tenant, date, line });
    }
}

struct TenantField(Option<TenantId>);

impl Visit for TenantField {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "tenant_id" {
            self.0 = value.parse().ok();
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "tenant_id" {
            self.0 = format!("{value:?}").trim_matches('"').parse().ok();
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
fn json_line(event: &Event<'_>, tenant: TenantId, time: String) -> String {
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

    let mut line = Map::new();
    line.insert("time".into(), time.into());
    line.insert("level".into(), level.into());
    line.insert("message".into(), fields.message.unwrap_or_default().into());
    line.insert("target".into(), metadata.target().into());
    line.insert("tenant_id".into(), tenant.to_string().into());
    if !fields.fields.is_empty() {
        line.insert("fields".into(), fields.fields.into());
    }
    if Context::current().is_some() {
        let mut values = context::all();
        values.remove(crate::tenancy::LOGGED_TENANT_ID);
        if !values.is_empty() {
            line.insert("context".into(), values.into());
        }
    }
    let mut line = Value::Object(line).to_string();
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

/// A tenant whose storage is being deleted: how many deletions hold it, and its lines meanwhile.
#[derive(Default)]
struct Held {
    holds: usize,
    lines: Vec<(String, String)>,
}

/// A `Flush` waiting for the tenants whose lines were held when it arrived.
struct Parked {
    done: SyncSender<io::Result<()>>,
    /// The result of flushing the open files when it arrived.
    result: io::Result<()>,
    waiting: HashSet<TenantId>,
}

/// The writer thread's state: the open files, by tenant.
struct Writer {
    directory: Directory,
    max_open_files: usize,
    open: HashMap<TenantId, Open>,
    held: HashMap<TenantId, Held>,
    /// `Flush` replies parked until the lines held when they arrived are written.
    flushes: Vec<Parked>,
    tick: u64,
}

impl Writer {
    fn new(directory: Directory, max_open_files: usize) -> Self {
        Self {
            directory,
            max_open_files,
            open: HashMap::new(),
            held: HashMap::new(),
            flushes: Vec::new(),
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
                if let Some(held) = self.held.get_mut(&tenant) {
                    // Bounded like the queue: past it, lines are dropped as a full queue drops them.
                    if held.lines.len() < QUEUE {
                        held.lines.push((date, line));
                    }
                } else {
                    self.write_line(tenant, date, &line);
                }
            }
            Message::Flush(done) => {
                let result = self.flush();
                let waiting: HashSet<TenantId> = self
                    .held
                    .iter()
                    .filter(|(_, held)| !held.lines.is_empty())
                    .map(|(tenant, _)| *tenant)
                    .collect();
                if waiting.is_empty() {
                    let _ = done.send(result);
                } else {
                    self.flushes.push(Parked {
                        done,
                        result,
                        waiting,
                    });
                }
            }
            Message::Hold(tenant, done) => {
                self.close(tenant);
                self.held.entry(tenant).or_default().holds += 1;
                let _ = done.send(());
            }
            Message::Release(tenant) => {
                let Some(held) = self.held.get_mut(&tenant) else {
                    return;
                };
                held.holds -= 1;
                if held.holds == 0
                    && let Some(held) = self.held.remove(&tenant)
                {
                    for (date, line) in held.lines {
                        self.write_line(tenant, date, &line);
                    }
                    self.answer_flushes(tenant);
                }
            }
            Message::Delete(tenant, done) => {
                self.close(tenant);
                let result = match std::fs::remove_dir_all(self.directory.of(tenant)) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
                    _ => Ok(()),
                };
                // Lines held before a deletion go with the files once they are gone; later ones
                // still wait. When the deletion fails, they are written on `Release`.
                if result.is_ok()
                    && let Some(held) = self.held.get_mut(&tenant)
                    && !held.lines.is_empty()
                {
                    held.lines.clear();
                    self.answer_flushes(tenant);
                }
                let _ = done.send(result);
            }
        }
    }

    /// `tenant`'s held lines are no longer pending: answer the parked flushes left waiting for
    /// nothing else.
    fn answer_flushes(&mut self, tenant: TenantId) {
        for parked in &mut self.flushes {
            parked.waiting.remove(&tenant);
        }
        if self.flushes.iter().all(|parked| !parked.waiting.is_empty()) {
            return;
        }
        let result = self.flush();
        let (ready, waiting) = std::mem::take(&mut self.flushes)
            .into_iter()
            .partition(|parked| parked.waiting.is_empty());
        self.flushes = waiting;
        for parked in ready {
            let _ = parked.done.send(match (parked.result, &result) {
                (Err(error), _) => Err(error),
                (Ok(()), Err(error)) => Err(io::Error::new(error.kind(), error.to_string())),
                (Ok(()), Ok(())) => Ok(()),
            });
        }
    }

    fn write_line(&mut self, tenant: TenantId, date: String, line: &str) {
        // A logger can't report its own failures through `tracing`, and stderr is all that's
        // left; a failed line is dropped rather than retried.
        if let Err(error) = self.write(tenant, date, line) {
            eprintln!("tenant {tenant}'s log line couldn't be written: {error}");
        }
    }

    fn write(&mut self, tenant: TenantId, date: String, line: &str) -> io::Result<()> {
        self.tick += 1;
        let tick = self.tick;
        let current = self.open.get(&tenant).is_some_and(|open| open.date == date);
        if !current {
            self.close(tenant);
            if self.open.len() >= self.max_open_files {
                self.evict();
            }
            let file = open_file(&self.directory.of(tenant), &date)?;
            self.open.insert(
                tenant,
                Open {
                    date,
                    file: BufWriter::new(file),
                    used: tick,
                },
            );
        }
        let open = self
            .open
            .get_mut(&tenant)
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
            .map(|(tenant, _)| *tenant);
        if let Some(tenant) = oldest {
            self.close(tenant);
        }
    }

    /// Flush and close `tenant`'s open file, if any.
    fn close(&mut self, tenant: TenantId) {
        if let Some(mut open) = self.open.remove(&tenant) {
            let _ = report(tenant, open.file.flush());
        }
    }

    /// Flush every open file, returning the first error.
    fn flush(&mut self) -> io::Result<()> {
        let mut first = None;
        for (tenant, open) in &mut self.open {
            if let Err(error) = report(*tenant, open.file.flush()) {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }
}

/// Report a failed flush on stderr, as a failed line is, and pass the result on.
fn report(tenant: TenantId, result: io::Result<()>) -> io::Result<()> {
    if let Err(error) = &result {
        eprintln!("tenant {tenant}'s log lines couldn't be written: {error}");
    }
    result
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
        "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69".parse().unwrap()
    }

    fn contents(directory: &std::path::Path) -> String {
        std::fs::read_dir(directory).map_or_default(|files| {
            files
                .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
                .collect()
        })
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
        assert!(contents(&first.directory(tenant())).contains("both"));
        assert!(contents(&second.directory(tenant())).contains("both"));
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
        assert!(contents(&sink.directory(tenant())).contains("verbose span"));
    }

    #[test]
    fn deleting_without_a_layer_fails() {
        assert!(delete_from(Vec::new(), tenant()).is_err());
    }

    fn held_writer(root: &std::path::Path) -> Writer {
        let mut writer = Writer::new(Directory::PerTenant(root.to_path_buf()), 4);
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Hold(tenant(), done));
        wait.recv().unwrap();
        writer.handle(line("held"));
        writer
    }

    fn line(text: &str) -> Message {
        Message::Line {
            tenant: tenant(),
            date: "2026-12-04".into(),
            line: format!("{text}\n"),
        }
    }

    #[test]
    fn a_flush_waits_for_held_lines() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let mut writer = held_writer(&root);
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Flush(done));
        assert!(wait.try_recv().is_err());
        writer.handle(Message::Release(tenant()));
        wait.try_recv().unwrap().unwrap();
        assert_eq!(contents(&root.join(tenant().to_string())), "held\n");
    }

    #[test]
    fn a_flush_waits_only_for_lines_held_before_it() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let mut writer = held_writer(&root);
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Flush(done));
        let other: TenantId = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a70".parse().unwrap();
        let (held, ack) = sync_channel(1);
        writer.handle(Message::Hold(other, held));
        ack.recv().unwrap();
        writer.handle(Message::Line {
            tenant: other,
            date: "2026-12-04".into(),
            line: "later\n".into(),
        });
        writer.handle(Message::Release(tenant()));
        wait.try_recv().unwrap().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_deletion_keeps_the_held_lines() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let logs = root.join(tenant().to_string());
        std::fs::create_dir_all(&logs).unwrap();
        std::fs::write(logs.join("2026-12-03.log"), "old\n").unwrap();
        std::fs::set_permissions(&logs, std::fs::Permissions::from_mode(0o555)).unwrap();
        let mut writer = held_writer(&root);
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Delete(tenant(), done));
        let failed = wait.recv().unwrap().is_err();
        let kept = writer.held[&tenant()].lines.len();
        std::fs::set_permissions(&logs, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(failed);
        assert_eq!(kept, 1);
    }

    #[test]
    fn a_deletion_drops_the_lines_held_before_it() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("logs");
        let mut writer = held_writer(&root);
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Delete(tenant(), done));
        wait.recv().unwrap().unwrap();
        writer.handle(Message::Release(tenant()));
        writer.flush().unwrap();
        assert!(!root.join(tenant().to_string()).exists());
    }

    #[test]
    fn a_held_tenant_writes_its_lines_after_the_release() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        let mut writer = Writer::new(Directory::PerTenant(root.clone()), 4);
        let line = |text: &str| Message::Line {
            tenant: tenant(),
            date: "2026-12-04".into(),
            line: format!("{text}\n"),
        };
        writer.handle(line("before"));
        let (done, wait) = sync_channel(1);
        writer.handle(Message::Hold(tenant(), done));
        wait.recv().unwrap();
        assert!(writer.open.is_empty());
        std::fs::remove_dir_all(&root).unwrap();
        writer.handle(line("held"));
        assert!(!root.exists());
        writer.handle(Message::Release(tenant()));
        writer.flush().unwrap();
        assert_eq!(contents(&root.join(tenant().to_string())), "held\n");
    }

    #[test]
    fn days_map_to_gregorian_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(20_791), (2026, 12, 4));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }
}
