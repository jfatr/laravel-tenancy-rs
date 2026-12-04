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
//! flushed whenever its queue is empty. Add [`PipelineStep::DeleteLogs`] to the `deleted`
//! pipeline to remove a tenant's log files with the tenant.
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

/// The target of the [`span`] this module creates.
pub const SPAN_TARGET: &str = "laravel_tenancy";
/// The name of the [`span`] this module creates.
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
    /// provider's `Registrar::logging`. It starts the writer thread, which stops once the layer
    /// is dropped.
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
        let sink = Arc::new(Sink { sender });
        sinks().push(Arc::downgrade(&sink));
        // The tenant span is seen whatever the level, so lines outside the application still find it.
        let filter = self.level.or(filter_fn(is_tenant_span));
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

/// Wait until every line logged so far is in its tenant's file.
pub fn flush() {
    for sink in live_sinks() {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Flush(done)).is_ok() {
            let _ = wait.recv();
        }
    }
}

/// Close `tenant`'s open log files, so that deleting its directory doesn't leave a handle
/// writing to a deleted file.
pub fn close(tenant: TenantId) {
    for sink in live_sinks() {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Close(tenant, done)).is_ok() {
            let _ = wait.recv();
        }
    }
}

/// Delete `tenant`'s log files (`PipelineStep::DeleteLogs`). Lines the tenant logs afterwards
/// start new files.
///
/// # Errors
/// Returns filesystem errors other than a missing directory.
pub fn delete_tenant_logs(tenant: TenantId) -> io::Result<()> {
    for sink in live_sinks() {
        let (done, wait) = sync_channel(1);
        if sink.sender.send(Message::Delete(tenant, done)).is_ok()
            && let Ok(result) = wait.recv()
        {
            result?;
        }
    }
    Ok(())
}

/// The tenant of the current context, which must exist; `None` in the central context.
fn context_tenant() -> Option<TenantId> {
    context::get(crate::tenancy::LOGGED_TENANT_ID)
}

fn is_tenant_span(metadata: &Metadata<'_>) -> bool {
    metadata.is_span() && metadata.name() == SPAN_NAME && metadata.target() == SPAN_TARGET
}

struct Sink {
    sender: SyncSender<Message>,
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
    Flush(SyncSender<()>),
    Close(TenantId, SyncSender<()>),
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
            span.extensions_mut().insert(SpanTenant(tenant));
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

/// The writer thread's state: the open files, by tenant.
struct Writer {
    directory: Directory,
    max_open_files: usize,
    open: HashMap<TenantId, Open>,
    tick: u64,
}

impl Writer {
    fn new(directory: Directory, max_open_files: usize) -> Self {
        Self {
            directory,
            max_open_files,
            open: HashMap::new(),
            tick: 0,
        }
    }

    fn run(mut self, receiver: &Receiver<Message>) {
        while let Ok(message) = receiver.recv() {
            self.handle(message);
            while let Ok(message) = receiver.try_recv() {
                self.handle(message);
            }
            self.flush();
        }
        self.flush();
    }

    fn handle(&mut self, message: Message) {
        match message {
            Message::Line { tenant, date, line } => {
                // A logger can't report its own failures through `tracing`, and stderr is all
                // that's left; a failed line is dropped rather than retried.
                if let Err(error) = self.write(tenant, date, &line) {
                    eprintln!("tenant {tenant}'s log line couldn't be written: {error}");
                }
            }
            Message::Flush(done) => {
                self.flush();
                let _ = done.send(());
            }
            Message::Close(tenant, done) => {
                if let Some(mut open) = self.open.remove(&tenant) {
                    let _ = open.file.flush();
                }
                let _ = done.send(());
            }
            Message::Delete(tenant, done) => {
                self.open.remove(&tenant);
                let result = match std::fs::remove_dir_all(self.directory.of(tenant)) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
                    _ => Ok(()),
                };
                let _ = done.send(result);
            }
        }
    }

    fn write(&mut self, tenant: TenantId, date: String, line: &str) -> io::Result<()> {
        self.tick += 1;
        let tick = self.tick;
        let current = self.open.get(&tenant).is_some_and(|open| open.date == date);
        if !current {
            if let Some(mut stale) = self.open.remove(&tenant) {
                let _ = stale.file.flush();
            }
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
        if let Some(mut open) = oldest.and_then(|tenant| self.open.remove(&tenant)) {
            let _ = open.file.flush();
        }
    }

    fn flush(&mut self) {
        for open in self.open.values_mut() {
            let _ = open.file.flush();
        }
    }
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
    use super::civil_from_days;

    #[test]
    fn days_map_to_gregorian_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(20_791), (2026, 12, 4));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }
}
