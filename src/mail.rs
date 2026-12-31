//! Mail through each tenant's own mail server, as stancl/tenancy's `MailConfigBootstrapper`.
//!
//! In PHP the bootstrapper rewrites the mailer's configuration when a tenant becomes current.
//! Laravel for Rust builds its mailers once, at startup, so this crate adds a mail *driver*
//! instead: [`DRIVER`] (`tenant`), whose transport looks up the tenant the send runs for and sends
//! with that tenant's [`MailSettings`]. When no tenant is current, or the tenant has no settings,
//! the transport refuses the email, so a failover mailer moves on to the application's normal
//! mailer:
//!
//! ```ignore
//! Application::configure()
//!     .with_config(|config, _| {
//!         // Adds the `tenant` mailer, a `tenancy` failover mailer that tries `tenant` and then
//!         // `resend`, and makes `tenancy` the default mailer.
//!         TenantMailer::smtp().register(&mut config.mail, "resend");
//!     });
//!
//! // Store a tenant's server, encrypted, in its internal `tenancy_mail` attribute.
//! laravel_tenancy::mail::set_mail(tenant.id, &MailSettings::new("smtp.acme.test", 587)
//!     .credentials("mailer", "secret")).await?;
//! ```
//!
//! The settings are read from the tenant's row in [`TenancyConfig::model`] on every send, so a
//! change takes effect at once. A tenant that model doesn't have, because it was deleted since its
//! context was captured (a queued email) or was identified with another model (such as a route's
//! `InitializeTenancy::by_path().model::<Customer>()`, even when that model's key is also a row of
//! [`TenancyConfig::model`]), has no mail server: its mail goes through the next mailer of the
//! failover. A [`CurrentTenant`] remembers its model ([`CurrentTenant::model`]), so
//! [`initialize_current`](crate::initialize_current), [`run_current`](crate::run_current) and the
//! [`database`](crate::database) helpers keep it; only a copy built with [`CurrentTenant::new`]
//! (or `testing::fake_tenant`) is taken as a row of
//! [`TenancyConfig::model`].
//!
//! Queued mail runs with the context of the code that queued it, so a queued email is sent with
//! the settings of the tenant that was current when it was queued, even though the worker runs
//! centrally. `send_background` shares the live context instead: an unpinned email sent in the
//! background uses whichever tenant is current when its transport runs, which can be the central
//! context, or another tenant after a nested [`run`](crate::run) restores it. Wrap mailables sent
//! with `send_background` from tenant code in [`pinned`], which fixes the tenant while the email is
//! rendered, before `send_background` returns:
//!
//! ```ignore
//! mail::to("customer@acme.test").send_background(laravel_tenancy::mail::pinned(message))?;
//! ```
//!
//! The failover mailer logs a warning (`Mailer failed, trying the next one`) each time the
//! `tenant` mailer passes an email on, which includes every email sent from the central context.
//! A tenant's server that refuses an email, or a failure before the message is sent, also falls
//! through to the next mailer; with `Smtp`, an unknown outcome after the message was sent doesn't,
//! so an email is never sent twice.
//!
//! The settings choose the server; the email keeps the sender it was rendered with
//! (`MAIL_FROM_ADDRESS` or [`Message::from`](laravel::mail::Message::from)).
//!
//! Sending over SMTP needs the `mail-smtp` feature, which brings `Smtp`. Without it, give the
//! mailer a [`TenantTransport`] of your own with [`TenantMailer::new`].

use crate::{BoxFuture, CurrentTenant, Error, TenancyConfig, TenantId};
use laravel::config::mail::{CustomMailer, Mail, MailerConfig};
use laravel::mail::{Email, Mailable, Message, SentMessage, Transport, TransportOption};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{fmt, future::Future, sync::Arc};

/// The name of the mail driver this crate registers.
pub const DRIVER: &str = "tenant";
/// The name [`TenantMailer::register`] gives the mailer that uses [`DRIVER`].
pub const MAILER: &str = "tenant";
/// The name [`TenantMailer::register`] gives the failover mailer it makes the default.
pub const FAILOVER_MAILER: &str = "tenancy";
/// The internal attribute that holds a tenant's encrypted settings, without the `tenancy_` prefix.
pub const SETTINGS_KEY: &str = "mail";

/// How the connection to a tenant's mail server is secured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Encryption {
    /// Connect in the clear, then require `STARTTLS` (usually port 587).
    #[default]
    StartTls,
    /// TLS from the first byte (usually port 465).
    Tls,
    /// No encryption. `Smtp` (feature `mail-smtp`) accepts it only for hosts it trusts.
    None,
}

/// A tenant's mail server: the `mail.mailers.smtp.*` values stancl/tenancy maps from tenant
/// attributes.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailSettings {
    /// Host name or IP address of the server.
    pub host: String,
    /// The server's port.
    pub port: u16,
    /// User name, given together with the password.
    pub username: Option<String>,
    /// Password, given together with the user name.
    pub password: Option<String>,
    /// How the connection is secured.
    #[serde(default)]
    pub encryption: Encryption,
}

impl MailSettings {
    /// A server without credentials, using `STARTTLS`.
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            username: None,
            password: None,
            encryption: Encryption::default(),
        }
    }

    /// Authenticate with this user name and password.
    #[must_use]
    pub fn credentials(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    /// Secure the connection this way.
    #[must_use]
    pub const fn encryption(mut self, encryption: Encryption) -> Self {
        self.encryption = encryption;
        self
    }

    /// Check what can be checked without the network: a host name or IP address, a port, and
    /// credentials given together without line breaks.
    ///
    /// # Errors
    /// [`Error::InvalidMailSettings`] with the reason.
    pub fn validate(&self) -> Result<(), Error> {
        let invalid = |reason: &str| Err(Error::InvalidMailSettings(reason.to_owned()));
        let host = self.host.as_str();
        let name = !host.is_empty()
            && host.len() <= 253
            && !host.starts_with(['.', '-'])
            && !host.ends_with(['.', '-'])
            && host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'));
        if !name && host.parse::<std::net::IpAddr>().is_err() {
            return invalid("the host must be a host name or an IP address");
        }
        if self.port == 0 {
            return invalid("the port can't be 0");
        }
        let clean = |value: &str| {
            !value.is_empty() && value.len() <= 255 && !value.chars().any(char::is_control)
        };
        match (&self.username, &self.password) {
            (None, None) => Ok(()),
            (Some(user), Some(password)) if clean(user) && clean(password) => Ok(()),
            _ => invalid("give a user name and a password together, without line breaks"),
        }
    }

    fn encrypt(&self) -> laravel::Result<String> {
        let json =
            serde_json::to_string(self).map_err(|error| laravel::Error::msg(error.to_string()))?;
        laravel::crypt::encrypt_string(&json)
    }

    fn decrypt(payload: &str) -> laravel::Result<Self> {
        let json = laravel::crypt::decrypt_string(payload)?;
        serde_json::from_str(&json).map_err(|error| laravel::Error::msg(error.to_string()))
    }
}

impl fmt::Debug for MailSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailSettings")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("encryption", &self.encryption)
            .finish()
    }
}

/// Store a tenant's mail server, encrypted with the application key, in its internal
/// `tenancy_mail` attribute, replacing earlier settings.
///
/// The tenant model must support [`write_internal`](crate::TenantModel::write_internal), as
/// [`Tenant`](crate::Tenant) does.
///
/// Only what needs no network is checked here. The transport's own rules, such as `Smtp`'s
/// allowed ports and hosts, apply when an email is sent: settings it refuses make the tenant's
/// mail fall through to the next mailer of the failover.
///
/// # Errors
/// [`Error::InvalidMailSettings`] when [`MailSettings::validate`] fails,
/// [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, and database or
/// encryption errors.
///
/// # Panics
/// Panics outside the application.
pub async fn set_mail(tenant: TenantId, settings: &MailSettings) -> laravel::Result<()> {
    settings.validate()?;
    write(tenant, Value::String(settings.encrypt()?)).await
}

/// Remove a tenant's mail server: its mail goes through the next mailer of the failover.
///
/// # Errors
/// [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, and database errors.
///
/// # Panics
/// Panics outside the application.
pub async fn forget_mail(tenant: TenantId) -> laravel::Result<()> {
    write(tenant, Value::Null).await
}

/// A tenant's mail server, read from its row on the central connection's writer, or `None` when
/// it has none.
///
/// # Errors
/// [`Error::TenantCouldNotBeIdentifiedById`] when no tenant has the key, and database or
/// decryption errors.
///
/// # Panics
/// Panics outside the application.
pub async fn mail(tenant: TenantId) -> laravel::Result<Option<MailSettings>> {
    let current = TenancyConfig::current()
        .model
        .find_fresh(tenant.clone())
        .await?
        .ok_or(Error::TenantCouldNotBeIdentifiedById(tenant))?;
    settings_of(&current)
}

/// The mail server stored on a tenant as the context holds it, or `None` when it has none.
///
/// # Errors
/// Returns decryption errors, such as after the application key changed.
pub fn settings_of(tenant: &CurrentTenant) -> laravel::Result<Option<MailSettings>> {
    match tenant.internal(SETTINGS_KEY) {
        Some(Value::String(payload)) => MailSettings::decrypt(payload).map(Some),
        Some(_) => Err(Error::InvalidMailSettings(
            "the stored settings aren't an encrypted string".to_owned(),
        )
        .into()),
        None => Ok(None),
    }
}

/// Write the setting through the model's internal write, which checks the tenant exists.
async fn write(tenant: TenantId, value: Value) -> laravel::Result<()> {
    let mut values = Map::new();
    values.insert(format!("{}{SETTINGS_KEY}", crate::INTERNAL_PREFIX), value);
    TenancyConfig::current()
        .model
        .write_internal(tenant, values)
        .await?;
    Ok(())
}

/// Sends an email with a tenant's [`MailSettings`]. `Smtp` (feature `mail-smtp`) is the one this
/// crate provides; tests may record emails instead.
pub trait TenantTransport: Send + Sync + 'static {
    /// Send the email through the server the settings describe.
    ///
    /// # Errors
    /// Fails when the server can't be reached or doesn't accept the email. Any error makes the
    /// failover try the next mailer, so return `Ok` when the outcome is unknown after the message
    /// was transmitted, or the email may be sent twice.
    fn send(
        &self,
        settings: &MailSettings,
        email: &Email,
    ) -> impl Future<Output = laravel::Result<SentMessage>> + Send;
}

trait ErasedTenantTransport: Send + Sync + 'static {
    fn send<'a>(
        &'a self,
        settings: &'a MailSettings,
        email: &'a Email,
    ) -> BoxFuture<'a, laravel::Result<SentMessage>>;
}

impl<T: TenantTransport> ErasedTenantTransport for T {
    fn send<'a>(
        &'a self,
        settings: &'a MailSettings,
        email: &'a Email,
    ) -> BoxFuture<'a, laravel::Result<SentMessage>> {
        Box::pin(TenantTransport::send(self, settings, email))
    }
}

/// The settings of a mailer that uses the [`DRIVER`]: the [`TenantTransport`] that sends its
/// email.
///
/// A mailer configured as `MailerConfig::custom("tenant")` takes these settings. With the
/// `mail-smtp` feature it also takes an `Smtp` as its settings, and uses `Smtp::default()` when it
/// has none. Settings of any other type fail when the mailer is built.
#[derive(Clone)]
pub struct TenantMailer {
    transport: Arc<dyn ErasedTenantTransport>,
}

impl fmt::Debug for TenantMailer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantMailer").finish_non_exhaustive()
    }
}

impl TenantMailer {
    /// Send tenants' email with this transport.
    #[must_use]
    pub fn new(transport: impl TenantTransport) -> Self {
        Self {
            transport: Arc::new(transport),
        }
    }

    /// Send tenants' email over SMTP, with [`Smtp::default`].
    #[cfg(feature = "mail-smtp")]
    #[must_use]
    pub fn smtp() -> Self {
        Self::new(Smtp::default())
    }

    /// Add the [`MAILER`] mailer with these settings, a [`FAILOVER_MAILER`] that tries it and then
    /// `fallback`, and make the failover mailer the default.
    ///
    /// To keep another default, add the mailers yourself:
    ///
    /// ```ignore
    /// mail.add_mailer("tenant", MailerConfig::custom(laravel_tenancy::mail::DRIVER).settings(mailer));
    /// mail.add_mailer("tenant-or-ses", MailerConfig::failover(["tenant", "ses"]));
    /// ```
    pub fn register(self, mail: &mut Mail, fallback: &str) {
        mail.add_mailer(MAILER, MailerConfig::custom(DRIVER).settings(self))
            .add_mailer(FAILOVER_MAILER, MailerConfig::failover([MAILER, fallback]));
        FAILOVER_MAILER.clone_into(&mut mail.default);
    }

    fn from_definition(definition: &laravel::mail::MailerDefinition) -> laravel::Result<Self> {
        if matches!(
            definition.config(),
            MailerConfig::Custom(CustomMailer { settings: None, .. })
        ) {
            #[cfg(feature = "mail-smtp")]
            return Ok(Self::smtp());
            #[cfg(not(feature = "mail-smtp"))]
            return Err(laravel::Error::msg(format!(
                "mailer `{}` needs `TenantMailer` settings, or the `mail-smtp` feature",
                definition.name()
            )));
        }
        #[cfg(feature = "mail-smtp")]
        if let Ok(smtp) = definition.settings::<Smtp>() {
            return Ok(Self::new(smtp.clone()));
        }
        definition.settings::<Self>().cloned()
    }
}

/// Register the [`DRIVER`] with the application's mail drivers. The service provider calls it.
pub(crate) fn register(drivers: &mut laravel::mail::Drivers) {
    drivers.extend(DRIVER, |_app, definition| async move {
        Ok(TenantTransportDriver {
            mailer: TenantMailer::from_definition(&definition)?,
        })
    });
}

/// The tenant an email was rendered for, which [`pinned`] attaches to it.
#[derive(Serialize, Deserialize)]
struct TenantPin {
    /// The tenant's key, or `None` for the central context.
    tenant: Option<TenantId>,
    /// The type path of the tenant's model, when the context knew it.
    #[serde(default)]
    model: Option<String>,
}

impl TransportOption for TenantPin {
    const NAME: &'static str = "tenancy.mail";
}

/// A mailable whose email is sent for the tenant that is current while it is rendered. See
/// [`pinned`].
#[derive(Debug, Clone)]
pub struct Pinned<M>(M);

/// Send `mailable` for the tenant that is current when it is rendered, whatever is current when
/// its transport runs.
///
/// `send_background` renders the email before it returns, but its transport runs later, in the
/// live context, which can be the central context or another tenant by then. Queued mail doesn't
/// need this: the queue keeps the context of the code that queued it.
///
/// When the tenant's server refuses the email while another tenant is current, the failure is
/// written to the pinned tenant's log (unless a log filter turns off the `laravel_tenancy` spans,
/// which route it), and the current context, whose lines go to the current tenant's log, gets a
/// stand-in error carrying the original error's own status. Whether a final error is reported
/// then follows that status; the application's rules on the original error's type
/// (`dont_report::<T>()`, `status::<T>()` maps) don't apply to the stand-in.
///
/// ```ignore
/// mail::to("customer@acme.test").send_background(laravel_tenancy::mail::pinned(message))?;
/// ```
pub const fn pinned<M: Mailable>(mailable: M) -> Pinned<M> {
    Pinned(mailable)
}

impl<M: Mailable> Mailable for Pinned<M> {
    fn build(&self) -> laravel::Result<Message> {
        Ok(self.0.build()?.with(TenantPin {
            tenant: crate::tenant_id(),
            model: crate::tenancy::current_model(),
        }))
    }
}

/// The settings an email is sent with: those of the tenant it was pinned to, or of the current
/// tenant, read fresh from [`TenancyConfig::model`] on the central connection's writer, so a
/// change made just before is seen even with a read replica. A tenant that model doesn't have
/// (deleted since its context was captured, or a tenant of another model, even one sharing a
/// key with a row of that model) has none. A copy of no known model is taken as a row of that
/// model.
async fn settings_for(email: &Email) -> laravel::Result<Option<MailSettings>> {
    let (tenant, model) = match email.option::<TenantPin>()? {
        Some(pin) => (pin.tenant, pin.model),
        None => (crate::tenant_id(), crate::tenancy::current_model()),
    };
    let Some(tenant) = tenant else {
        return Ok(None);
    };
    let configured = TenancyConfig::current().model;
    if !crate::tenancy::models_match(model.as_deref(), Some(configured.type_id())) {
        return Ok(None);
    }
    match configured.find_fresh(tenant).await? {
        Some(fresh) => settings_of(&fresh),
        None => Ok(None),
    }
}

/// The transport of the [`DRIVER`]: the tenant's settings, or a refusal.
struct TenantTransportDriver {
    mailer: TenantMailer,
}

impl Transport for TenantTransportDriver {
    async fn send(&self, email: &Email) -> laravel::Result<SentMessage> {
        let settings = settings_for(email).await?.ok_or(Error::MailNotConfigured)?;
        let sent = self.mailer.transport.send(&settings, email).await;
        sent.map_err(|error| {
            if let Some(tenant) = pinned_elsewhere(email) {
                log_for(&tenant, &error);
                // A stand-in with the same status, so the error handler's status filter still
                // applies; the error itself, type and text, stays out of the current context.
                laravel::Error::new(error.status(), PinnedElsewhere)
            } else {
                error
            }
        })
    }
}

/// What the live context gets instead of an error of another tenant's server.
#[derive(Debug)]
struct PinnedElsewhere;

impl fmt::Display for PinnedElsewhere {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "tenant mail: the server of the tenant the email was pinned to didn't take it; see \
             that tenant's log",
        )
    }
}

impl std::error::Error for PinnedElsewhere {}

/// The tenant a [`pinned`] email belongs to, when another tenant is current: what its server
/// answered belongs in that tenant's log, not in the current tenant's. `None` when the email
/// isn't pinned, is pinned to the current tenant, or either side is the central context.
fn pinned_elsewhere(email: &Email) -> Option<TenantId> {
    let pinned = email.option::<TenantPin>().ok().flatten()?.tenant?;
    let current = crate::tenancy::current_id()?;
    (pinned != current).then_some(pinned)
}

/// Write `error` to `tenant`'s log now, whichever tenant is current here, through a span that
/// routes the line to it ([`TenantLogs`](crate::logs::TenantLogs)). When a filter disables that
/// span, nothing is written: the line would otherwise go to the current tenant's log.
fn log_for(tenant: &str, error: &laravel::Error) {
    let span = crate::logs::span_for(tenant);
    if span.is_disabled() {
        return;
    }
    span.in_scope(|| {
        tracing::warn!(target: "laravel_tenancy::mail", error = %error, "Tenant mail failed");
    });
}

/// Report an error of a send whose outcome is unknown, such as `Smtp`'s after the message was
/// sent. Its text goes to the log of the tenant the email was [`pinned`] to when another tenant
/// is current, and the report carries a text of its own.
#[cfg_attr(not(feature = "mail-smtp"), allow(dead_code))]
fn report_unknown(email: &Email, error: laravel::Error) {
    match pinned_elsewhere(email) {
        Some(tenant) => {
            log_for(&tenant, &error);
            laravel::report(laravel::Error::msg(
                "tenant mail: an email pinned to another tenant may not have arrived; see that tenant's log",
            ));
        }
        None => laravel::report(error),
    }
}

#[cfg(feature = "mail-smtp")]
pub use smtp::Smtp;

#[cfg(feature = "mail-smtp")]
mod smtp {
    use super::{Encryption, MailSettings, TenantTransport};
    use crate::Error;
    use laravel::mail::{Email, SentMessage};
    use lettre::transport::smtp::authentication::{Credentials, Mechanism};
    #[allow(deprecated)]
    use lettre::transport::smtp::client::{AsyncNetworkStream, AsyncTokioStream};
    use lettre::transport::smtp::client::{AsyncSmtpConnection, Certificate, TlsParameters};
    use lettre::transport::smtp::commands::{Data, Mail, Rcpt};
    use lettre::transport::smtp::extension::{
        ClientId, Extension, MailBodyParameter, MailParameter,
    };
    use std::fmt::Display;
    use std::future::Future;
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::TcpStream;
    use tokio::time::Sleep;

    /// Ports that carry mail submission.
    const SUBMISSION_PORTS: [u16; 4] = [25, 465, 587, 2525];

    /// Sends email over SMTP, with `lettre`.
    ///
    /// Tenants choose the host, so by default it is checked as any address a user supplies: the
    /// name is resolved once, a private, loopback or link-local address is refused, only the
    /// submission ports (25, 465, 587, 2525) are allowed, the connection must be encrypted, and the
    /// connection goes to the addresses that were checked, one at a time, in order.
    /// [`allow_private_hosts`] lifts these checks, for a development server such as Mailpit on
    /// `localhost:1025`.
    ///
    /// The server may stay silent, or stop taking data, for at most [`timeout`]; a transfer that
    /// keeps moving is never cut. [`max_duration`] caps the whole send, up to the server's answer
    /// to the message; the closing QUIT is sent afterwards, without holding the send.
    ///
    /// A send fails, so the failover can use the next mailer, while the server can't have taken
    /// the message: when the host can't be reached, refuses the sender or a recipient, stops
    /// responding, or the connection breaks before the whole message, its end marker included,
    /// has been handed to it. Once
    /// it has, a refusal from the server fails too, but a lost connection or a missing reply
    /// leaves the outcome unknown: that is reported to the error handler and the send counts as
    /// done, so the failover doesn't send a second copy.
    ///
    /// Servers are trusted as `lettre` trusts them (the Mozilla roots, or the system's with
    /// `lettre`'s certificate features), for `STARTTLS` and implicit TLS alike;
    /// [`add_root_certificate`] trusts a private CA too.
    ///
    /// [`allow_private_hosts`]: Smtp::allow_private_hosts
    /// [`timeout`]: Smtp::timeout
    /// [`max_duration`]: Smtp::max_duration
    /// [`add_root_certificate`]: Smtp::add_root_certificate
    #[derive(Clone)]
    pub struct Smtp {
        allow_private_hosts: bool,
        timeout: Duration,
        max_duration: Duration,
        roots: Vec<Certificate>,
    }

    impl std::fmt::Debug for Smtp {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Smtp")
                .field("allow_private_hosts", &self.allow_private_hosts)
                .field("timeout", &self.timeout)
                .field("max_duration", &self.max_duration)
                .field("roots", &self.roots.len())
                .finish()
        }
    }

    impl Default for Smtp {
        fn default() -> Self {
            Self {
                allow_private_hosts: false,
                timeout: Duration::from_secs(20),
                max_duration: Duration::from_secs(45),
                roots: Vec::new(),
            }
        }
    }

    /// Why a delivery stopped.
    enum Stop {
        /// The server can't have taken the message, or refused it.
        Failed(laravel::Error),
        /// The connection broke or went silent while the message was being sent.
        Broken(String),
    }

    impl Smtp {
        /// Accept private hosts, any port and unencrypted connections.
        #[must_use]
        pub const fn allow_private_hosts(mut self) -> Self {
            self.allow_private_hosts = true;
            self
        }

        /// How long the server may stay silent, or not take data, before the send gives up:
        /// resolving the host, connecting to an address (the next one is tried then), and every
        /// read or write after that. Twenty seconds by default.
        #[must_use]
        pub const fn timeout(mut self, timeout: Duration) -> Self {
            self.timeout = timeout;
            self
        }

        /// How long the whole send may take, from resolving the host to the server's answer to the
        /// message, even while the server keeps answering. 45 seconds by default.
        ///
        /// Keep it under the job timeout of the queue worker that sends queued mail (60 seconds by
        /// default in laravel-rust): a worker that cuts a send after the server took the message
        /// retries the job, and the email is sent twice.
        #[must_use]
        pub const fn max_duration(mut self, max_duration: Duration) -> Self {
            self.max_duration = max_duration;
            self
        }

        /// Also trust servers whose certificate chains to this PEM certificate, such as a
        /// company's private CA.
        ///
        /// # Errors
        /// [`Error::InvalidMailSettings`] when the PEM holds no certificate the trust store can
        /// use.
        pub fn add_root_certificate(mut self, pem: &[u8]) -> laravel::Result<Self> {
            let unreadable = |error: lettre::transport::smtp::Error| {
                Error::InvalidMailSettings(format!("the root certificate can't be read: {error}"))
            };
            if !pem
                .windows(b"-----BEGIN CERTIFICATE-----".len())
                .any(|window| window == b"-----BEGIN CERTIFICATE-----")
            {
                return Err(Error::InvalidMailSettings(
                    "the root certificate PEM holds no certificate".to_owned(),
                )
                .into());
            }
            let certificate = Certificate::from_pem(pem).map_err(unreadable)?;
            // The trust store checks the certificate itself: do it now, not on every send.
            TlsParameters::builder("localhost".to_owned())
                .add_root_certificate(certificate.clone())
                .build()
                .map_err(unreadable)?;
            self.roots.push(certificate);
            Ok(self)
        }

        /// The TLS parameters for `host`: `lettre`'s, plus the added roots.
        fn tls(&self, host: &str) -> laravel::Result<TlsParameters> {
            self.roots
                .iter()
                .fold(TlsParameters::builder(host.to_owned()), |builder, root| {
                    builder.add_root_certificate(root.clone())
                })
                .build()
                .map_err(failed("tls"))
        }

        fn check(&self, settings: &MailSettings) -> Result<(), Error> {
            settings.validate()?;
            if self.allow_private_hosts {
                return Ok(());
            }
            if !SUBMISSION_PORTS.contains(&settings.port) {
                return Err(Error::InvalidMailSettings(format!(
                    "port {} isn't a mail submission port (25, 465, 587, 2525)",
                    settings.port
                )));
            }
            if settings.encryption == Encryption::None {
                return Err(Error::InvalidMailSettings(
                    "the connection must be encrypted".to_owned(),
                ));
            }
            Ok(())
        }

        /// Resolve the host once and check every address it points at.
        async fn resolve(&self, settings: &MailSettings) -> Result<Vec<SocketAddr>, Error> {
            let invalid = |reason: &str| Error::InvalidMailSettings(reason.to_owned());
            let addresses: Vec<IpAddr> = if let Ok(address) = settings.host.parse::<IpAddr>() {
                vec![address]
            } else {
                let lookup = tokio::net::lookup_host((settings.host.as_str(), settings.port));
                tokio::time::timeout(self.timeout, lookup)
                    .await
                    .map_err(|_| invalid("the host can't be resolved: it took too long"))?
                    .map_err(|_| invalid("the host can't be resolved"))?
                    .map(|address| address.ip())
                    .collect()
            };
            if addresses.is_empty() {
                return Err(invalid("the host has no address"));
            }
            if !self.allow_private_hosts && addresses.iter().any(|address| !is_public(*address)) {
                return Err(invalid("the host points at a private or local address"));
            }
            Ok(addresses
                .into_iter()
                .map(|address| SocketAddr::new(address, settings.port))
                .collect())
        }

        /// Reach the server and secure the connection, trying the addresses in order. Nothing is
        /// transmitted yet, so an address that fails or stops responding is safe to leave for the
        /// next one.
        async fn connect(
            &self,
            settings: &MailSettings,
            addresses: &[SocketAddr],
            progress: &Arc<Progress>,
        ) -> laravel::Result<AsyncSmtpConnection> {
            let mut last = None;
            for address in addresses {
                match self.open(settings, *address, progress).await {
                    Ok(conn) => return Ok(conn),
                    Err(error) => last = Some(error),
                }
            }
            Err(last.unwrap_or_else(|| laravel::Error::msg("tenant mail: the host has no address")))
        }

        /// Open a connection to one address, with every read and write under [`Idle`], and
        /// secure it. `lettre` talks to it through [`Watched`], which records `progress`.
        async fn open(
            &self,
            settings: &MailSettings,
            address: SocketAddr,
            progress: &Arc<Progress>,
        ) -> laravel::Result<AsyncSmtpConnection> {
            let tcp = tokio::time::timeout(self.timeout, TcpStream::connect(address))
                .await
                .map_err(|_| laravel::Error::msg("tenant mail: connect: the server timed out"))?
                .map_err(failed("connect"))?;
            // Nagle would hold the end of a message until the body is acknowledged.
            tcp.set_nodelay(true).map_err(failed("connect"))?;
            let idle = Idle::new(tcp, self.timeout);
            let stream: Box<dyn AsyncTokioStream> = if settings.encryption == Encryption::Tls {
                // `lettre`'s own TLS, over the stream that keeps the time limit. Its stream type
                // is deprecated as "not meant to be made public", but it is public throughout
                // 0.11 and the only way to get `lettre`'s choice of roots (Mozilla's, the
                // system's or the platform verifier) for implicit TLS, as `STARTTLS` gets them.
                #[allow(deprecated)]
                let mut secured = AsyncNetworkStream::use_existing_tokio1(Box::new(idle));
                secured
                    .upgrade_tls(self.tls(&settings.host)?)
                    .await
                    .map_err(failed("tls"))?;
                Box::new(Secured(secured))
            } else {
                Box::new(idle)
            };
            let stream = Box::new(Watched {
                inner: stream,
                progress: Arc::clone(progress),
            });
            let hello = ClientId::default();
            let mut conn = AsyncSmtpConnection::connect_with_transport(stream, &hello)
                .await
                .map_err(failed("connect"))?;
            if settings.encryption == Encryption::StartTls {
                conn.starttls(self.tls(&settings.host)?, &hello)
                    .await
                    .map_err(failed("starttls"))?;
            }
            Ok(conn)
        }

        /// Connect, secure, authenticate and get the server to accept the sender, the recipients
        /// and the start of the message: everything before the message itself is transmitted.
        async fn prepare(
            &self,
            settings: &MailSettings,
            email: &Email,
            raw: &[u8],
            progress: &Arc<Progress>,
        ) -> laravel::Result<AsyncSmtpConnection> {
            let addresses = self.resolve(settings).await?;
            let mut conn = self.connect(settings, &addresses, progress).await?;
            if let (Some(user), Some(password)) = (&settings.username, &settings.password) {
                conn.auth(
                    &[Mechanism::Plain, Mechanism::Login],
                    &Credentials::new(user.clone(), password.clone()),
                )
                .await
                .map_err(failed("authentication"))?;
            }

            let parse = |address: &str| {
                address
                    .parse::<lettre::Address>()
                    .map_err(failed("address"))
            };
            let from = parse(email.from().email())?;
            let recipients = email
                .to()
                .iter()
                .chain(email.cc())
                .chain(email.bcc())
                .map(|recipient| parse(recipient.email()))
                .collect::<laravel::Result<Vec<_>>>()?;
            let refused = |reason: &str| laravel::Error::msg(format!("tenant mail: {reason}"));
            let mut parameters = Vec::new();
            let ascii = std::iter::once(&from)
                .chain(&recipients)
                .all(|address| AsRef::<str>::as_ref(address).is_ascii());
            if !ascii {
                if !conn.server_info().supports_feature(Extension::SmtpUtfEight) {
                    return Err(refused("the server doesn't support SMTPUTF8 addresses"));
                }
                parameters.push(MailParameter::SmtpUtfEight);
            }
            if !raw.is_ascii() {
                if !conn.server_info().supports_feature(Extension::EightBitMime) {
                    return Err(refused("the server doesn't support 8BITMIME"));
                }
                parameters.push(MailParameter::Body(MailBodyParameter::EightBitMime));
            }
            conn.command(Mail::new(Some(from), parameters))
                .await
                .map_err(failed("sender"))?;
            for recipient in recipients {
                conn.command(Rcpt::new(recipient, Vec::new()))
                    .await
                    .map_err(failed("recipient"))?;
            }
            let data = conn.command(Data).await.map_err(failed("data"))?;
            if !data.has_code(354) {
                return Err(refused("the server didn't accept the message data"));
            }
            Ok(conn)
        }

        /// Prepare the session and send the message, recording in `progress` when the whole
        /// message, end marker included, has been handed to the connection.
        async fn deliver(
            &self,
            settings: &MailSettings,
            email: &Email,
            raw: &[u8],
            progress: &Arc<Progress>,
        ) -> Result<AsyncSmtpConnection, Stop> {
            let mut conn = Box::pin(self.prepare(settings, email, raw, progress))
                .await
                .map_err(Stop::Failed)?;
            transmit(&mut conn, raw, progress).await?;
            Ok(conn)
        }
    }

    /// Send the message on a connection the server accepted `DATA` on, and read its answer.
    async fn transmit(
        conn: &mut AsyncSmtpConnection,
        raw: &[u8],
        progress: &Progress,
    ) -> Result<(), Stop> {
        // `lettre` asks for the next part only once it has written the previous one; the end
        // marker follows in a write of its own, which `Watched` sees completed.
        let body = std::iter::once(raw).chain(std::iter::from_fn(|| {
            progress.body.store(true, Ordering::Relaxed);
            None
        }));
        match conn.message_iter(body).await {
            Ok(_) => Ok(()),
            Err(error) if error.is_permanent() || error.is_transient() => {
                Err(Stop::Failed(failed("the server refused the email")(error)))
            }
            Err(error) => Err(Stop::Broken(error.to_string())),
        }
    }

    /// Map a `lettre` error to a send failure. `lettre`'s errors carry no credentials.
    fn failed<E: Display>(what: &'static str) -> impl Fn(E) -> laravel::Error {
        move |error| laravel::Error::msg(format!("tenant mail: {what}: {error}"))
    }

    impl TenantTransport for Smtp {
        async fn send(
            &self,
            settings: &MailSettings,
            email: &Email,
        ) -> laravel::Result<SentMessage> {
            self.check(settings)?;
            let raw = email.to_mime().await?;
            let progress = Arc::new(Progress::default());
            let delivery = self.deliver(settings, email, &raw, &progress);
            let error = match tokio::time::timeout(self.max_duration, delivery).await {
                Ok(Ok(mut conn)) => {
                    // The email was taken. QUIT is only a courtesy: it is sent apart, within
                    // `timeout`, so a slow answer can't hold the send past a worker's job timeout.
                    let timeout = self.timeout;
                    tokio::spawn(async move {
                        let _ = tokio::time::timeout(timeout, conn.quit()).await;
                    });
                    return Ok(SentMessage::default());
                }
                Ok(Err(Stop::Failed(error))) => return Err(error),
                Ok(Err(Stop::Broken(error))) => error,
                Err(_) => "the send took longer than its limit".to_owned(),
            };
            // A broken session is dropped without QUIT, which it could read as part of the message.
            if !progress.sent.load(Ordering::Relaxed) {
                return Err(laravel::Error::msg(format!(
                    "tenant mail: the connection broke before the message was sent: {error}"
                )));
            }
            super::report_unknown(
                email,
                laravel::Error::msg(format!(
                    "tenant mail: outcome unknown after the message was sent: {error}"
                )),
            );
            Ok(SentMessage::default())
        }
    }

    /// How far the message got, shared by a send and the stream it writes to.
    #[derive(Debug, Default)]
    struct Progress {
        /// `lettre` took the whole body; the end marker comes next, in a write of its own.
        body: AtomicBool,
        /// The end marker was written and flushed: the server may have taken the message.
        sent: AtomicBool,
    }

    /// The stream `lettre` talks to. `lettre` writes and flushes every part of the message and its
    /// end marker before it reads the server's answer, so the first read after the body was
    /// handed over means the end marker was sent.
    struct Watched {
        inner: Box<dyn AsyncTokioStream>,
        progress: Arc<Progress>,
    }

    impl std::fmt::Debug for Watched {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Watched")
                .field("progress", &self.progress)
                .finish_non_exhaustive()
        }
    }

    impl AsyncRead for Watched {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.progress.body.load(Ordering::Relaxed) {
                this.progress.sent.store(true, Ordering::Relaxed);
            }
            Pin::new(&mut this.inner).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for Watched {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    impl AsyncTokioStream for Watched {
        fn peer_addr(&self) -> io::Result<SocketAddr> {
            self.inner.peer_addr()
        }
    }

    /// A stream whose reads and writes fail with [`io::ErrorKind::TimedOut`] when they make no
    /// progress for `limit`, as `lettre`'s blocking client does with socket timeouts. A transfer
    /// that keeps moving is never cut. Once it has timed out, every later operation fails at
    /// once, so no cleanup (such as `lettre`'s QUIT on an error) waits again.
    #[derive(Debug)]
    struct Idle<S> {
        inner: S,
        limit: Duration,
        reading: Option<Pin<Box<Sleep>>>,
        writing: Option<Pin<Box<Sleep>>>,
        expired: bool,
    }

    impl<S> Idle<S> {
        const fn new(inner: S, limit: Duration) -> Self {
            Self {
                inner,
                limit,
                reading: None,
                writing: None,
                expired: false,
            }
        }
    }

    /// The error of a stream that stopped responding.
    fn silent() -> io::Error {
        io::Error::new(io::ErrorKind::TimedOut, "the server stopped responding")
    }

    /// `polled`, unless it has been pending for `limit`: the timer starts when an operation
    /// waits and stops when it completes.
    fn idle<T>(
        timer: &mut Option<Pin<Box<Sleep>>>,
        expired: &mut bool,
        limit: Duration,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            *timer = None;
            return polled;
        }
        let sleep = timer.get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        if sleep.as_mut().poll(cx).is_ready() {
            *timer = None;
            *expired = true;
            return Poll::Ready(Err(silent()));
        }
        Poll::Pending
    }

    impl<S: AsyncRead + Unpin> AsyncRead for Idle<S> {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.expired {
                return Poll::Ready(Err(silent()));
            }
            let polled = Pin::new(&mut this.inner).poll_read(cx, buf);
            idle(&mut this.reading, &mut this.expired, this.limit, cx, polled)
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for Idle<S> {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            if this.expired {
                return Poll::Ready(Err(silent()));
            }
            let polled = Pin::new(&mut this.inner).poll_write(cx, buf);
            idle(&mut this.writing, &mut this.expired, this.limit, cx, polled)
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.expired {
                return Poll::Ready(Err(silent()));
            }
            let polled = Pin::new(&mut this.inner).poll_flush(cx);
            idle(&mut this.writing, &mut this.expired, this.limit, cx, polled)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.expired {
                return Poll::Ready(Err(silent()));
            }
            let polled = Pin::new(&mut this.inner).poll_shutdown(cx);
            idle(&mut this.writing, &mut this.expired, this.limit, cx, polled)
        }
    }

    impl AsyncTokioStream for Idle<TcpStream> {
        fn peer_addr(&self) -> io::Result<SocketAddr> {
            self.inner.peer_addr()
        }
    }

    /// `lettre`'s TLS stream, which speaks `futures-io`, as the Tokio stream
    /// [`AsyncSmtpConnection::connect_with_transport`] takes.
    #[allow(deprecated)]
    #[derive(Debug)]
    struct Secured(AsyncNetworkStream);

    #[allow(deprecated)]
    impl AsyncRead for Secured {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let unfilled = buf.initialize_unfilled();
            let polled =
                futures_io::AsyncRead::poll_read(Pin::new(&mut self.get_mut().0), cx, unfilled);
            polled.map_ok(|read| buf.advance(read))
        }
    }

    #[allow(deprecated)]
    impl AsyncWrite for Secured {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            futures_io::AsyncWrite::poll_write(Pin::new(&mut self.get_mut().0), cx, buf)
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            futures_io::AsyncWrite::poll_flush(Pin::new(&mut self.get_mut().0), cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            futures_io::AsyncWrite::poll_close(Pin::new(&mut self.get_mut().0), cx)
        }
    }

    #[allow(deprecated)]
    impl AsyncTokioStream for Secured {
        fn peer_addr(&self) -> io::Result<SocketAddr> {
            self.0.peer_addr()
        }
    }

    /// Whether an IPv4 address is reachable on the public internet.
    fn is_public_v4(v4: Ipv4Addr) -> bool {
        let [a, b, c, _] = v4.octets();
        !(v4.is_private()
            || v4.is_loopback()
            || v4.is_link_local()
            || v4.is_unspecified()
            || v4.is_broadcast()
            || v4.is_documentation()
            || v4.is_multicast()
            || a == 0
            // IETF protocol assignments (192.0.0.0/24), where some clouds put their metadata.
            || (a == 192 && b == 0 && c == 0)
            // Shared address space (100.64.0.0/10) and benchmarking (198.18.0.0/15).
            || (a == 100 && (64..128).contains(&b))
            || (a == 198 && (18..20).contains(&b))
            || a >= 240)
    }

    /// Whether an address is reachable on the public internet. IPv6 is an allowlist: an address
    /// that carries an IPv4 one is judged by it, and otherwise only global unicast (`2000::/3`)
    /// outside the special blocks is public.
    fn is_public(address: IpAddr) -> bool {
        let v6 = match address {
            IpAddr::V4(v4) => return is_public_v4(v4),
            IpAddr::V6(v6) => v6,
        };
        let s = v6.segments();
        let embedded = |high: u16, low: u16| {
            is_public_v4(Ipv4Addr::from((u32::from(high) << 16) | u32::from(low)))
        };
        // IPv4-mapped (::ffff:0:0/96) and IPv4-compatible (::/96), including :: and ::1.
        if let Some(v4) = v6.to_ipv4() {
            return is_public_v4(v4);
        }
        // NAT64 (64:ff9b::/96).
        if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
            return embedded(s[6], s[7]);
        }
        // 6to4 (2002::/16).
        if s[0] == 0x2002 {
            return embedded(s[1], s[2]);
        }
        (s[0] & 0xe000) == 0x2000
            // IETF protocol assignments (2001::/23), including Teredo and benchmarking.
            && !(s[0] == 0x2001 && s[1] < 0x0200)
            // Documentation (2001:db8::/32 and 3fff::/20).
            && !(s[0] == 0x2001 && s[1] == 0x0db8)
            && (s[0] & 0xfff0) != 0x3ff0
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn private_and_local_addresses_are_not_public() {
            for address in [
                "127.0.0.1",
                "10.0.0.8",
                "172.16.4.1",
                "192.168.1.1",
                "169.254.169.254",
                "100.64.0.1",
                "192.0.0.192",
                "0.0.0.0",
                "::1",
                "fd00::1",
                "fe80::1",
                "::ffff:127.0.0.1",
                "::a00:8",
                "64:ff9b::a00:5",
                "2002:a00:5::1",
                "fec0::1",
                "2001:db8::1",
                "2001::1",
                "3fff::1",
                "64:ff9b:1::1",
                "100::1",
                "ff02::1",
            ] {
                assert!(!is_public(address.parse().unwrap()), "{address}");
            }
            for address in [
                "93.184.216.34",
                "2606:2800:220:1:248:1893:25c8:1946",
                "64:ff9b::5db8:d822",
                "2002:5db8:d822::1",
            ] {
                assert!(is_public(address.parse().unwrap()), "{address}");
            }
        }

        #[test]
        fn strict_smtp_refuses_other_ports_and_cleartext() {
            let smtp = Smtp::default();
            assert!(
                smtp.check(&MailSettings::new("smtp.acme.test", 587))
                    .is_ok()
            );
            assert!(
                smtp.check(&MailSettings::new("smtp.acme.test", 6379))
                    .is_err()
            );
            assert!(
                smtp.check(&MailSettings::new("smtp.acme.test", 25).encryption(Encryption::None))
                    .is_err()
            );
            let open = Smtp::default().allow_private_hosts();
            assert!(
                open.check(&MailSettings::new("localhost", 1025).encryption(Encryption::None))
                    .is_ok()
            );
        }

        /// A server that answers the greeting, `EHLO` and `DATA`, then breaks: on the write of
        /// the message's end marker when `cut_end_marker`, else on the read of the answer.
        #[derive(Debug)]
        struct Scripted {
            replies: &'static [u8],
            cut_end_marker: bool,
        }

        impl AsyncRead for Scripted {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                let this = self.get_mut();
                if this.replies.is_empty() {
                    return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                }
                let read = this.replies.len().min(buf.remaining());
                buf.put_slice(&this.replies[..read]);
                this.replies = &this.replies[read..];
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncWrite for Scripted {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                if self.cut_end_marker && (buf == b".\r\n" || buf == b"\r\n.\r\n") {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncTokioStream for Scripted {
            fn peer_addr(&self) -> io::Result<SocketAddr> {
                Ok(SocketAddr::from(([127, 0, 0, 1], 25)))
            }
        }

        /// Run a message through [`transmit`] on a [`Scripted`] server; whether it counts as sent.
        async fn sent(cut_end_marker: bool) -> bool {
            let progress = Arc::new(Progress::default());
            let stream = Box::new(Watched {
                inner: Box::new(Scripted {
                    replies: b"220 ready\r\n250 ok\r\n354 go ahead\r\n",
                    cut_end_marker,
                }),
                progress: Arc::clone(&progress),
            });
            let mut conn =
                AsyncSmtpConnection::connect_with_transport(stream, &ClientId::default())
                    .await
                    .unwrap();
            conn.command(Data).await.unwrap();
            let raw = b"Subject: cut\r\n\r\nHello\r\n";
            assert!(matches!(
                transmit(&mut conn, raw, &progress).await,
                Err(Stop::Broken(_))
            ));
            progress.sent.load(Ordering::Relaxed)
        }

        #[tokio::test]
        async fn a_break_before_the_end_marker_is_written_is_not_sent() {
            assert!(!sent(true).await);
        }

        #[tokio::test]
        async fn a_break_after_the_end_marker_is_written_is_sent() {
            assert!(sent(false).await);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_are_validated() {
        assert!(MailSettings::new("smtp.acme.test", 587).validate().is_ok());
        assert!(MailSettings::new("10.0.0.1", 587).validate().is_ok());
        assert!(MailSettings::new("::1", 587).validate().is_ok());
        assert!(MailSettings::new("", 587).validate().is_err());
        assert!(
            MailSettings::new("smtp.acme.test\r\nRCPT", 587)
                .validate()
                .is_err()
        );
        assert!(MailSettings::new("smtp.acme.test", 0).validate().is_err());
        let mut half = MailSettings::new("smtp.acme.test", 587);
        half.username = Some("user".into());
        assert!(half.validate().is_err());
        assert!(
            MailSettings::new("smtp.acme.test", 587)
                .credentials("user", "pass\nword")
                .validate()
                .is_err()
        );
    }

    #[test]
    fn debug_redacts_the_password() {
        let settings = MailSettings::new("smtp.acme.test", 587).credentials("user", "hunter2");
        assert!(!format!("{settings:?}").contains("hunter2"));
    }
}
