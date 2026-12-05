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
//! `InitializeTenancy::by_path().model::<Customer>()`), has no mail server: its mail goes through
//! the next mailer of the failover.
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
/// [`Error::InvalidMailSettings`] when [`MailSettings::validate`] fails, [`Error::TenantNotFound`]
/// when no tenant has the key, and database or encryption errors.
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
/// [`Error::TenantNotFound`] when no tenant has the key, and database errors.
///
/// # Panics
/// Panics outside the application.
pub async fn forget_mail(tenant: TenantId) -> laravel::Result<()> {
    write(tenant, Value::Null).await
}

/// A tenant's mail server, read from its row, or `None` when it has none.
///
/// # Errors
/// [`Error::TenantNotFound`] when no tenant has the key, and database or decryption errors.
///
/// # Panics
/// Panics outside the application.
pub async fn mail(tenant: TenantId) -> laravel::Result<Option<MailSettings>> {
    let current = TenancyConfig::current()
        .model
        .find(tenant)
        .await?
        .ok_or(Error::TenantNotFound(tenant))?;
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

async fn write(tenant: TenantId, value: Value) -> laravel::Result<()> {
    let model = TenancyConfig::current().model;
    if model.find(tenant).await?.is_none() {
        return Err(Error::TenantNotFound(tenant).into());
    }
    let mut values = Map::new();
    values.insert(format!("{}{SETTINGS_KEY}", crate::INTERNAL_PREFIX), value);
    model.write_internal(tenant, values).await?;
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
        }))
    }
}

/// The settings an email is sent with: those of the tenant it was pinned to, or of the current
/// tenant, read fresh from [`TenancyConfig::model`]. A tenant that model doesn't have (deleted
/// since its context was captured, or identified with another model) has none.
async fn settings_for(email: &Email) -> laravel::Result<Option<MailSettings>> {
    let tenant = match email.option::<TenantPin>()? {
        Some(pin) => pin.tenant,
        None => crate::tenant_id(),
    };
    let Some(tenant) = tenant else {
        return Ok(None);
    };
    match TenancyConfig::current().model.find(tenant).await? {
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
        self.mailer.transport.send(&settings, email).await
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
    use lettre::transport::smtp::client::{AsyncSmtpConnection, TlsParameters};
    use lettre::transport::smtp::commands::{Data, Mail, Rcpt};
    use lettre::transport::smtp::extension::{
        ClientId, Extension, MailBodyParameter, MailParameter,
    };
    use std::fmt::Display;
    use std::future::Future;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::task::JoinSet;
    use tokio::time::Instant;

    /// Ports that carry mail submission.
    const SUBMISSION_PORTS: [u16; 4] = [25, 465, 587, 2525];

    /// Sends email over SMTP, with `lettre`.
    ///
    /// Tenants choose the host, so by default it is checked as any address a user supplies: the
    /// name is resolved once, a private, loopback or link-local address is refused, only the
    /// submission ports (25, 465, 587, 2525) are allowed, the connection must be encrypted, and the
    /// connection goes to the addresses that were checked, in order. [`allow_private_hosts`] lifts
    /// these checks, for a development server such as Mailpit on `localhost:1025`.
    ///
    /// A send fails, so the failover can use the next mailer, while the server can't have taken
    /// the message: when the host can't be reached, refuses the sender or a recipient, takes too
    /// long, or the connection breaks before the whole message has been handed to it. Once it
    /// has, a refusal from the server fails too, but a lost connection or a missing reply leaves
    /// the outcome unknown: that is reported to the error handler and the send counts as done, so
    /// the failover doesn't send a second copy.
    ///
    /// [`allow_private_hosts`]: Smtp::allow_private_hosts
    #[derive(Debug, Clone)]
    pub struct Smtp {
        allow_private_hosts: bool,
        timeout: Duration,
    }

    impl Default for Smtp {
        fn default() -> Self {
            Self {
                allow_private_hosts: false,
                timeout: Duration::from_secs(20),
            }
        }
    }

    impl Smtp {
        /// Accept private hosts, any port and unencrypted connections.
        #[must_use]
        pub const fn allow_private_hosts(mut self) -> Self {
            self.allow_private_hosts = true;
            self
        }

        /// How long each step may take: reaching the server and getting it to accept the
        /// recipients, then sending the message and getting the server's reply. Within the first
        /// step, the host's addresses race: the next one starts when the previous one fails or
        /// after its share of the time left, and the first connection that is ready is used.
        /// Twenty seconds by default.
        #[must_use]
        pub const fn timeout(mut self, timeout: Duration) -> Self {
            self.timeout = timeout;
            self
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
            let addresses: Vec<IpAddr> = match settings.host.parse::<IpAddr>() {
                Ok(address) => vec![address],
                Err(_) => tokio::net::lookup_host((settings.host.as_str(), settings.port))
                    .await
                    .map_err(|_| invalid("the host can't be resolved"))?
                    .map(|address| address.ip())
                    .collect(),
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

        /// Connect, secure, authenticate and get the server to accept the sender, the recipients
        /// and the start of the message: everything before the message itself is transmitted.
        async fn prepare(
            &self,
            settings: &MailSettings,
            email: &Email,
            raw: &[u8],
        ) -> laravel::Result<AsyncSmtpConnection> {
            let deadline = Instant::now() + self.timeout;
            let addresses = self.resolve(settings).await?;
            let mut conn = Self::connect(settings, &addresses, deadline).await?;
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
    }

    impl Smtp {
        /// Reach the server and secure the connection. Nothing is transmitted yet, so the
        /// addresses race: the next one starts when the previous one fails or after its share of
        /// the time left until `deadline`, without stopping the earlier ones, and the first
        /// connection that is ready is used. Dropping the others sends nothing.
        async fn connect(
            settings: &MailSettings,
            addresses: &[SocketAddr],
            deadline: Instant,
        ) -> laravel::Result<AsyncSmtpConnection> {
            let wrapper = match settings.encryption {
                Encryption::Tls => Some(tls(&settings.host)?),
                Encryption::StartTls | Encryption::None => None,
            };
            let mut queue = addresses.iter().copied();
            let mut attempts = JoinSet::new();
            let mut last = None;
            loop {
                if let Some(address) = queue.next() {
                    attempts.spawn(handshake(
                        address,
                        settings.host.clone(),
                        settings.encryption,
                        wrapper.clone(),
                    ));
                }
                let waiting = u32::try_from(queue.len()).unwrap_or(u32::MAX);
                let wake = if waiting == 0 {
                    deadline
                } else {
                    let now = Instant::now();
                    now + deadline.saturating_duration_since(now) / waiting.saturating_add(1)
                };
                match tokio::time::timeout_at(wake, attempts.join_next()).await {
                    Ok(Some(Ok(Ok(conn)))) => return Ok(conn),
                    Ok(Some(Ok(Err(error)))) => last = Some(error),
                    Ok(Some(Err(error))) => last = Some(failed("connect")(error)),
                    Ok(None) => {
                        return Err(last.unwrap_or_else(|| {
                            laravel::Error::msg("tenant mail: the host has no address")
                        }));
                    }
                    Err(_) if waiting == 0 => {
                        return Err(laravel::Error::msg("tenant mail: the server timed out"));
                    }
                    Err(_) => {}
                }
            }
        }
    }

    /// The TLS parameters for `host`.
    fn tls(host: &str) -> laravel::Result<TlsParameters> {
        TlsParameters::new(host.to_owned()).map_err(failed("tls"))
    }

    /// Open a connection to one address of the host and secure it.
    async fn handshake(
        address: SocketAddr,
        host: String,
        encryption: Encryption,
        wrapper: Option<TlsParameters>,
    ) -> laravel::Result<AsyncSmtpConnection> {
        let hello = ClientId::default();
        let mut conn = AsyncSmtpConnection::connect_tokio1(address, None, &hello, wrapper, None)
            .await
            .map_err(failed("connect"))?;
        if encryption == Encryption::StartTls {
            conn.starttls(tls(&host)?, &hello)
                .await
                .map_err(failed("starttls"))?;
        }
        Ok(conn)
    }

    /// Map a `lettre` error to a send failure. `lettre`'s errors carry no credentials.
    fn failed<E: Display>(what: &'static str) -> impl Fn(E) -> laravel::Error {
        move |error| laravel::Error::msg(format!("tenant mail: {what}: {error}"))
    }

    /// Run `step` for at most `limit`.
    async fn within<T>(
        limit: Duration,
        step: impl Future<Output = laravel::Result<T>>,
    ) -> laravel::Result<T> {
        tokio::time::timeout(limit, step)
            .await
            .unwrap_or_else(|_| Err(laravel::Error::msg("tenant mail: the server timed out")))
    }

    impl TenantTransport for Smtp {
        async fn send(
            &self,
            settings: &MailSettings,
            email: &Email,
        ) -> laravel::Result<SentMessage> {
            self.check(settings)?;
            let raw = email.to_mime().await?;
            let prepared = Box::pin(self.prepare(settings, email, &raw));
            let mut conn = within(self.timeout, prepared).await?;
            // `lettre` asks for the next part only once it has written the previous one, so this
            // is set once the whole body has been handed to the connection and only the end
            // marker and the reply are left.
            let written = AtomicBool::new(false);
            let body = std::iter::once(&raw[..]).chain(std::iter::from_fn(|| {
                written.store(true, Ordering::Relaxed);
                None
            }));
            let outcome = tokio::time::timeout(self.timeout, conn.message_iter(body)).await;
            let error = match outcome {
                Ok(Ok(_)) => {
                    // A server that never answers QUIT doesn't hold the send.
                    let _ = tokio::time::timeout(self.timeout, conn.quit()).await;
                    return Ok(SentMessage::default());
                }
                Ok(Err(error)) if error.is_permanent() || error.is_transient() => {
                    return Err(failed("the server refused the email")(error));
                }
                Ok(Err(error)) => error.to_string(),
                Err(_) => "the server timed out".to_owned(),
            };
            // The session is broken or still reading the message, so it is dropped without QUIT.
            drop(conn);
            if !written.load(Ordering::Relaxed) {
                return Err(laravel::Error::msg(format!(
                    "tenant mail: the connection broke before the message was sent: {error}"
                )));
            }
            laravel::report(laravel::Error::msg(format!(
                "tenant mail: outcome unknown after the message was sent: {error}"
            )));
            Ok(SentMessage::default())
        }
    }

    /// Whether an IPv4 address is reachable on the public internet.
    fn is_public_v4(v4: Ipv4Addr) -> bool {
        let [a, b, ..] = v4.octets();
        !(v4.is_private()
            || v4.is_loopback()
            || v4.is_link_local()
            || v4.is_unspecified()
            || v4.is_broadcast()
            || v4.is_documentation()
            || v4.is_multicast()
            || a == 0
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
