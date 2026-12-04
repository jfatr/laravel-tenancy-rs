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
//! The settings are read from the tenant's row on every send, so a change takes effect at once.
//! Queued mail runs with the context of the code that queued it, so a queued email is sent with
//! the settings of the tenant that was current when it was queued, even though the worker runs
//! centrally. `send_background` shares the live context instead: it sees the tenant only while
//! the tenant is still current, so an email sent in the background from inside
//! [`run`](crate::run) that is still in flight when `run` returns goes through the fallback. Queue
//! such mail instead.
//!
//! The failover mailer logs a warning (`Mailer failed, trying the next one`) each time the
//! `tenant` mailer passes an email on, which includes every email sent from the central context.
//! A tenant's server that rejects an email also falls through to the next mailer.
//!
//! The settings choose the server; the email keeps the sender it was rendered with
//! (`MAIL_FROM_ADDRESS` or [`Message::from`](laravel::mail::Message::from)).
//!
//! Sending over SMTP needs the `mail-smtp` feature, which brings [`Smtp`]. Without it, give the
//! mailer a [`TenantTransport`] of your own with [`TenantMailer::new`].

use crate::{BoxFuture, CurrentTenant, Error, TenancyConfig, TenantId, tenant_id};
use laravel::config::mail::{Mail, MailerConfig};
use laravel::mail::{Email, SentMessage, Transport};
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
    /// No encryption. [`Smtp`] accepts it only for hosts it trusts.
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

/// Sends an email with a tenant's [`MailSettings`]. [`Smtp`] is the one this crate provides;
/// tests may record emails instead.
pub trait TenantTransport: Send + Sync + 'static {
    /// Send the email through the server the settings describe.
    ///
    /// # Errors
    /// Fails when the server can't be reached or doesn't accept the email.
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
/// A mailer configured as `MailerConfig::custom("tenant")` without settings uses [`Smtp`] when the
/// `mail-smtp` feature is enabled.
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

    #[cfg_attr(
        feature = "mail-smtp",
        expect(
            clippy::unnecessary_wraps,
            reason = "fails without the `mail-smtp` feature"
        )
    )]
    fn from_definition(definition: &laravel::mail::MailerDefinition) -> laravel::Result<Self> {
        if let Ok(mailer) = definition.settings::<Self>() {
            return Ok(mailer.clone());
        }
        #[cfg(feature = "mail-smtp")]
        {
            Ok(Self::smtp())
        }
        #[cfg(not(feature = "mail-smtp"))]
        {
            Err(laravel::Error::msg(format!(
                "mailer `{}` needs `TenantMailer` settings, or the `mail-smtp` feature",
                definition.name()
            )))
        }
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

/// The transport of the [`DRIVER`]: the current tenant's settings, or a refusal.
struct TenantTransportDriver {
    mailer: TenantMailer,
}

impl Transport for TenantTransportDriver {
    async fn send(&self, email: &Email) -> laravel::Result<SentMessage> {
        let Some(id) = tenant_id() else {
            return Err(Error::MailNotConfigured.into());
        };
        let settings = mail(id).await?.ok_or(Error::MailNotConfigured)?;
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
    use lettre::address::Envelope;
    use lettre::transport::smtp::authentication::Credentials;
    use lettre::transport::smtp::client::{Tls, TlsParameters};
    use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
    use std::net::IpAddr;
    use std::time::Duration;

    /// Ports that carry mail submission.
    const SUBMISSION_PORTS: [u16; 4] = [25, 465, 587, 2525];

    /// Sends email over SMTP, with `lettre`.
    ///
    /// Tenants choose the host, so by default it is checked as any address a user supplies: the
    /// name is resolved once, a private, loopback or link-local address is refused, only the
    /// submission ports (25, 465, 587, 2525) are allowed, the connection must be encrypted, and the
    /// connection goes to the address that was checked. [`allow_private_hosts`] lifts these
    /// checks, for a development server such as Mailpit on `localhost:1025`.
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

        /// Give up on a server after this long. Twenty seconds by default.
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

        /// Resolve the host once and check the address it points at.
        async fn resolve(&self, settings: &MailSettings) -> Result<IpAddr, Error> {
            let invalid = |reason: &str| Error::InvalidMailSettings(reason.to_owned());
            let addresses: Vec<IpAddr> = match settings.host.parse::<IpAddr>() {
                Ok(address) => vec![address],
                Err(_) => tokio::net::lookup_host((settings.host.as_str(), settings.port))
                    .await
                    .map_err(|_| invalid("the host can't be resolved"))?
                    .map(|address| address.ip())
                    .collect(),
            };
            if !self.allow_private_hosts && addresses.iter().any(|address| !is_public(*address)) {
                return Err(invalid("the host points at a private or local address"));
            }
            addresses
                .first()
                .copied()
                .ok_or_else(|| invalid("the host has no address"))
        }
    }

    impl TenantTransport for Smtp {
        async fn send(
            &self,
            settings: &MailSettings,
            email: &Email,
        ) -> laravel::Result<SentMessage> {
            self.check(settings)?;
            let address = self.resolve(settings).await?;
            // lettre's errors carry no credentials.
            let failed = |what: &str, error: &dyn std::fmt::Display| {
                laravel::Error::msg(format!("tenant mail: {what}: {error}"))
            };
            let tls =
                || TlsParameters::new(settings.host.clone()).map_err(|error| failed("tls", &error));
            let mut builder =
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(address.to_string())
                    .port(settings.port)
                    .timeout(Some(self.timeout));
            builder = match settings.encryption {
                Encryption::StartTls => builder.tls(Tls::Required(tls()?)),
                Encryption::Tls => builder.tls(Tls::Wrapper(tls()?)),
                Encryption::None => builder.tls(Tls::None),
            };
            if let (Some(user), Some(password)) = (&settings.username, &settings.password) {
                builder = builder.credentials(Credentials::new(user.clone(), password.clone()));
            }

            let parse = |address: &str| {
                address
                    .parse::<lettre::Address>()
                    .map_err(|error| failed("address", &error))
            };
            let from = parse(email.from().email())?;
            let recipients = email
                .to()
                .iter()
                .chain(email.cc())
                .chain(email.bcc())
                .map(|recipient| parse(recipient.email()))
                .collect::<laravel::Result<Vec<_>>>()?;
            let envelope = Envelope::new(Some(from), recipients)
                .map_err(|error| failed("envelope", &error))?;
            let raw = email.to_mime().await?;

            builder
                .build()
                .send_raw(&envelope, &raw)
                .await
                .map_err(|error| failed("the server refused the email", &error))?;
            Ok(SentMessage::default())
        }
    }

    /// Whether an address is reachable on the public internet.
    fn is_public(address: IpAddr) -> bool {
        match address {
            IpAddr::V4(v4) => {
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
            IpAddr::V6(v6) => {
                if let Some(v4) = v6.to_ipv4_mapped() {
                    return is_public(IpAddr::V4(v4));
                }
                let first = v6.segments()[0];
                !(v6.is_loopback()
                    || v6.is_unspecified()
                    || v6.is_multicast()
                    // Unique local (fc00::/7) and link-local (fe80::/10).
                    || (first & 0xfe00) == 0xfc00
                    || (first & 0xffc0) == 0xfe80)
            }
        }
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
            ] {
                assert!(!is_public(address.parse().unwrap()), "{address}");
            }
            for address in ["93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946"] {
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
