//! Implicit TLS (port 465) starts the handshake before anything else and keeps `Smtp::timeout`
//! while it runs; implicit TLS and `STARTTLS` deliver to a server whose certificate chains to a
//! root added with `Smtp::add_root_certificate`, and only then.
#![cfg(feature = "mail-smtp")]

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig, TenantModel,
    mail::{Encryption, MailSettings, Smtp, TenantMailer},
};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::ring,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

const CA: &[u8] = include_bytes!("fixtures/tls/ca.pem");
const CERT: &[u8] = include_bytes!("fixtures/tls/localhost.pem");
const KEY: &[u8] = include_bytes!("fixtures/tls/localhost.key");

type Outbox = Arc<Mutex<Vec<String>>>;

struct RecordingFallback(Outbox);

#[allow(clippy::unused_async_trait_impl)]
impl Transport for RecordingFallback {
    async fn send(&self, email: &Email) -> laravel::Result<SentMessage> {
        self.0
            .lock()
            .unwrap()
            .push(format!("fallback {}", email.subject()));
        Ok(SentMessage::default())
    }
}

fn smtp() -> Smtp {
    Smtp::default()
        .allow_private_hosts()
        .timeout(Duration::from_secs(1))
}

async fn setup() -> (TempDir, Application, Outbox) {
    setup_with(smtp()).await
}

async fn setup_with(smtp: Smtp) -> (TempDir, Application, Outbox) {
    let directory = tempfile::tempdir().unwrap();
    let outbox = Outbox::default();
    let fallback_outbox = outbox.clone();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", format!("http://{CENTRAL}"))
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("app.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            config.set(TenancyConfig::default().central_domains([CENTRAL]));
            config.queue.default = "sync".into();
            config.mail.add_mailer(
                "capture",
                laravel::config::mail::MailerConfig::custom("capture"),
            );
            TenantMailer::new(smtp.clone()).register(&mut config.mail, "capture");
        })
        .with_services(move |services| {
            let outbox = fallback_outbox.clone();
            services.mail().extend("capture", move |_app, _definition| {
                let outbox = outbox.clone();
                async move { Ok(RecordingFallback(outbox)) }
            });
            services.instance(support::Audit::default());
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app, outbox)
}

/// A server that reads what the client sends first and keeps it, then closes the connection.
async fn first_bytes(seen: Arc<Mutex<Vec<u8>>>) -> u16 {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = vec![0; 4096];
        let read = socket.read(&mut buffer).await.unwrap_or(0);
        seen.lock().unwrap().extend_from_slice(&buffer[..read]);
    });
    port
}

/// A server that accepts the connection and never answers.
async fn silent() -> u16 {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(socket);
    });
    port
}

async fn send(app: &Application, acme: laravel_tenancy::Tenant, settings: MailSettings) {
    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &settings).await?;
        let acme = laravel_tenancy::Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("tls").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await
    .unwrap();
}

#[laravel::test]
async fn implicit_tls_opens_with_a_tls_handshake_for_the_host() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let port = first_bytes(seen.clone()).await;

    send(
        &app,
        acme,
        MailSettings::new("localhost", port).encryption(Encryption::Tls),
    )
    .await;

    let seen = seen.lock().unwrap().clone();
    // A TLS handshake record (22), not an SMTP command, naming the host for SNI.
    assert_eq!(seen.first(), Some(&22), "the client sent {seen:?}");
    assert!(
        seen.windows(b"localhost".len()).any(|w| w == b"localhost"),
        "the ClientHello doesn't name the host"
    );
    // The handshake failed, so the email went through the next mailer.
    assert_eq!(*outbox.lock().unwrap(), ["fallback tls"]);
    Ok(())
}

#[laravel::test]
async fn a_tls_handshake_the_server_never_answers_is_cut() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let port = silent().await;

    let started = Instant::now();
    send(
        &app,
        acme,
        MailSettings::new("127.0.0.1", port).encryption(Encryption::Tls),
    )
    .await;

    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the handshake waited {:?}",
        started.elapsed()
    );
    assert_eq!(*outbox.lock().unwrap(), ["fallback tls"]);
    Ok(())
}

/// A TLS acceptor with the fixture certificate for `localhost` and `127.0.0.1`.
fn acceptor() -> TlsAcceptor {
    let chain = CertificateDer::pem_slice_iter(CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// Speak SMTP on `stream` from the greeting on, and keep the message's body lines. Returns
/// the stream when the client asks for `STARTTLS`. An unsecured session takes no mail: it
/// refuses the sender until the client has upgraded.
async fn converse<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    greet: bool,
    secured: bool,
    received: &Mutex<Vec<String>>,
) -> Option<S> {
    let mut stream = BufReader::new(stream);
    if greet {
        stream.write_all(b"220 test ready\r\n").await.ok()?;
    }
    let mut in_data = false;
    let mut line = String::new();
    loop {
        line.clear();
        if stream.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let text = line.trim_end_matches(['\r', '\n']);
        if in_data {
            if text == "." {
                in_data = false;
                stream.write_all(b"250 queued\r\n").await.ok()?;
            } else {
                received.lock().unwrap().push(text.to_owned());
            }
            continue;
        }
        let verb = text.to_ascii_uppercase();
        if verb.starts_with("EHLO") {
            stream
                .write_all(b"250-test\r\n250 STARTTLS\r\n")
                .await
                .ok()?;
        } else if verb.starts_with("STARTTLS") {
            stream.write_all(b"220 go ahead\r\n").await.ok()?;
            return Some(stream.into_inner());
        } else if verb.starts_with("MAIL") && !secured {
            stream
                .write_all(b"530 5.7.0 Must issue a STARTTLS command first\r\n")
                .await
                .ok()?;
        } else if verb.starts_with("DATA") {
            stream.write_all(b"354 go ahead\r\n").await.ok()?;
            in_data = true;
        } else if verb.starts_with("QUIT") {
            let _ = stream.write_all(b"221 bye\r\n").await;
            return None;
        } else {
            stream.write_all(b"250 ok\r\n").await.ok()?;
        }
    }
}

/// An SMTP server on 127.0.0.1 with the fixture certificate, secured from the first byte
/// (`implicit`) or after `STARTTLS`. Returns its port and the body lines it received.
async fn tls_server(implicit: bool) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let received = Arc::new(Mutex::new(Vec::new()));
    let body = received.clone();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let socket = if implicit {
            socket
        } else {
            let Some(socket) = converse(socket, true, false, &body).await else {
                return;
            };
            socket
        };
        // A client that doesn't trust the certificate aborts the handshake.
        if let Ok(secured) = acceptor().accept(socket).await {
            converse(secured, implicit, true, &body).await;
        }
    });
    (port, received)
}

fn delivered(received: &Mutex<Vec<String>>) -> bool {
    received.lock().unwrap().iter().any(|line| line == "Hello")
}

#[laravel::test]
async fn implicit_tls_delivers_to_a_server_signed_by_an_added_root() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup_with(smtp().add_root_certificate(CA)?).await;
    let World { acme, .. } = world(&app).await;
    let (port, received) = tls_server(true).await;

    send(
        &app,
        acme,
        MailSettings::new("127.0.0.1", port).encryption(Encryption::Tls),
    )
    .await;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(delivered(&received), "the server got {received:?}");
    Ok(())
}

#[laravel::test]
async fn starttls_delivers_to_a_server_signed_by_an_added_root() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup_with(smtp().add_root_certificate(CA)?).await;
    let World { acme, .. } = world(&app).await;
    let (port, received) = tls_server(false).await;

    send(
        &app,
        acme,
        MailSettings::new("127.0.0.1", port).encryption(Encryption::StartTls),
    )
    .await;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(delivered(&received), "the server got {received:?}");
    Ok(())
}

#[laravel::test]
async fn without_the_root_the_server_is_not_trusted() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let (port, received) = tls_server(true).await;

    send(
        &app,
        acme,
        MailSettings::new("127.0.0.1", port).encryption(Encryption::Tls),
    )
    .await;

    assert_eq!(*outbox.lock().unwrap(), ["fallback tls"]);
    assert!(!delivered(&received));
    Ok(())
}
