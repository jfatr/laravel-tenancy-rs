//! A host whose first address is slow but works, and whose second refuses connections, still
//! gets the email within `Smtp::timeout`.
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
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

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

async fn setup() -> (TempDir, Application, Outbox) {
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
            TenantMailer::new(
                Smtp::default()
                    .allow_private_hosts()
                    .timeout(Duration::from_secs(2)),
            )
            .register(&mut config.mail, "capture");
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

/// A server on `address` that waits `delay` before its greeting, then takes the message.
async fn slow_greeting(address: SocketAddr, delay: Duration, received: Arc<AtomicBool>) -> u16 {
    trickled_greeting(address, delay, 1, received).await
}

/// A server on `address` that sends its greeting in `pieces`, each after `delay`, then takes the
/// message.
async fn trickled_greeting(
    address: SocketAddr,
    delay: Duration,
    pieces: usize,
    received: Arc<AtomicBool>,
) -> u16 {
    let listener = TcpListener::bind(address).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        let greeting = b"220 test ready\r\n";
        for piece in greeting.chunks(greeting.len().div_ceil(pieces)) {
            tokio::time::sleep(delay).await;
            write.write_all(piece).await.unwrap();
        }
        let mut in_data = false;
        while let Ok(Some(line)) = lines.next_line().await {
            if in_data {
                if line == "." {
                    received.store(true, Ordering::SeqCst);
                    write.write_all(b"250 queued\r\n").await.unwrap();
                    in_data = false;
                }
                continue;
            }
            let verb = line.to_ascii_uppercase();
            if verb.starts_with("DATA") {
                write.write_all(b"354 go ahead\r\n").await.unwrap();
                in_data = true;
            } else if verb.starts_with("QUIT") {
                let _ = write.write_all(b"221 bye\r\n").await;
                return;
            } else {
                write.write_all(b"250 ok\r\n").await.unwrap();
            }
        }
    });
    port
}

#[laravel::test]
async fn a_slow_first_address_keeps_the_time_the_refused_second_one_does_not_use()
-> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let addresses: Vec<SocketAddr> = tokio::net::lookup_host(("localhost", 0)).await?.collect();
    assert!(addresses.len() >= 2, "localhost resolves to {addresses:?}");
    let received = Arc::new(AtomicBool::new(false));
    // The first address greets after 1.5 s, within the 2 s budget; the second has no listener on
    // that port, so it refuses at once.
    let port = slow_greeting(addresses[0], Duration::from_millis(1500), received.clone()).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(
            acme.id,
            &MailSettings::new("localhost", port).encryption(Encryption::None),
        )
        .await?;
        let acme = laravel_tenancy::Tenant::find_tenant(acme.id)
            .await?
            .unwrap();
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("slow").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(
        received.load(Ordering::SeqCst),
        "the slow server never got the message"
    );
    Ok(())
}

#[laravel::test]
async fn a_first_address_that_never_greets_leaves_time_for_the_next_one() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let addresses: Vec<SocketAddr> = tokio::net::lookup_host(("localhost", 0)).await?.collect();
    assert!(addresses.len() >= 2, "localhost resolves to {addresses:?}");
    let (stalled, working) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    // The first address accepts the connection and never greets; the second, on the same port,
    // greets at once.
    let port = slow_greeting(addresses[0], Duration::from_secs(60), stalled.clone()).await;
    let second = SocketAddr::new(addresses[1].ip(), port);
    slow_greeting(second, Duration::ZERO, working.clone()).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(
            acme.id,
            &MailSettings::new("localhost", port).encryption(Encryption::None),
        )
        .await?;
        let acme = laravel_tenancy::Tenant::find_tenant(acme.id)
            .await?
            .unwrap();
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("stalled").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(
        working.load(Ordering::SeqCst),
        "the second server never got the message"
    );
    assert!(!stalled.load(Ordering::SeqCst));
    Ok(())
}

#[laravel::test]
async fn a_greeting_that_keeps_coming_is_not_cut() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let received = Arc::new(AtomicBool::new(false));
    // Five pieces 700 ms apart: 3.5 s in all, more than the 2 s limit, but never 2 s of silence.
    let address = SocketAddr::from(([127, 0, 0, 1], 0));
    let port = trickled_greeting(address, Duration::from_millis(700), 5, received.clone()).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(
            acme.id,
            &MailSettings::new("127.0.0.1", port).encryption(Encryption::None),
        )
        .await?;
        let acme = laravel_tenancy::Tenant::find_tenant(acme.id)
            .await?
            .unwrap();
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("trickled").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(
        received.load(Ordering::SeqCst),
        "the server never got the message"
    );
    Ok(())
}
