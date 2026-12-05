//! A first address that greets and then goes silent costs one `Smtp::timeout`, not two, so the
//! next address still gets the email within `Smtp::max_duration`.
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
                    .timeout(Duration::from_secs(1))
                    .max_duration(Duration::from_millis(1800)),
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

/// A server on `address` that greets at once, then reads everything and never answers.
async fn silent_after_greeting(address: SocketAddr) -> u16 {
    let listener = TcpListener::bind(address).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        write.write_all(b"220 test ready\r\n").await.unwrap();
        let mut lines = BufReader::new(read).lines();
        while let Ok(Some(_)) = lines.next_line().await {}
        drop(write);
    });
    port
}

/// A server on `address` that takes the message.
async fn working(address: SocketAddr, received: Arc<AtomicBool>) {
    let listener = TcpListener::bind(address).await.unwrap();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        write.write_all(b"220 test ready\r\n").await.unwrap();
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
}

#[laravel::test]
async fn a_first_address_silent_after_its_greeting_leaves_time_for_the_next_one()
-> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let addresses: Vec<SocketAddr> = tokio::net::lookup_host(("localhost", 0)).await?.collect();
    assert!(addresses.len() >= 2, "localhost resolves to {addresses:?}");
    let received = Arc::new(AtomicBool::new(false));
    // The first address greets and ignores EHLO (and QUIT): one 1 s idle limit, then the second
    // address, on the same port, takes the email well within the 1.8 s cap.
    let port = silent_after_greeting(addresses[0]).await;
    working(SocketAddr::new(addresses[1].ip(), port), received.clone()).await;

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
                .send(Message::new().subject("silent").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), Vec::<String>::new());
    assert!(
        received.load(Ordering::SeqCst),
        "the second server never got the message"
    );
    Ok(())
}
