//! A tenant's SMTP server that drops the connection before the whole message was transmitted
//! didn't take the email, so the failover sends it with the fallback.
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
                    .timeout(Duration::from_secs(5)),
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

/// A server that accepts `DATA`, reads a little of the message and closes the connection.
async fn cut_during_message() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        write.write_all(b"220 test ready\r\n").await.unwrap();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.to_ascii_uppercase().starts_with("DATA") {
                write.write_all(b"354 go ahead\r\n").await.unwrap();
                for _ in 0..10 {
                    let _ = lines.next_line().await;
                }
                // Drop both halves with unread data: the connection is reset mid-message.
                drop(lines);
                drop(write);
                return;
            }
            write.write_all(b"250 ok\r\n").await.unwrap();
        }
    });
    port
}

#[laravel::test]
async fn a_connection_cut_before_the_message_ends_falls_back() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let port = cut_during_message().await;
    // About 19 MB, far more than the socket buffers hold.
    let attachment = vec!["a".repeat(76); 250_000].join("\n");

    app.scope(async || {
        laravel_tenancy::mail::set_mail(
            acme.id.clone(),
            &MailSettings::new("127.0.0.1", port).encryption(Encryption::None),
        )
        .await?;
        let acme = laravel_tenancy::Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("large").text(attachment.clone()))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), ["fallback large"]);
    Ok(())
}
