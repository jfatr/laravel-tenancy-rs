//! A tenant's SMTP server that takes the message but never answers `QUIT` doesn't keep the send
//! waiting past `Smtp::timeout`.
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
                    .timeout(Duration::from_secs(1)),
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

/// A server that accepts the message with `250` and then never answers `QUIT`.
async fn silent_after_message() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        write.write_all(b"220 test ready\r\n").await.unwrap();
        let mut in_data = false;
        while let Ok(Some(line)) = lines.next_line().await {
            if in_data {
                if line == "." {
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
                // Never answer, keep the connection open.
                tokio::time::sleep(Duration::from_secs(60)).await;
            } else {
                write.write_all(b"250 ok\r\n").await.unwrap();
            }
        }
    });
    port
}

#[laravel::test]
async fn a_server_that_never_answers_quit_does_not_hold_the_send() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;
    let port = silent_after_message().await;

    let sending = app.scope(async || {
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
                .send(Message::new().subject("acme").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    });
    tokio::time::timeout(Duration::from_secs(10), sending)
        .await
        .expect("the send was still waiting for the QUIT reply after ten seconds")?;

    assert!(outbox.lock().unwrap().is_empty());
    Ok(())
}
