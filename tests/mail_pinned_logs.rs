//! A pinned email whose server refuses it while another tenant is current: the server's answer
//! goes to the pinned tenant's log, never to the current tenant's.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig,
    logs::{self, TenantLogs},
    mail::{MailSettings, TenantMailer, TenantTransport, pinned},
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;
use tracing_subscriber::layer::SubscriberExt;

/// What the tenant's server answers: it names a recipient, which only that tenant may see.
const REFUSAL: &str = "550 mailbox of secret-recipient@acme.test is full";

/// A tenant server that waits for `gate`, then refuses the email.
struct RefusingTenantTransport(Arc<AtomicBool>);

impl TenantTransport for RefusingTenantTransport {
    async fn send(&self, _settings: &MailSettings, _email: &Email) -> laravel::Result<SentMessage> {
        while !self.0.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Err(laravel::Error::msg(REFUSAL))
    }
}

struct RecordingFallback(Arc<Mutex<Vec<String>>>);

#[allow(clippy::unused_async_trait_impl)]
impl Transport for RecordingFallback {
    async fn send(&self, email: &Email) -> laravel::Result<SentMessage> {
        self.0.lock().unwrap().push(email.subject().to_owned());
        Ok(SentMessage::default())
    }
}

async fn setup(
    directory: &TempDir,
    gate: Arc<AtomicBool>,
    fallback: Arc<Mutex<Vec<String>>>,
) -> Application {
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
            config.mail.add_mailer(
                "capture",
                laravel::config::mail::MailerConfig::custom("capture"),
            );
            TenantMailer::new(RefusingTenantTransport(gate.clone()))
                .register(&mut config.mail, "capture");
        })
        .with_services(move |services| {
            let fallback = fallback.clone();
            services.mail().extend("capture", move |_app, _definition| {
                let fallback = fallback.clone();
                async move { Ok(RecordingFallback(fallback)) }
            });
            services.instance(support::Audit::default());
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app
}

/// Every line of every file in `directory`, as text.
fn lines(directory: &Path) -> Vec<String> {
    let Ok(files) = std::fs::read_dir(directory) else {
        return Vec::new();
    };
    files
        .flat_map(|file| {
            let text = std::fs::read_to_string(file.unwrap().path()).unwrap();
            text.lines().map(str::to_owned).collect::<Vec<_>>()
        })
        .collect()
}

#[laravel::test]
async fn a_pinned_emails_refusal_goes_to_the_pinned_tenants_log() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let sink = TenantLogs::new(directory.path().join("tenant-logs"));
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(sink.clone().layer()));
    let (gate, fallback) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let app = setup(&directory, gate.clone(), Arc::clone(&fallback)).await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        laravel_tenancy::run(&globex, async || {
            // A value of Globex's request, which Acme's line must not carry.
            laravel::context::add("globex_user", 7);
            laravel_tenancy::run(&acme, async || {
                mail::to("a@acme.test")
                    .send_background(pinned(Message::new().subject("pinned").text("Hi")))
            })
            .await??;
            // Globex is current again when Acme's server answers.
            gate.store(true, Ordering::SeqCst);
            let fell_through = async {
                while fallback.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), fell_through)
                .await
                .expect("the email didn't reach the fallback");
            Ok::<_, laravel::Error>(())
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // The line is queued before the send returns, so one flush writes it.
    logs::flush().unwrap();
    let acme_lines = lines(&sink.directory(&acme.id));
    let refusal = acme_lines
        .iter()
        .find(|line| line.contains("secret-recipient"))
        .expect("Acme's log doesn't have its server's answer");
    assert!(
        !refusal.contains("globex_user"),
        "Acme's line carries Globex's context: {refusal}"
    );
    let globex_lines = lines(&sink.directory(&globex.id));
    assert!(
        globex_lines
            .iter()
            .all(|line| !line.contains("secret-recipient")),
        "Globex's log has Acme's server answer: {globex_lines:?}"
    );
    assert_eq!(*fallback.lock().unwrap(), ["pinned"]);
    Ok(())
}
