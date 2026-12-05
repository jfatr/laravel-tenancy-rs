//! A pinned email whose tenant server fails while another tenant is current hands the current
//! context a stand-in with the failure's own status, so the error handler's status filter still
//! applies: a 4xx failure stays unreported. Rules on the original type don't reach the stand-in.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    Error, TenancyConfig,
    mail::{MAILER, MailSettings, TenantMailer, TenantTransport, pinned},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;

/// A tenant server that waits for `gate`, then fails with an error the application doesn't
/// report.
struct RefusingTenantTransport(Arc<AtomicBool>, Arc<AtomicBool>);

impl TenantTransport for RefusingTenantTransport {
    async fn send(&self, _settings: &MailSettings, _email: &Email) -> laravel::Result<SentMessage> {
        while !self.0.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.1.store(true, Ordering::SeqCst);
        Err(Error::InvalidMailSettings("port 2526 isn't allowed".to_owned()).into())
    }
}

/// The application's own mailer, which the `tenant` mailer used directly never reaches.
struct Fallback;

#[allow(clippy::unused_async_trait_impl)]
impl Transport for Fallback {
    async fn send(&self, _email: &Email) -> laravel::Result<SentMessage> {
        Ok(SentMessage::default())
    }
}

async fn setup(
    directory: &TempDir,
    gate: Arc<AtomicBool>,
    answered: Arc<AtomicBool>,
    reported: Arc<Mutex<Vec<String>>>,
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
            TenantMailer::new(RefusingTenantTransport(gate.clone(), answered.clone()))
                .register(&mut config.mail, "capture");
        })
        .with_errors(move |errors, _| {
            errors.dont_report::<Error>().report_all(move |error| {
                reported.lock().unwrap().push(error.to_string());
            });
        })
        .with_services(move |services| {
            services
                .mail()
                .extend("capture", |_app, _definition| async move { Ok(Fallback) });
            services.instance(support::Audit::default());
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app
}

#[laravel::test]
async fn a_pinned_emails_unreported_failure_stays_unreported_under_another_tenant()
-> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let (gate, answered) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let reported = Arc::new(Mutex::new(Vec::new()));
    let app = setup(
        &directory,
        gate.clone(),
        answered.clone(),
        Arc::clone(&reported),
    )
    .await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        laravel_tenancy::run(&globex, async || {
            laravel_tenancy::run(&acme, async || {
                mail::mailer(MAILER)
                    .to("a@acme.test")
                    .send_background(pinned(Message::new().subject("pinned").text("Hi")))
            })
            .await??;
            // Globex is current again when Acme's server answers.
            gate.store(true, Ordering::SeqCst);
            let done = async {
                while !answered.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), done)
                .await
                .expect("the tenant server never answered");
            Ok::<_, laravel::Error>(())
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // Let the background task hand its error to the error handler.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        *reported.lock().unwrap(),
        Vec::<String>::new(),
        "an error of a type the application doesn't report was reported"
    );
    Ok(())
}
