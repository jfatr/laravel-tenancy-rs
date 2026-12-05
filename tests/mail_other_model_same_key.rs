//! A tenant of another model whose key is also a key of `TenancyConfig::model` has no mail
//! server: its mail never goes through the configured model's tenant with that key.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig, TenantModel,
    mail::{MailSettings, TenantMailer, TenantTransport, pinned},
};
use std::sync::{Arc, Mutex};
use support::{CENTRAL, Customer, World, migrations, world};
use tempfile::TempDir;

type Outbox = Arc<Mutex<Vec<String>>>;

struct RecordingTenantTransport(Outbox);

#[allow(clippy::unused_async_trait_impl)]
impl TenantTransport for RecordingTenantTransport {
    async fn send(&self, settings: &MailSettings, email: &Email) -> laravel::Result<SentMessage> {
        self.0
            .lock()
            .unwrap()
            .push(format!("tenant {} {}", settings.host, email.subject()));
        Ok(SentMessage::default())
    }
}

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
    let (tenant_outbox, fallback_outbox) = (outbox.clone(), outbox.clone());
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
            TenantMailer::new(RecordingTenantTransport(tenant_outbox.clone()))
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

fn message(subject: &str) -> Message {
    Message::new().subject(subject).text("Hello")
}

#[laravel::test]
async fn a_tenant_of_another_model_with_a_shared_key_falls_back() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        let customer = laravel::model::create!(Customer {
            id: acme.id.clone(),
            name: "Customer with Acme's key"
        })
        .await?;
        laravel_tenancy::run(&customer, async || {
            mail::to("c@customer.test")
                .send(message("customer"))
                .await?;
            mail::to("c@customer.test").send_background(pinned(message("customer background")))
        })
        .await??;
        let sent = async {
            while outbox.lock().unwrap().len() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), sent)
            .await
            .expect("the emails weren't sent within ten seconds");
        Ok::<_, laravel::Error>(())
    })
    .await?;

    let mut sent = std::mem::take(&mut *outbox.lock().unwrap());
    sent.sort();
    assert_eq!(sent, ["fallback customer", "fallback customer background"]);
    Ok(())
}

#[laravel::test]
async fn a_tenant_of_another_model_run_over_a_stored_tenant_with_its_key_falls_back()
-> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        let customer = laravel::model::create!(Customer {
            id: acme.id.clone(),
            name: "Customer with Acme's key"
        })
        .await?;
        // A tenant the context stores, without its model.
        laravel_tenancy::initialize_current(acme.to_current()?).await?;
        laravel_tenancy::run(&customer, async || {
            mail::to("c@customer.test").send(message("customer")).await
        })
        .await??;
        // `run` gives the context Acme back: its mail goes through Acme's server again.
        mail::to("a@acme.test").send(message("acme")).await?;
        laravel_tenancy::end().await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        *outbox.lock().unwrap(),
        ["fallback customer", "tenant smtp.acme.test acme"]
    );
    Ok(())
}
