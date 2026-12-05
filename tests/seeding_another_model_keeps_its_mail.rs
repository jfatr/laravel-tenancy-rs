//! Seeding the database of a tenant of another model keeps its
//! model: mail the seeder sends doesn't go through the configured model's tenant with that key,
//! whether the tenant is current or not.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig, TenantModel,
    database::DatabaseTenancyConfig,
    mail::{MailSettings, TenantMailer, TenantTransport},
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
            config.set(
                TenancyConfig::default()
                    .central_domains([CENTRAL])
                    .database(DatabaseTenancyConfig::default().seeder(|| async {
                        mail::to("c@customer.test").send(message("seeded")).await?;
                        Ok(())
                    })),
            );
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
async fn seeding_a_current_tenant_of_another_model_keeps_its_model() -> laravel::Result<()> {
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
            laravel_tenancy::database::seed_database(&customer.to_current()?).await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(*outbox.lock().unwrap(), ["fallback seeded"]);
    Ok(())
}

#[laravel::test]
async fn seeding_a_tenant_of_another_model_from_the_central_context_keeps_its_model()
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
        // The copy remembers it is a Customer, though no tenant is current.
        laravel_tenancy::database::seed_database(&customer.to_current()?).await?;
        // A copy of the configured model with that key does go through Acme's server.
        laravel_tenancy::database::seed_database(&acme.to_current()?).await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        *outbox.lock().unwrap(),
        ["fallback seeded", "tenant smtp.acme.test seeded"]
    );
    Ok(())
}

#[test]
fn a_copy_stored_before_models_were_recorded_has_none() {
    let copy: laravel_tenancy::CurrentTenant =
        serde_json::from_value(serde_json::json!({ "id": "acme", "attributes": {} })).unwrap();
    assert_eq!(copy.model(), None);
    assert_eq!(
        copy,
        laravel_tenancy::CurrentTenant::new("acme".into(), serde_json::json!({}))
    );
}
