//! Mail sent for a tenant whose row was deleted after its context was captured (a queued email)
//! doesn't go through that tenant's former server.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    TenancyConfig, TenantModel,
    mail::{MailSettings, TenantMailer, TenantTransport},
};
use std::sync::{Arc, Mutex};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;

/// Every email any transport sent, as `transport host subject`.
type Outbox = Arc<Mutex<Vec<String>>>;

fn take(outbox: &Outbox) -> Vec<String> {
    std::mem::take(&mut *outbox.lock().unwrap())
}

/// Records what a tenant's server would have received.
struct RecordingTenantTransport(Outbox);

#[allow(clippy::unused_async_trait_impl)]
impl TenantTransport for RecordingTenantTransport {
    async fn send(&self, settings: &MailSettings, email: &Email) -> laravel::Result<SentMessage> {
        let user = settings.username.as_deref().unwrap_or("-");
        self.0.lock().unwrap().push(format!(
            "tenant {}:{} {user} {}",
            settings.host,
            settings.port,
            email.subject()
        ));
        Ok(SentMessage::default())
    }
}

/// The application's own mailer.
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

#[laravel::test]
async fn a_deleted_tenant_does_not_send_through_its_former_server() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        // The context a queued email carries: the tenant as it was when the email was queued.
        let queued = laravel_tenancy::Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        queued.clone().delete().await?;
        laravel_tenancy::run(&queued, async || {
            mail::to("a@acme.test")
                .send(Message::new().subject("after delete").text("Hello"))
                .await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(take(&outbox), ["fallback after delete"]);
    Ok(())
}
