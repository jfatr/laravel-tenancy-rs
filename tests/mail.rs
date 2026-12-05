//! Per-tenant mail: the `tenant` mailer sends with the current tenant's settings and falls through
//! to the application's mailer otherwise.

mod support;

use laravel::{
    Application,
    mail::{self, Email, Message, SentMessage, Transport},
    testing::prelude::*,
};
use laravel_tenancy::{
    Error, TenancyConfig, TenantModel,
    mail::{MailSettings, TenantMailer, TenantTransport, pinned},
};
use std::sync::{Arc, Mutex};
use support::{CENTRAL, Customer, World, migrations, world};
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

/// Wait until `count` background emails were sent, failing after ten seconds.
async fn wait_for(outbox: &Outbox, count: usize) {
    let sent = async {
        while outbox
            .lock()
            .unwrap()
            .iter()
            .filter(|sent| sent.ends_with("background"))
            .count()
            < count
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), sent)
        .await
        .expect("the background emails weren't sent within ten seconds");
}

fn message(subject: &str) -> Message {
    Message::new().subject(subject).text("Hello")
}

#[laravel::test]
async fn tenants_send_with_their_own_settings_and_others_fall_back() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(
            acme.id.clone(),
            &MailSettings::new("smtp.acme.test", 587).credentials("acme-user", "secret"),
        )
        .await?;

        laravel_tenancy::run(&acme, async || {
            mail::to("customer@acme.test").send(message("acme")).await
        })
        .await??;
        laravel_tenancy::run(&globex, async || {
            mail::to("customer@globex.test")
                .send(message("globex"))
                .await
        })
        .await??;
        mail::to("admin@central.test")
            .send(message("central"))
            .await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        take(&outbox),
        [
            "tenant smtp.acme.test:587 acme-user acme",
            "fallback globex",
            "fallback central",
        ]
    );
    Ok(())
}

#[laravel::test]
async fn settings_are_encrypted_read_fresh_and_forgotten() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        let settings = MailSettings::new("smtp.acme.test", 465).credentials("acme-user", "hunter2");
        laravel_tenancy::mail::set_mail(acme.id.clone(), &settings).await?;
        assert_eq!(
            laravel_tenancy::mail::mail(acme.id.clone()).await?,
            Some(settings.clone())
        );
        let stored = laravel_tenancy::Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        let stored = serde_json::to_string(&stored.data.0).unwrap();
        assert!(stored.contains("tenancy_mail"), "{stored}");
        assert!(!stored.contains("hunter2"), "{stored}");

        // Tenancy initialized before the settings change still sends with the new ones.
        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::mail::set_mail(
                acme.id.clone(),
                &MailSettings::new("smtp2.acme.test", 587),
            )
            .await?;
            mail::to("a@acme.test").send(message("changed")).await?;
            laravel_tenancy::mail::forget_mail(acme.id.clone()).await?;
            mail::to("a@acme.test").send(message("forgotten")).await
        })
        .await??;
        assert_eq!(laravel_tenancy::mail::mail(acme.id.clone()).await?, None);
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        take(&outbox),
        ["tenant smtp2.acme.test:587 - changed", "fallback forgotten"]
    );
    Ok(())
}

#[laravel::test]
async fn queued_mail_uses_the_tenant_that_queued_it() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        laravel_tenancy::mail::set_mail(
            globex.id.clone(),
            &MailSettings::new("smtp.globex.test", 2525),
        )
        .await?;
        laravel_tenancy::run(&acme, async || {
            mail::to("a@acme.test").queue(message("acme queued")).await
        })
        .await??;
        // A pinned background send keeps its tenant after `run` returns, even when it returns
        // into another tenant's `run`.
        laravel_tenancy::run(&globex, async || {
            mail::to("g@globex.test").send_background(pinned(message("globex background")))?;
            laravel_tenancy::run(&acme, async || {
                mail::to("a@acme.test").send_background(pinned(message("acme nested background")))
            })
            .await??;
            Ok::<_, laravel::Error>(())
        })
        .await??;
        wait_for(&outbox, 2).await;
        mail::to("admin@central.test")
            .queue(message("central queued"))
            .await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    let mut sent = take(&outbox);
    sent.sort();
    assert_eq!(
        sent,
        [
            "fallback central queued",
            "tenant smtp.acme.test:587 - acme nested background",
            "tenant smtp.acme.test:587 - acme queued",
            "tenant smtp.globex.test:2525 - globex background",
        ]
    );
    Ok(())
}

#[laravel::test]
async fn invalid_settings_are_refused() -> laravel::Result<()> {
    let (_directory, app, _outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    let error = app
        .scope(async || {
            laravel_tenancy::mail::set_mail(
                acme.id.clone(),
                &MailSettings::new("smtp.acme.test\r\nRCPT TO:<x>", 587),
            )
            .await
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<Error>(),
        Some(Error::InvalidMailSettings(_))
    ));
    Ok(())
}

#[laravel::test]
async fn settings_held_for_a_tenant_the_model_does_not_have_are_not_used() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        laravel_tenancy::mail::set_mail(acme.id.clone(), &MailSettings::new("smtp.acme.test", 587))
            .await?;
        // The tenant as a context captured it, settings included, before its row went away.
        let held = laravel_tenancy::Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap();
        held.clone().delete().await?;
        laravel_tenancy::run(&held, async || {
            mail::to("a@acme.test").send(message("held")).await?;
            mail::to("a@acme.test").send_background(pinned(message("held background")))
        })
        .await??;
        wait_for(&outbox, 1).await;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    let mut sent = take(&outbox);
    sent.sort();
    assert_eq!(sent, ["fallback held", "fallback held background"]);
    Ok(())
}

#[laravel::test]
async fn a_tenant_of_another_model_falls_back_without_failing() -> laravel::Result<()> {
    let (_directory, app, outbox) = setup().await;

    app.scope(async || {
        let customer = laravel::model::create!(Customer {
            id: "initech",
            name: "Initech"
        })
        .await?;
        laravel_tenancy::run(&customer, async || {
            mail::to("c@initech.test").send(message("customer")).await
        })
        .await??;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(take(&outbox), ["fallback customer"]);
    Ok(())
}
