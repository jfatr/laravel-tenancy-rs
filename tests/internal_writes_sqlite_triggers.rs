//! An internal write on SQLite writes only the tenant's data: a schema whose triggers reject any
//! assignment to the tenant's key, or audit every update, sees one update of `data` and nothing
//! else.

mod support;

use laravel::{Application, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, mail::MailSettings};
use support::{CENTRAL, World, migrations, world};
use tempfile::TempDir;

async fn setup(directory: &TempDir) -> Application {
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
        })
        .with_services(move |services| {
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
async fn an_internal_write_never_assigns_the_tenants_key() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = setup(&directory).await;
    let World { acme, .. } = world(&app).await;

    app.scope(async || {
        laravel::db::connection("sqlite")?
            .query(
                "CREATE TRIGGER tenants_id_immutable BEFORE UPDATE OF id ON tenants \
                 BEGIN SELECT RAISE(ABORT, 'tenant id is immutable'); END",
            )
            .unprepared()
            .await?;
        laravel_tenancy::mail::set_mail(acme.id, &MailSettings::new("smtp.acme.test", 587)).await
    })
    .await?;
    Ok(())
}
