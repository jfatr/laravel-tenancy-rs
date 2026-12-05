//! The tenant `central` restores is reloaded from the central connection's writer, so a write
//! made inside `central` survives the restore even when reads go to a lagging replica.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, Tenant, TenantModel};

laravel::db::migrations!(fn migrations = "tests/migrations");

#[laravel::test]
async fn central_reloads_the_tenant_from_the_writer_with_a_read_replica() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let replica = directory.path().join("replica.sqlite");
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("app.sqlite").display()
            ),
        )
        .with_env(
            "DB_READ_HOSTS",
            format!("sqlite://{}?mode=ro", replica.display()),
        )
        // Not sticky: the write inside `central` doesn't send later reads to the writer.
        .with_env("DB_STICKY", "false")
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        // The replica is a snapshot taken before the write: it lags behind the writer.
        laravel::db::connection("sqlite")?
            .query(laravel::db::sqlx::AssertSqlSafe(format!(
                "VACUUM INTO '{}'",
                replica.display()
            )))
            .unprepared()
            .await?;
        laravel_tenancy::initialize(&acme).await?;

        laravel_tenancy::central(async || {
            let mut tenant = Tenant::find_tenant(acme.id).await?.unwrap();
            let mut values = serde_json::Map::new();
            values.insert("tenancy_marker".into(), serde_json::json!("written"));
            tenant.write_internal(values).await
        })
        .await??;

        let restored = laravel_tenancy::current().expect("the tenant was not restored");
        assert_eq!(
            restored.internal("marker"),
            Some(&serde_json::json!("written")),
            "the restored tenant was read from the lagging replica"
        );
        Ok::<_, laravel::Error>(())
    })
    .await
}
