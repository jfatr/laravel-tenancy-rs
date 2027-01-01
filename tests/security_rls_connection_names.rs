//! A tenant's row-level security connection never takes the place of a connection of the
//! application. It is refused before anything connects, so no PostgreSQL server is needed.
#![cfg(all(feature = "database-sqlite", feature = "database-postgres"))]
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant,
    database::connection_fingerprint,
    rls::{PostgresRlsBootstrapper, RlsConfig},
};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

#[laravel::test]
async fn a_key_cant_replace_a_connection_named_like_its_rls_connection() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("central.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            let mut tenancy = TenancyConfig::default()
                .central_domains(["support.test"])
                .bootstrapper(PostgresRlsBootstrapper);
            tenancy.rls = RlsConfig {
                username: Some("tenancy_rls".into()),
                password: Some("secret".into()),
                ..RlsConfig::default()
            };
            config.set(tenancy);
        })
        .with_migrations(central_migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app.scope(async || {
        let manager = laravel::db::manager();
        let own = manager.configuration("sqlite")?;
        manager.add_connection("rls_tenant_eu", own.clone());
        let eu = create!(Tenant {
            id: "eu",
            data: Json(serde_json::json!({}))
        })
        .await?;
        let error = laravel_tenancy::run(&eu, async || ()).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("`rls_tenant_eu` is a connection of the application"),
            "{error}"
        );
        assert_eq!(
            connection_fingerprint(&manager.configuration("rls_tenant_eu")?),
            connection_fingerprint(&own)
        );
        Ok(())
    })
    .await
}
