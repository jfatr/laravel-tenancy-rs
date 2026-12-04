//! Cloned tenant routes honour a configured path parameter.

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, Tenant};

laravel::db::migrations!(fn migrations = "tests/migrations");

async fn whoami() -> String {
    laravel_tenancy::tenant_id().map_or_else(|| "central".to_owned(), |id| id.to_string())
}

#[laravel::test]
async fn cloned_routes_use_the_configured_path_parameter() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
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
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            let mut tenancy = TenancyConfig::default().central_domains(["support.test"]);
            tenancy.path_parameter = "team".into();
            config.set(tenancy);
        })
        .with_migrations(migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                laravel_tenancy::routes::clone_routes_as_tenant(route, "team", |route| {
                    route.get("/cloned", whoami);
                });
            });
        })
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let acme = app
        .scope(async || {
            create!(Tenant {
                data: Json(serde_json::json!({ "name": "Acme" }))
            })
            .await
        })
        .await?;
    let id = acme.id.to_string();
    app.get(format!("http://support.test/{id}/cloned"))
        .await
        .assert_see(&id);
    Ok(())
}
