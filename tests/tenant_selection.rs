//! Selecting tenants by id (`TenantModelHandle::only`, `select`), whatever the number of ids.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, Tenant, TenantId, TenantModelHandle};

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

fn application(directory: &std::path::Path) -> Application {
    Application::configure()
        .for_testing(directory)
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.join("central.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(TenancyConfig::default().central_domains(["support.test"]));
        })
        .with_migrations(central_migrations())
        .create()
}

#[laravel::test]
async fn only_selects_tenants_from_more_ids_than_sqlite_binds_at_once() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path());
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    let selected = app
        .scope(async || {
            let tenant = create!(Tenant {
                data: Json(serde_json::json!({ "name": "Acme" }))
            })
            .await?;
            // SQLite binds at most 32 766 parameters in one statement.
            let mut ids: Vec<TenantId> = (1..=32_767).map(|n: u32| n.to_string()).collect();
            ids.push(tenant.id.clone());
            let selected = TenantModelHandle::with_pending::<Tenant>()
                .only(&ids, false)
                .await?;
            Ok::<_, laravel::Error>((tenant.id, selected))
        })
        .await?;
    let (id, selected) = selected;
    assert_eq!(
        selected
            .iter()
            .map(|tenant| tenant.id.clone())
            .collect::<Vec<_>>(),
        vec![id]
    );
    Ok(())
}

#[laravel::test]
async fn select_leaves_out_the_excluded_keys_in_the_query() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path());
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        for id in ["acme", "globex"] {
            create!(Tenant {
                id: id,
                data: Json(serde_json::json!({ "name": id }))
            })
            .await?;
        }
        let model = TenantModelHandle::with_pending::<Tenant>();
        let ids = |tenants: Vec<laravel_tenancy::CurrentTenant>| {
            tenants
                .into_iter()
                .map(|tenant| tenant.id)
                .collect::<Vec<_>>()
        };
        let acme = ["acme".to_owned()];
        assert_eq!(ids(model.select(None, &acme, false).await?), ["globex"]);
        let both = ["acme".to_owned(), "globex".to_owned()];
        assert_eq!(
            ids(model.select(Some(&both), &acme, false).await?),
            ["globex"]
        );
        assert_eq!(ids(model.select(Some(&both), &[], false).await?), both);
        Ok::<_, laravel::Error>(())
    })
    .await
}
