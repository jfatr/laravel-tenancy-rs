//! The `testing` feature: test tenants, their databases and requests made as a tenant.
#![allow(missing_docs)]

use laravel::{
    Application,
    db::Json,
    http,
    model::{create, model},
    testing::prelude::*,
    time::Timestamp,
};
use laravel_tenancy::{
    InitializeTenancy, TenancyConfig, Tenant, TenantModel,
    database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
    lifecycle::{PipelineStep, Pipelines},
    testing::{
        self, TenantCommands, TenantRequest, TestTenants, assert_central, assert_tenant,
        ensure_tenant_database, fake_tenant, with_test_tenants,
    },
};
use std::path::Path;
use tempfile::TempDir;

laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

mod tenant_schema {
    use laravel::db::AnyTransaction;

    pub async fn create_notes(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
                table.timestamps();
            })
            .await
    }

    pub async fn drop_notes(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
        tx.schema().drop("notes").await
    }
}

#[model]
pub struct Note {
    pub id: i64,
    pub body: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

async fn notes() -> laravel::Result<http::Json<Vec<String>>> {
    let notes = Note::query().order_by(Note::id).get().await?;
    Ok(http::Json(
        notes.into_iter().map(|note| note.body).collect(),
    ))
}

fn application(directory: &TempDir, seed: bool) -> Application {
    let tenants = directory.path().join("tenants");
    Application::configure()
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
            providers.add(testing::service_provider());
        })
        .with_config(move |config, _| {
            let migrations = laravel_tenancy::tenant_migrations! {
                "2026_12_01_000000_create_notes" => tenant_schema::create_notes, down = tenant_schema::drop_notes;
            };
            let mut created = vec![PipelineStep::CreateDatabase, PipelineStep::MigrateDatabase];
            if seed {
                created.push(PipelineStep::SeedDatabase);
            }
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(DatabaseTenancyBootstrapper::default())
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(tenants.clone()),
                        ..DatabaseTenancyConfig::default()
                            .migrations(migrations)
                            .seeder(|| async {
                                create!(Note { body: "seeded" }).await?;
                                Ok(())
                            })
                    })
                    .pipelines(Pipelines {
                        created,
                        // No `DeleteDatabase`, as in the reference app: deleting a row must not drop data.
                        deleted: vec![PipelineStep::DeleteDomains],
                        ..Pipelines::default()
                    }),
            );
        })
        .with_migrations(central_migrations())
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .middleware(InitializeTenancy::by_domain_or_subdomain())
                    .group(|route| {
                        route.get("/notes", notes);
                    });
                route
                    .middleware(InitializeTenancy::by_request_data())
                    .group(|route| {
                        route.get("/api/notes", notes);
                    });
            });
        })
        .create()
}

async fn setup(seed: bool) -> (TempDir, Application) {
    let directory = tempfile::tempdir().unwrap();
    let app = application(&directory, seed);
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

fn tenant_files(directory: &Path) -> usize {
    std::fs::read_dir(directory.join("tenants")).map_or(0, Iterator::count)
}

#[laravel::test]
async fn test_tenants_are_reachable_and_cleaned_up() -> laravel::Result<()> {
    let (directory, app) = setup(false).await;

    let (acme, globex) = app
        .scope(async || {
            let mut tenants = TestTenants::new();
            let acme = tenants
                .create_with_domains(serde_json::json!({ "name": "Acme" }), ["acme"])
                .await?;
            let globex = tenants
                .create_with_domains(serde_json::json!({ "name": "Globex" }), ["globex.com"])
                .await?;
            assert_eq!(tenants.ids(), [acme.id(), globex.id()]);
            assert_eq!(acme.hosts(), ["acme.support.test"]);
            assert_eq!(globex.url("notes"), "http://globex.com/notes");
            assert!(
                acme.model.internal("db_name").is_some(),
                "the model is fresh"
            );

            acme.run(async || {
                assert_tenant(acme.id());
                create!(Note { body: "acme note" }).await
            })
            .await??;
            assert_central();
            Ok::<_, laravel::Error>(((acme, tenants), globex))
        })
        .await?;
    let (acme, tenants) = acme;
    assert_eq!(tenant_files(directory.path()), 2);

    // By host, by subdomain host header, and by the request-data header.
    app.get(acme.url("/notes"))
        .await
        .assert_ok()
        .assert_json(serde_json::json!(["acme note"]));
    app.get("/notes")
        .on_tenant_host(&globex)
        .await
        .assert_ok()
        .assert_json(serde_json::json!([]));
    app.get("http://support.test/api/notes")
        .for_tenant(acme.id())
        .await
        .assert_ok()
        .assert_json(serde_json::json!(["acme note"]));

    app.scope(async || tenants.cleanup().await).await?;

    app.scope(async || {
        assert_eq!(Tenant::query().count().await?, 0);
        assert_eq!(laravel_tenancy::Domain::query().count().await?, 0);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    assert_eq!(
        tenant_files(directory.path()),
        0,
        "the databases are dropped although the deleted pipeline keeps them"
    );
    Ok(())
}

#[laravel::test]
async fn untracked_tenant_databases_are_dropped_too() -> laravel::Result<()> {
    let (directory, app) = setup(false).await;
    app.scope(async || {
        // A tenant the code under test creates; nobody tracks it, and deleting its row keeps
        // its database (no `DeleteDatabase` step).
        let stray = create!(Tenant {
            data: Json(serde_json::json!({ "name": "stray" }))
        })
        .await?;
        stray.delete().await?;
        assert_eq!(tenant_files(directory.path()), 1);

        let dropped = testing::drop_created_databases().await?;
        assert_eq!(dropped.len(), 1);
        assert_eq!(tenant_files(directory.path()), 0);
        assert_eq!(testing::drop_created_databases().await?.len(), 0);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn with_test_tenants_cleans_up_after_a_failing_body() -> laravel::Result<()> {
    let (directory, app) = setup(false).await;
    let outcome: laravel::Result<()> = app
        .scope(async || {
            with_test_tenants(async |tenants| {
                tenants.create(serde_json::Value::Null).await?;
                Err(laravel::abort_with(500, "the body failed"))
            })
            .await
        })
        .await;
    assert!(outcome.is_err());
    assert_eq!(tenant_files(directory.path()), 0);
    app.scope(async || {
        assert_eq!(Tenant::query().count().await?, 0);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn tracked_tenants_from_the_code_under_test_are_deleted() -> laravel::Result<()> {
    let (directory, app) = setup(false).await;
    app.scope(async || {
        with_test_tenants(async |tenants| {
            let tenant = create!(Tenant {
                data: Json(serde_json::json!({}))
            })
            .await?;
            let mut tracked = tenants.track(&tenant)?;
            tracked.add_domain("tracked.com").await?;
            assert_eq!(tracked.host(), "tracked.com");
            Ok(())
        })
        .await?;
        assert_eq!(Tenant::query().count().await?, 0);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    assert_eq!(tenant_files(directory.path()), 0);
    Ok(())
}

#[laravel::test]
async fn ensure_tenant_database_builds_a_missing_database_once() -> laravel::Result<()> {
    let (directory, app) = setup(true).await;
    app.scope(async || {
        let tenant = laravel::model::without_events(async {
            create!(Tenant {
                data: Json(serde_json::json!({ "name": "fixture" }))
            })
            .await
        })
        .await?;
        let current = Tenant::find_tenant(tenant.id)
            .await?
            .unwrap()
            .to_current()?;
        assert_eq!(tenant_files(directory.path()), 0, "no pipeline ran");

        assert!(ensure_tenant_database(&current, true).await?);
        let current = Tenant::find_tenant(tenant.id)
            .await?
            .unwrap()
            .to_current()?;
        assert!(!ensure_tenant_database(&current, true).await?);
        let count =
            laravel_tenancy::run_current(current, async || Note::query().count().await).await??;
        assert_eq!(count, 1, "seeded once");
        assert_eq!(testing::drop_created_databases().await?.len(), 1);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn tenant_commands_can_target_test_tenants() -> laravel::Result<()> {
    let (_directory, app) = setup(false).await;
    let (acme, globex) = app
        .scope(async || {
            // Left in place: the temporary directory goes with the test.
            let mut tenants = TestTenants::new();
            let acme = tenants.create(serde_json::json!({})).await?;
            let globex = tenants.create(serde_json::json!({})).await?;
            Ok::<_, laravel::Error>((acme.id(), globex.id()))
        })
        .await?;
    app.command_for_tenants("tenants:list", [acme])
        .await
        .assert_successful()
        .assert_output_contains(&acme.to_string())
        .assert_output_missing(&globex.to_string());
    app.command_for_tenants("tenants:list", [])
        .await
        .assert_successful()
        .assert_output_contains(&globex.to_string());
    Ok(())
}

#[test]
fn fake_tenants_need_no_application() {
    let tenant = fake_tenant(serde_json::json!({ "name": "Acme" }));
    assert_eq!(tenant.get_str("name"), Some("Acme"));
    assert_ne!(tenant.id, fake_tenant(serde_json::Value::Null).id);
}
