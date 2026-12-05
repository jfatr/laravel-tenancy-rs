//! Per-tenant log files: tenant lines land in the tenant's file, central lines don't, concurrent
//! tenants don't mix, and the `DeleteLogs` pipeline step removes them.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantId, TenantModel, filesystem,
    lifecycle::{PipelineStep, Pipelines},
    logs::{self, TenantLogs},
};
use std::path::Path;
use tracing_subscriber::layer::SubscriberExt;

laravel::db::migrations!(fn migrations = "tests/migrations");

/// Every line of every file in `directory`, as JSON.
fn lines(directory: &Path) -> Vec<serde_json::Value> {
    let Ok(files) = std::fs::read_dir(directory) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    for file in files {
        let path = file.unwrap().path();
        assert_eq!(path.extension().unwrap(), "log", "{}", path.display());
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            lines.push(serde_json::from_str(line).unwrap());
        }
    }
    lines
}

fn messages(lines: &[serde_json::Value]) -> Vec<&str> {
    lines
        .iter()
        .map(|line| line["message"].as_str().unwrap())
        .collect()
}

async fn tenant(name: &str) -> laravel::Result<Tenant> {
    create!(Tenant {
        data: Json(serde_json::json!({ "name": name }))
    })
    .await
}

async fn log_many(tenant: &Tenant, name: &'static str) -> laravel::Result<()> {
    laravel_tenancy::run(tenant, async || {
        for index in 0..20 {
            tracing::info!(index, "{name} {index}");
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// An application whose deleted pipeline runs `DeleteLogs`, migrated.
async fn application(directory: &Path) -> Application {
    application_with_suffix(directory, "tenant").await
}

/// [`application`] with tenant storage directories named `{suffix}{id}`.
async fn application_with_suffix(directory: &Path, suffix: &str) -> Application {
    let suffix = suffix.to_owned();
    let app = Application::configure()
        .for_testing(directory)
        .with_env("APP_URL", "http://support.test")
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.join("app.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(move |config, _| {
            let mut tenancy = TenancyConfig::default()
                .central_domains(["support.test"])
                .pipelines(Pipelines {
                    deleted: vec![PipelineStep::DeleteLogs],
                    ..Pipelines::default()
                });
            tenancy.storage_suffix_base.clone_from(&suffix);
            config.set(tenancy);
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    app
}

#[laravel::test]
async fn tenant_lines_go_to_the_tenants_own_file() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("tenant-logs");
    let sink = TenantLogs::new(&root).level(tracing::level_filters::LevelFilter::DEBUG);
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(sink.clone().layer()));
    let app = application(directory.path()).await;

    let (acme, globex) = app
        .scope(async || Ok::<_, laravel::Error>((tenant("Acme").await?, tenant("Globex").await?)))
        .await?;

    app.scope(async || {
        tracing::info!("central before");
        laravel_tenancy::run(&acme, async || {
            laravel::context::add("user_id", 7);
            // The public context value is diagnostic: overwriting it doesn't move the line.
            laravel::context::add("tenant_id", globex.id.to_string());
            tracing::warn!(order_id = 42, "acme order");
            tracing::trace!("below the level");
            laravel_tenancy::central(async || tracing::info!("central inside acme")).await
        })
        .await??;
        tracing::info!("central after");
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // Two tenants logging at once, each in its own context, interleaved on one thread.
    let (first, second) = tokio::join!(
        app.scope(async || log_many(&acme, "acme").await),
        app.scope(async || log_many(&globex, "globex").await),
    );
    first?;
    second?;

    // Outside the application, the tenant span routes the line.
    tracing::info_span!(target: logs::SPAN_TARGET, logs::SPAN_NAME, tenant_id = %globex.id)
        .in_scope(|| tracing::info!("globex detached"));
    tracing::info!("outside everything");

    logs::flush().unwrap();

    let mut tenant_directories: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    tenant_directories.sort();
    let mut expected = vec![acme.id.to_string(), globex.id.to_string()];
    expected.sort();
    assert_eq!(tenant_directories, expected);

    let acme_lines = lines(&sink.directory(acme.id));
    let mut acme_expected = vec!["acme order".to_owned()];
    acme_expected.extend((0..20).map(|index| format!("acme {index}")));
    assert_eq!(messages(&acme_lines), acme_expected);
    let order = &acme_lines[0];
    assert_eq!(order["level"], "warning");
    assert_eq!(order["tenant_id"], acme.id.to_string());
    assert_eq!(order["fields"]["order_id"], 42);
    assert_eq!(order["context"]["user_id"], 7);
    assert!(order["time"].as_str().unwrap().ends_with('Z'));

    let globex_lines = lines(&sink.directory(globex.id));
    let mut globex_expected: Vec<String> = (0..20).map(|index| format!("globex {index}")).collect();
    globex_expected.push("globex detached".into());
    assert_eq!(messages(&globex_lines), globex_expected);
    assert!(
        globex_lines
            .iter()
            .all(|line| line["tenant_id"] == globex.id.to_string())
    );

    // Deleting the tenant runs `DeleteLogs`.
    app.scope(async || acme.clone().delete().await).await?;
    assert!(!sink.directory(acme.id).exists());
    assert!(sink.directory(globex.id).exists());

    // A deleted tenant's later lines start a new file.
    app.scope(async || {
        laravel_tenancy::run(&globex, async || tracing::info!("globex again")).await
    })
    .await?;
    logs::flush().unwrap();
    assert_eq!(
        messages(&lines(&sink.directory(globex.id))).last(),
        Some(&"globex again")
    );
    Ok(())
}

#[laravel::test]
async fn deleting_the_storage_moves_the_logs_kept_there() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = application(directory.path()).await;
    let sink = TenantLogs::in_tenant_storage(app.config());
    // Two sinks in the storage directory both pause while it moves.
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(sink.clone().layer())
            .with(sink.clone().layer()),
    );
    let acme = app.scope(async || tenant("Acme").await).await?;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || tracing::info!("before")).await?;
        let current = acme.to_current()?;
        laravel::task::spawn_blocking(move || filesystem::delete_tenant_storage(&current))
            .await??;
        laravel_tenancy::run(&acme, async || tracing::info!("after")).await
    })
    .await?;
    logs::flush().unwrap();

    let storage = sink.directory(acme.id);
    let storage = storage.parent().unwrap();
    let entries: Vec<_> = std::fs::read_dir(storage)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(entries, ["logs"]);
    // Both sinks append to the same file.
    assert_eq!(
        messages(&lines(&sink.directory(acme.id))),
        ["after", "after"]
    );
    assert!(
        !storage
            .with_file_name(format!(".{}.deleting", acme.id))
            .exists()
    );
    Ok(())
}

#[laravel::test]
async fn a_storage_directory_with_the_longest_name_is_deleted() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    // With the 36-byte id, the directory's name has the 255 bytes filesystems allow.
    let app = application_with_suffix(directory.path(), &"t".repeat(219)).await;
    let acme = app.scope(async || tenant("Acme").await).await?;
    app.scope(async || {
        let current = acme.to_current()?;
        filesystem::create_tenant_storage(&current)?;
        let path = filesystem::tenant_storage_path(&current);
        assert_eq!(path.file_name().unwrap().len(), 255);
        assert!(path.is_dir());
        filesystem::delete_tenant_storage(&current)?;
        assert!(!path.exists());
        assert!(
            !path
                .with_file_name(format!(".{}.deleting", acme.id))
                .exists()
        );
        Ok::<_, laravel::Error>(())
    })
    .await?;
    Ok(())
}

#[test]
fn tenant_storage_mode_writes_inside_the_tenants_storage_directory() {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .create();
    let config = app.config();
    let tenant: TenantId = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69".parse().unwrap();
    assert_eq!(
        TenantLogs::in_tenant_storage(config).directory(tenant),
        config
            .app
            .base_path
            .join("storage")
            .join(format!("tenant{tenant}"))
            .join("logs")
    );
    assert_eq!(
        TenantLogs::from_config(config).directory(tenant),
        config
            .app
            .base_path
            .join("storage/logs/tenants")
            .join(tenant.to_string())
    );
}
