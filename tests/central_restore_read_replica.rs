//! Central restoration and resolver cache fills with a lagging read replica.
#![allow(missing_docs)]

use laravel::{Application, db::Json, model::create, testing::prelude::*};
use laravel_tenancy::{Domain, Payload, TenancyConfig, Tenant, TenantModel, resolve};

laravel::db::migrations!(fn migrations = "tests/migrations");

async fn setup(cached: bool, columns: bool) -> (tempfile::TempDir, Application) {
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
        .with_env("CACHE_STORE", "memory")
        .with_config(move |config, _| {
            let mut tenancy = TenancyConfig::default().central_domains(["support.test"]);
            tenancy.resolver_cache = cached.then(|| std::time::Duration::from_secs(60));
            if columns {
                tenancy.tenant_column = Some("id".into());
                tenancy.single_domain_column = Some("id".into());
            }
            config.set(tenancy);
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    (directory, app)
}

async fn snapshot(directory: &tempfile::TempDir) -> laravel::Result<()> {
    let replica = directory.path().join("replica.sqlite");
    // The replica is a snapshot taken before the write: it lags behind the writer.
    laravel::db::connection("sqlite")?
        .query(laravel::db::AssertSqlSafe(format!(
            "VACUUM INTO '{}'",
            replica.display()
        )))
        .unprepared()
        .await?;
    Ok(())
}

#[laravel::test]
async fn central_reloads_the_tenant_from_the_writer_with_a_read_replica() -> laravel::Result<()> {
    let (directory, app) = setup(false, false).await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        snapshot(&directory).await?;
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

async fn check_refresh(cached: bool, columns: bool) -> laravel::Result<()> {
    let (directory, app) = setup(cached, columns).await;
    app.scope(async || {
        let mut acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        snapshot(&directory).await?;
        let key = Payload::Key(acme.id.clone());
        let domain = Payload::Domain(acme.id.clone());
        resolve(&key).await?;
        if columns {
            resolve(&domain).await?;
        }
        let mut values = serde_json::Map::new();
        values.insert("tenancy_marker".into(), serde_json::json!("written"));
        acme.write_internal(values).await?;
        laravel_tenancy::invalidate_tenant(&acme.id).await?;
        assert!(
            Tenant::find_tenant(acme.id.clone())
                .await?
                .unwrap()
                .internal("marker")
                .is_none()
        );
        if !cached {
            assert!(resolve(&key).await?.internal("marker").is_none());
            return Ok(());
        }
        for _ in 0..2 {
            assert_eq!(
                resolve(&key).await?.internal("marker"),
                Some(&serde_json::json!("written"))
            );
            if columns {
                assert_eq!(
                    resolve(&domain).await?.internal("marker"),
                    Some(&serde_json::json!("written"))
                );
            }
        }
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn uncached_key_keeps_the_configured_read_connection() -> laravel::Result<()> {
    check_refresh(false, false).await
}

#[laravel::test]
async fn cached_key_refresh_reads_the_writer() -> laravel::Result<()> {
    check_refresh(true, false).await
}

#[laravel::test]
async fn cached_custom_columns_refresh_from_the_writer() -> laravel::Result<()> {
    check_refresh(true, true).await
}

#[laravel::test]
async fn cached_domain_does_not_reappear_after_deletion() -> laravel::Result<()> {
    let (directory, app) = setup(true, false).await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        let domain = laravel::db::connection("sqlite")?
            .transaction(async |_| Domain::create_for(acme.id.clone(), "acme.com").await)
            .await?;
        snapshot(&directory).await?;
        let payload = Payload::Domain("acme.com".into());
        assert_eq!(resolve(&payload).await?.id, acme.id);
        domain.delete().await?;
        assert!(Domain::find_by_domain("acme.com").await?.is_some());
        let error = resolve(&payload).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<laravel_tenancy::Error>(),
            Some(laravel_tenancy::Error::TenantCouldNotBeIdentified(_))
        ));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[laravel::test]
async fn mixed_case_custom_domain_column_skips_the_resolver_cache() -> laravel::Result<()> {
    let (directory, app) = setup(true, true).await;
    app.scope(async || {
        let acme = create!(Tenant {
            data: Json(serde_json::json!({ "name": "Acme" }))
        })
        .await?;
        snapshot(&directory).await?;
        // Fills the cache under the normalized (lowercase) domain key.
        assert_eq!(
            resolve(&Payload::Domain(acme.id.clone())).await?.id,
            acme.id
        );
        // The custom column compares case-sensitively, so no tenant has the uppercase value:
        // the cached lowercase entry must not answer for it.
        let error = resolve(&Payload::Domain(acme.id.to_uppercase()))
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<laravel_tenancy::Error>(),
            Some(laravel_tenancy::Error::TenantCouldNotBeIdentified(_))
        ));
        Ok::<_, laravel::Error>(())
    })
    .await
}
