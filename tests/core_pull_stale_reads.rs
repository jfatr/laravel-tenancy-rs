//! Pulling a pending tenant ends, and hands out each tenant once, when its reads are stale: a
//! read replica that lags behind, or a transaction whose snapshot is older than another pull.
#![cfg(any(feature = "database-sqlite", feature = "database-mysql"))]
#![allow(missing_docs)]

use laravel::{Application, testing::prelude::*};
use laravel_tenancy::{TenancyConfig, Tenant, pending::pull_pending};
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(20);

#[cfg(feature = "database-sqlite")]
mod sqlite {
    use super::*;

    laravel::db::migrations!(fn migrations = "tests/migrations");

    #[laravel::test]
    async fn a_lagging_replica_never_hides_the_next_pending_tenant() -> laravel::Result<()> {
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
            for _ in 0..2 {
                Tenant::create_pending(serde_json::json!({})).await?;
            }
            // The replica stays as it was before the pulls.
            laravel::db::connection("sqlite")?
                .query(laravel::db::AssertSqlSafe(format!(
                    "VACUUM INTO '{}'",
                    replica.display()
                )))
                .unprepared()
                .await?;
            let pull = async || {
                laravel::task::timeout(LIMIT, pull_pending::<Tenant>())
                    .await
                    .expect("the pull never ends")
            };
            let first = pull().await?.expect("a pending tenant");
            let second = pull().await?.expect("the other pending tenant");
            assert_ne!(first.id, second.id);
            assert_eq!(pull().await?, None);
            Ok::<_, laravel::Error>(())
        })
        .await
    }
}

/// ```sh
/// TENANCY_TEST_MYSQL_URL=mysql://root@127.0.0.1/tenancy_central \
///   cargo test --features database-mysql --test core_pull_stale_reads -- --ignored
/// ```
#[cfg(feature = "database-mysql")]
mod mysql {
    use super::*;

    laravel::db::migrations!(fn migrations = "tests/postgres_migrations");

    /// MySQL's REPEATABLE READ: the transaction keeps seeing as pending a tenant that another
    /// connection pulled, while its own claim sees that it is gone.
    #[laravel::test]
    #[ignore = "needs TENANCY_TEST_MYSQL_URL"]
    async fn a_pull_in_an_older_snapshot_takes_the_next_tenant() -> laravel::Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let url = std::env::var("TENANCY_TEST_MYSQL_URL").expect("TENANCY_TEST_MYSQL_URL");
        let app = Application::configure()
            .for_testing(directory.path())
            .with_env("APP_URL", "http://support.test")
            .with_env("DB_CONNECTION", "mysql")
            .with_env("DATABASE_URL", url)
            .with_providers(|providers| {
                providers.add(laravel_tenancy::service_provider());
            })
            .with_config(|config, _| {
                config.set(TenancyConfig::default().central_domains(["support.test"]));
            })
            .with_migrations(migrations())
            .create();
        app.command("migrate:fresh --no-interaction --force")
            .await
            .assert_successful();

        app.scope(async || {
            let first = Tenant::create_pending(serde_json::json!({})).await?;
            let second = Tenant::create_pending(serde_json::json!({})).await?;
            let central =
                laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
            Box::pin(central.transaction(async |_| {
                // The snapshot starts here, with both tenants pending.
                assert_eq!(Tenant::query().count().await?, 2);
                let taken = central
                    .clone()
                    .outside_transaction()
                    .table("tenants")
                    .filter(laravel::db::col("id").eq(first.id))
                    .update(laravel::db::values! { pending_since: None::<String> })
                    .await?;
                assert_eq!(taken, 1);
                let pulled = laravel::task::timeout(LIMIT, pull_pending::<Tenant>())
                    .await
                    .expect("the pull never ends")?;
                assert_eq!(pulled.map(|tenant| tenant.id), Some(second.id));
                let none = laravel::task::timeout(LIMIT, pull_pending::<Tenant>())
                    .await
                    .expect("the pull never ends")?;
                assert_eq!(none, None);
                Ok(())
            }))
            .await
        })
        .await
    }
}
