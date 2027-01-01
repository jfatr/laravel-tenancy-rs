//! The `tenancy` cache store passes values to the wrapped store and back unchanged.
#![allow(missing_docs)]

use laravel::{Application, cache::Store, config::cache::StoreConfig, testing::prelude::*};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantAwareStoreSettings,
    cache::{CacheTenancyBootstrapper, TenantAwareStore},
};
use std::time::Duration;

laravel::db::migrations!(fn migrations = "tests/migrations");

const TTL: Duration = Duration::from_secs(60);

#[laravel::test]
async fn values_keep_their_text_and_type_in_the_wrapped_store() -> laravel::Result<()> {
    let directory = tempfile::tempdir()?;
    let app = Application::configure()
        .for_testing(directory.path())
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
            config.set(TenancyConfig::default().bootstrapper(CacheTenancyBootstrapper::default()));
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        let acme = laravel::model::create!(Tenant {
            data: laravel::db::Json(serde_json::json!({}))
        })
        .await?;
        laravel_tenancy::run(&acme, async || {
            let store = TenantAwareStore::new("memory");
            let texts = [
                "null",
                "true",
                "18446744073709551615",
                "-0.5",
                "1.0",
                r#""caf\u00e9 \"quoted\"""#,
                r#"{"z":1,"a":[{},[],null,"x"]}"#,
            ];
            for text in texts {
                store.put("one", text.to_owned(), TTL).await?;
                assert_eq!(store.get("one").await?.as_deref(), Some(text));
            }
            // Text that isn't JSON is kept as a string.
            store.put("one", "not json".to_owned(), TTL).await?;
            assert_eq!(store.get("one").await?.as_deref(), Some(r#""not json""#));

            let keys: Vec<String> = (0..texts.len()).map(|at| format!("many-{at}")).collect();
            let values = keys.iter().cloned().zip(texts.map(str::to_owned)).collect();
            store.put_many(values, TTL).await?;
            let read = store.many(&keys).await?;
            assert_eq!(
                read.iter().map(Option::as_deref).collect::<Vec<_>>(),
                texts.map(Some)
            );

            // A number stays a number in the wrapped store.
            assert!(store.add("hits", "5".to_owned(), TTL).await?);
            assert!(!store.add("hits", "9".to_owned(), TTL).await?);
            assert_eq!(store.increment("hits", 2).await?, Some(7));
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}
