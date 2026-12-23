//! The `tenancy` cache store keeps every application key of a tenant apart from other tenants.
#![allow(missing_docs)]

use laravel::{
    Application,
    config::cache::StoreConfig,
    db::Json,
    model::create,
    rate_limit::{self, Limit},
    testing::prelude::*,
    time::ToSpan,
};
use laravel_tenancy::{
    TenancyConfig, Tenant, TenantAwareStoreSettings, cache::CacheTenancyBootstrapper,
};

laravel::db::migrations!(fn migrations = "tests/migrations");

/// An application with the `tenant` cache store over `memory`, and `default_store` as the default.
async fn tenant_app(default_store: &'static str) -> (tempfile::TempDir, Application) {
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
        .with_config(move |config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .bootstrapper(CacheTenancyBootstrapper::default()),
            );
            config.cache.add_store(
                "tenant",
                StoreConfig::custom("tenancy").settings(TenantAwareStoreSettings {
                    store: "memory".into(),
                }),
            );
            config.cache.default = default_store.into();
            config.cache.prefix = String::new();
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    (directory, app)
}

async fn tenant(name: &str) -> laravel::Result<Tenant> {
    create!(Tenant {
        data: Json(serde_json::json!({ "name": name }))
    })
    .await
}

#[laravel::test]
async fn application_keys_with_any_name_are_prefixed_per_tenant_without_a_cache_prefix()
-> laravel::Result<()> {
    let (_directory, app) = tenant_app("tenant").await;
    app.scope(async || {
        let (acme, globex) = (tenant("Acme").await?, tenant("Globex").await?);
        laravel_tenancy::run(&acme, async || {
            laravel::cache::put("_tenancy_reports", "acme report", 5.minutes()).await
        })
        .await??;
        let seen = laravel_tenancy::run(&globex, async || {
            laravel::cache::get::<String>("_tenancy_reports").await
        })
        .await??;
        assert_eq!(seen, None);
        Ok::<_, laravel::Error>(())
    })
    .await
}

/// laravel-rust gives no public way to take the wrapped store's locks for a given owner, or to
/// compare and swap in it.
#[laravel::test]
async fn the_tenancy_store_refuses_locks_and_rate_limits() -> laravel::Result<()> {
    let (_directory, app) = tenant_app("tenant").await;
    app.scope(async || {
        let acme = tenant("Acme").await?;
        laravel_tenancy::run(&acme, async || {
            let lock = laravel::cache::lock("reports", 1.minute())?;
            let error = lock.acquire().await.unwrap_err();
            assert!(error.to_string().contains("no locks"), "{error}");
            let error = rate_limit::attempt("messages", Limit::per_minute(1))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("can't rate limit"), "{error}");
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}

/// The README's setup for an application that needs locks or rate limits: the `tenant` store by
/// name for tenant data, and the tenant's key in the names of its locks and limits.
#[laravel::test]
async fn beside_a_plain_default_store_tenants_have_their_own_values_locks_and_limits()
-> laravel::Result<()> {
    let (_directory, app) = tenant_app("memory").await;
    app.scope(async || {
        let (acme, globex) = (tenant("Acme").await?, tenant("Globex").await?);
        for tenant in [&acme, &globex] {
            laravel_tenancy::run(tenant, async || {
                let scoped = laravel::cache::store("tenant")?;
                assert_eq!(scoped.get::<String>("report").await?, None);
                scoped.put("report", &tenant.id, 5.minutes()).await?;

                let name = format!("{}:reports", tenant.id);
                assert!(laravel::cache::lock(&name, 1.minute())?.acquire().await?);
                assert!(!laravel::cache::lock(&name, 1.minute())?.acquire().await?);
                let once = Limit::per_minute(1);
                assert!(rate_limit::attempt(&name, once).await?.is_ok());
                assert!(rate_limit::attempt(&name, once).await?.is_err());
                Ok::<_, laravel::Error>(())
            })
            .await??;
        }
        Ok(())
    })
    .await
}

/// One call the tenancy store made on the store it wraps: the operation and the keys it got.
type Calls = std::sync::Arc<std::sync::Mutex<Vec<(&'static str, Vec<String>)>>>;

/// A memory store that records every call, so a test sees which operation reached it and with
/// which keys.
struct RecordingStore {
    inner: laravel::cache::MemoryStore,
    calls: Calls,
}

impl RecordingStore {
    fn record(&self, operation: &'static str, keys: impl IntoIterator<Item = impl Into<String>>) {
        self.calls
            .lock()
            .unwrap()
            .push((operation, keys.into_iter().map(Into::into).collect()));
    }
}

impl laravel::cache::Store for RecordingStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        self.record("get", [key]);
        self.inner.get(key).await
    }

    async fn put(&self, key: &str, value: String, ttl: std::time::Duration) -> laravel::Result<()> {
        self.record("put", [key]);
        self.inner.put(key, value, ttl).await
    }

    async fn add(
        &self,
        key: &str,
        value: String,
        ttl: std::time::Duration,
    ) -> laravel::Result<bool> {
        self.record("add", [key]);
        self.inner.add(key, value, ttl).await
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        self.record("increment", [key]);
        self.inner.increment(key, by).await
    }

    async fn increment_or_add(
        &self,
        key: &str,
        by: i64,
        ttl: std::time::Duration,
    ) -> laravel::Result<i64> {
        self.record("increment_or_add", [key]);
        self.inner.increment_or_add(key, by, ttl).await
    }

    async fn touch(&self, key: &str, ttl: std::time::Duration) -> laravel::Result<bool> {
        self.record("touch", [key]);
        self.inner.touch(key, ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        self.record("many", keys.iter().cloned());
        self.inner.many(keys).await
    }

    async fn put_many(
        &self,
        values: Vec<(String, String)>,
        ttl: std::time::Duration,
    ) -> laravel::Result<()> {
        self.record("put_many", values.iter().map(|(key, _)| key.clone()));
        self.inner.put_many(values, ttl).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.record("forget", [key]);
        self.inner.forget(key).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        self.record("flush", std::iter::empty::<String>());
        self.inner.flush().await
    }
}

/// An application whose `recording` cache store writes every call to `calls`.
fn recording_app(calls: &Calls) -> Application {
    let recorded = calls.clone();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(|config, _| {
            config
                .cache
                .add_store("recording", StoreConfig::custom("recording"));
            config.cache.prefix = String::new();
        })
        .with_services(move |services| {
            let calls = recorded.clone();
            services
                .cache()
                .extend("recording", move |_app, _definition| {
                    let calls = calls.clone();
                    async move {
                        Ok(RecordingStore {
                            inner: laravel::cache::MemoryStore::default(),
                            calls,
                        })
                    }
                });
        })
        .create()
}

#[tokio::test]
async fn short_lifetimes_and_batches_reach_only_the_active_namespace() -> laravel::Result<()> {
    use laravel::cache::Store;
    use laravel_tenancy::{
        CurrentTenant, TenancyBootstrapper,
        cache::{RedisTenancyBootstrapper, TenantAwareStore, global, redis_key},
    };
    use std::time::Duration;

    let calls = Calls::default();
    let app = recording_app(&calls);
    // The entries live 500 ms on the application's clock: stop it, so they cannot expire before
    // the assertions read them, and move it to check the exact lifetime.
    app.freeze_time();
    let take = || std::mem::take(&mut *calls.lock().unwrap());
    let call = |operation: &'static str, keys: &[&str]| {
        (
            operation,
            keys.iter().map(|key| (*key).to_owned()).collect::<Vec<_>>(),
        )
    };
    app.scope(async || {
        let bootstrapper = CacheTenancyBootstrapper::default();
        let store = TenantAwareStore::new("recording");
        let ttl = Duration::from_millis(500);
        let keys = ["b", "missing", "a", "b"].map(str::to_owned);
        let acme = CurrentTenant::new("acme".into(), serde_json::json!({}));
        let other = CurrentTenant::new("other".into(), serde_json::json!({}));
        bootstrapper.bootstrap(&acme).await?;
        let prefix = laravel_tenancy::cache::prefix().expect("acme's cache prefix");
        let scoped = |key: &str| format!("{prefix}{key}");
        laravel_tenancy::state::set("unrelated", vec![42; 256]);
        RedisTenancyBootstrapper {
            prefix: "redis:%tenant%:".into(),
        }
        .bootstrap(&acme)
        .await?;
        assert_eq!(redis_key("x"), "redis:acme:x");
        assert_eq!(store.increment_or_add("counter", 3, ttl).await?, 3);
        assert_eq!(store.increment_or_add("counter", 4, ttl).await?, 7);
        let counter = scoped("counter");
        assert_eq!(
            take(),
            vec![
                call("increment_or_add", &[&counter]),
                call("increment_or_add", &[&counter]),
            ]
        );
        store.put("one", "1".into(), ttl).await?;
        assert_eq!(store.get("one").await?.as_deref(), Some("1"));
        assert!(store.add("two", "2".into(), ttl).await?);
        assert!(store.touch("two", ttl).await?);
        assert_eq!(store.get("two").await?.as_deref(), Some("2"));
        take();
        store
            .put_many(
                vec![("a".into(), "3".into()), ("b".into(), r#""hello""#.into())],
                ttl,
            )
            .await?;
        assert_eq!(
            take(),
            vec![call("put_many", &[&scoped("a"), &scoped("b")])]
        );
        assert_eq!(store.increment("a", 1).await?, Some(4));
        let expected = vec![
            Some(r#""hello""#.into()),
            None,
            Some("4".into()),
            Some(r#""hello""#.into()),
        ];
        take();
        assert_eq!(store.many(&keys).await?, expected);
        let scoped_keys = keys.each_ref().map(|key| scoped(key));
        let scoped_keys = scoped_keys.each_ref().map(String::as_str);
        assert_eq!(take(), vec![call("many", &scoped_keys)]);
        assert_eq!(global(store.many(&keys)).await?, vec![None; 4]);
        assert_eq!(take(), vec![call("many", &["b", "missing", "a", "b"])]);
        global(store.put_many(vec![("a".into(), "8".into())], ttl)).await?;
        assert_eq!(take(), vec![call("put_many", &["a"])]);
        assert_eq!(global(store.get("a")).await?.as_deref(), Some("8"));
        assert_eq!(store.get("a").await?.as_deref(), Some("4"));
        assert_eq!(global(store.get("counter")).await?, None);
        bootstrapper.bootstrap(&other).await?;
        assert_eq!(store.many(&keys).await?, vec![None; 4]);
        assert_eq!(store.get("counter").await?, None);
        bootstrapper.bootstrap(&acme).await?;
        assert_eq!(store.many(&keys).await?, expected);
        assert_eq!(store.get("counter").await?.as_deref(), Some("7"));
        app.travel(Duration::from_millis(499));
        assert_eq!(store.get("one").await?.as_deref(), Some("1"));
        app.travel(Duration::from_millis(1));
        assert_eq!(store.get("one").await?, None);
        Ok(())
    })
    .await
}
