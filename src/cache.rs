//! Tenant-scoped cache, as stancl/tenancy's `CacheTenancyBootstrapper`.
//!
//! laravel-rust's cache prefix is global, so tenancy adds a cache *driver*: [`TenantAwareStore`]
//! wraps another store and prefixes every key with the current tenant while
//! [`CacheTenancyBootstrapper`] is active. The service provider registers the `tenancy`
//! driver; add a store using it and make that store the default:
//!
//! ```ignore
//! .with_config(|config, _| {
//!     config.cache.stores.insert("tenant".into(), StoreConfig::custom("tenancy").into());
//!     config.cache.default = "tenant".into();
//! })
//! ```
//!
//! The wrapped store is the store named by the custom store's `store` option (`redis` by
//! default). `flush` flushes the whole wrapped store, every tenant included, as v4's prefix
//! bootstrapper does.

use crate::{BoxFuture, CurrentTenant, TenancyBootstrapper};
use laravel::cache::{Repository, Store};
use serde_json::Value;
use std::borrow::Cow;
use std::time::Duration;

const PREFIX: &str = "tenancy.cache_prefix";

/// Prefixes cache keys with the current tenant (`tenancy.cache.prefix`).
#[derive(Debug, Clone)]
pub struct CacheTenancyBootstrapper {
    /// The prefix format; `%tenant%` becomes the tenant's key.
    pub prefix: String,
}

impl Default for CacheTenancyBootstrapper {
    fn default() -> Self {
        Self {
            prefix: "tenant_%tenant%_".into(),
        }
    }
}

impl CacheTenancyBootstrapper {
    /// The bootstrapper's name.
    pub const NAME: &'static str = "cache";
}

impl TenancyBootstrapper for CacheTenancyBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            crate::state::set(PREFIX, self.prefix.replace("%tenant%", &tenant.id));
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            crate::state::forget(PREFIX);
            Ok(())
        })
    }
}

tokio::task_local! {
    static GLOBAL: bool;
}

/// Run `future` against the global cache: [`TenantAwareStore`] doesn't prefix the keys it
/// handles inside it, as v4's `globalCache`. The resolver cache uses it; application code may too.
pub async fn global<F: Future>(future: F) -> F::Output {
    GLOBAL.scope(true, future).await
}

fn is_global() -> bool {
    GLOBAL.try_with(|global| *global).unwrap_or(false)
}

/// The current tenant's cache prefix, while [`CacheTenancyBootstrapper`] is active.
#[must_use]
pub fn prefix() -> Option<String> {
    #[derive(serde::Deserialize)]
    struct CacheState {
        #[serde(rename = "tenancy.cache_prefix")]
        prefix: String,
    }
    laravel::context::Context::current()?;
    crate::state::read::<CacheState>().map(|state| state.prefix)
}

/// A cache store that prefixes keys with the current tenant and delegates to another store.
#[derive(Debug, Clone)]
pub struct TenantAwareStore {
    inner: String,
}

impl TenantAwareStore {
    /// Wrap the store named `inner`.
    #[must_use]
    pub fn new(inner: impl Into<String>) -> Self {
        Self {
            inner: inner.into(),
        }
    }

    fn repository(&self) -> laravel::Result<Repository> {
        laravel::cache::store(&self.inner)
    }

    /// Inside [`global`], keys are never prefixed; everywhere else they get the current
    /// tenant's prefix, whatever their name.
    fn active_prefix() -> Option<String> {
        if is_global() { None } else { prefix() }
    }

    fn key(key: &str) -> Cow<'_, str> {
        match Self::active_prefix() {
            Some(prefix) => Cow::Owned(format!("{prefix}{key}")),
            None => Cow::Borrowed(key),
        }
    }

    /// Store raw JSON text as the JSON value it encodes, so the wrapped store holds the same
    /// representation it would without the wrapper (numbers stay incrementable).
    fn decode(value: &str) -> Value {
        serde_json::from_str(value).unwrap_or_else(|_| Value::String(value.to_owned()))
    }

    fn encode(value: &Value) -> String {
        value.to_string()
    }
}

impl Store for TenantAwareStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let value: Option<Value> = self.repository()?.get(&Self::key(key)).await?;
        Ok(value.as_ref().map(Self::encode))
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        self.repository()?
            .put(&Self::key(key), Self::decode(&value), ttl)
            .await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        self.repository()?
            .add(&Self::key(key), Self::decode(&value), ttl)
            .await
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        self.repository()?.increment(&Self::key(key), by).await
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        self.repository()?
            .increment_or_add(&Self::key(key), by, ttl)
            .await
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        self.repository()?.touch(&Self::key(key), ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let repository = self.repository()?;
        let values: Vec<Option<Value>> = match Self::active_prefix() {
            Some(prefix) => {
                repository
                    .many(keys.iter().map(|key| format!("{prefix}{key}")))
                    .await?
            }
            None => repository.many(keys).await?,
        };
        Ok(values
            .iter()
            .map(|value| value.as_ref().map(Self::encode))
            .collect())
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let prefix = Self::active_prefix();
        let scoped = values.into_iter().map(|(key, value)| {
            let key = match &prefix {
                Some(prefix) => format!("{prefix}{key}"),
                None => key,
            };
            (key, Self::decode(&value))
        });
        self.repository()?.put_many(scoped, ttl).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.repository()?.forget(&Self::key(key)).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        self.repository()?.flush().await
    }
}

const REDIS_PREFIX: &str = "tenancy.redis_prefix";

/// Prefixes Redis keys built with [`redis_key`] (`RedisTenancyBootstrapper`). laravel-rust's Redis
/// connections have no prefix setting, so scoping only covers keys built through the helper.
#[derive(Debug, Clone)]
pub struct RedisTenancyBootstrapper {
    /// The prefix format; `%tenant%` becomes the tenant's key.
    pub prefix: String,
}

impl Default for RedisTenancyBootstrapper {
    fn default() -> Self {
        Self {
            prefix: "tenant_%tenant%_".into(),
        }
    }
}

impl RedisTenancyBootstrapper {
    /// The bootstrapper's name.
    pub const NAME: &'static str = "redis";
}

impl TenancyBootstrapper for RedisTenancyBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            crate::state::set(REDIS_PREFIX, self.prefix.replace("%tenant%", &tenant.id));
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            crate::state::forget(REDIS_PREFIX);
            Ok(())
        })
    }
}

/// `key` with the current tenant's Redis prefix, while [`RedisTenancyBootstrapper`] is active.
#[must_use]
pub fn redis_key(key: &str) -> String {
    #[derive(serde::Deserialize)]
    struct RedisState {
        #[serde(rename = "tenancy.redis_prefix")]
        prefix: String,
    }
    match laravel::context::Context::current().and_then(|_| crate::state::read::<RedisState>()) {
        Some(state) => format!("{}{key}", state.prefix),
        None => key.to_owned(),
    }
}
