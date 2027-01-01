//! Tenant-scoped cache, as stancl/tenancy's `CacheTenancyBootstrapper`.
//!
//! laravel-rust's cache prefix is global, so tenancy adds a cache *driver*: [`TenantAwareStore`]
//! wraps another store and prefixes every key with the current tenant while
//! [`CacheTenancyBootstrapper`] is active. The service provider registers the `tenancy`
//! driver; add a store using it, and use it as `laravel::cache::store("tenant")`:
//!
//! ```ignore
//! .with_config(|config, _| {
//!     config.cache.add_store("tenant", StoreConfig::custom("tenancy"));
//! })
//! ```
//!
//! It can also be the default store (`config.cache.default = "tenant".into()`), in an application
//! that needs no locks or rate limits from the default store: see [`TenantAwareStore`].
//!
//! The wrapped store is the store named by the custom store's `store` option (`redis` by
//! default). `flush` flushes the whole wrapped store, every tenant included, as v4's prefix
//! bootstrapper does.

use crate::{BoxFuture, CurrentTenant, Error, TenancyBootstrapper};
use laravel::cache::{Repository, Store};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::future::ready;
use std::time::Duration;

const PREFIX: &str = "tenancy.cache_prefix";

/// Prefixes cache keys with the current tenant (`tenancy.cache.prefix`).
#[derive(Debug, Clone)]
pub struct CacheTenancyBootstrapper {
    /// The prefix format; `%tenant%` becomes the tenant's key. In the key, the character that
    /// follows `%tenant%` and `%` are percent-encoded, so no tenant's prefix begins with
    /// another's: with the default format, the tenant `a_b` gets `tenant_a%5Fb_`. A format where
    /// nothing, or a `%`, follows `%tenant%` gets a `_` there.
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
            crate::state::set(PREFIX, tenant_prefix(&self.prefix, &tenant.id));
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

/// `format` for the tenant with key `id`. Without the encoding, the tenant `a`'s cache key `b_x`
/// would be the tenant `a_b`'s `x`.
fn tenant_prefix(format: &str, id: &str) -> String {
    use std::fmt::Write as _;
    let Some((start, rest)) = format.split_once("%tenant%") else {
        return format.to_owned();
    };
    // A character that the encoded key never has must follow it: `%` begins every encoding, and a
    // second `%tenant%` puts a key there.
    let added = if rest.is_empty() || rest.starts_with('%') {
        "_"
    } else {
        ""
    };
    let separator = added.chars().chain(rest.chars()).next();
    let mut key = String::with_capacity(id.len());
    for character in id.chars() {
        if character == '%' || Some(character) == separator {
            for byte in character.encode_utf8(&mut [0; 4]).bytes() {
                let _ = write!(key, "%{byte:02X}");
            }
        } else {
            key.push(character);
        }
    }
    format!("{start}{key}{added}{}", rest.replace("%tenant%", &key))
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
///
/// It has no locks and can't rate limit, whatever store it wraps. laravel-rust 0.5 gives a crate
/// the wrapped store only as a [`Repository`], which can't take a lock for a given owner (a
/// [`Lock`](laravel::cache::Lock) always makes up its own) nor compare and swap. While this is the
/// default store, whatever takes its locks or limits from the default store fails with
/// [`Error::Unsupported`]: `cache::lock`, unique jobs, `rate_limit` and the `Throttle` middleware,
/// among others. Applications that use them keep a store of laravel-rust's as the default, and
/// name this one where they cache a tenant's data.
///
/// Don't memoize it (`cache::store(..)?.memo()`) in a request, command or job that visits several
/// tenants: the framework memoizes under the key without the tenant's prefix.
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
}

/// Raw JSON text, stored as the JSON value it encodes, so the wrapped store holds the same
/// representation it would without the wrapper (numbers stay incrementable). The text is checked
/// but never parsed into a tree. Text that isn't JSON is stored as a string.
struct RawJson<T>(T);

impl<T: AsRef<str>> Serialize for RawJson<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let text = self.0.as_ref();
        match serde_json::from_str::<&RawValue>(text) {
            Ok(value) => value.serialize(serializer),
            Err(_) => serializer.serialize_str(text),
        }
    }
}

/// The text of a value read from the wrapped store.
fn text(value: Box<RawValue>) -> String {
    Box::<str>::from(value).into()
}

impl Store for TenantAwareStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let value: Option<Box<RawValue>> = self.repository()?.get(&Self::key(key)).await?;
        Ok(value.map(text))
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        self.repository()?
            .put(&Self::key(key), RawJson(value), ttl)
            .await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        self.repository()?
            .add(&Self::key(key), RawJson(value), ttl)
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
        let values: Vec<Option<Box<RawValue>>> = match Self::active_prefix() {
            Some(prefix) => {
                repository
                    .many(keys.iter().map(|key| format!("{prefix}{key}")))
                    .await?
            }
            None => repository.many(keys).await?,
        };
        Ok(values.into_iter().map(|value| value.map(text)).collect())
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
            (key, RawJson(value))
        });
        self.repository()?.put_many(scoped, ttl).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.repository()?.forget(&Self::key(key)).await
    }

    // `Repository` has no public equivalent of these two, so they can't be forwarded. The other
    // lock methods keep the trait's defaults, which fail too: without `acquire_lock` there is no
    // lock to release, refresh or look up.

    fn compare_and_swap(
        &self,
        _key: &str,
        _current: Option<&str>,
        _new: String,
        _ttl: Duration,
    ) -> impl Future<Output = laravel::Result<bool>> + Send {
        ready(Err(Error::Unsupported(
            "the `tenancy` cache store can't rate limit; make another store the default and use \
             this one by name",
        )
        .into()))
    }

    fn acquire_lock(
        &self,
        _name: &str,
        _owner: &str,
        _ttl: Duration,
    ) -> impl Future<Output = laravel::Result<bool>> + Send {
        ready(Err(Error::Unsupported(
            "the `tenancy` cache store has no locks, which unique jobs need too; make another \
             store the default and use this one by name",
        )
        .into()))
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
    /// The prefix format; `%tenant%` becomes the tenant's key, encoded as in
    /// [`CacheTenancyBootstrapper::prefix`].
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
            crate::state::set(REDIS_PREFIX, tenant_prefix(&self.prefix, &tenant.id));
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

#[cfg(test)]
mod tests {
    use super::tenant_prefix;

    #[test]
    fn no_tenants_prefix_begins_with_anothers() {
        let uuid = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69";
        assert_eq!(
            tenant_prefix("tenant_%tenant%_", uuid),
            format!("tenant_{uuid}_")
        );
        assert_eq!(tenant_prefix("%tenant%", "a_b"), "a%5Fb_");
        assert_eq!(tenant_prefix("shared_", "a_b"), "shared_");
        let ids = [
            "a", "a_", "a_b", "a%5Fb", "a%255Fb", "a__b", "_a", "_", "a%", "1", "10", "11",
        ];
        for format in [
            "tenant_%tenant%_",
            "tenant_%tenant%",
            "t_%tenant%%",
            "%tenant%%tenant%",
            "%tenant%:%tenant%",
        ] {
            for (at, one) in ids.iter().enumerate() {
                for other in &ids[at + 1..] {
                    let (one, other) = (tenant_prefix(format, one), tenant_prefix(format, other));
                    assert!(!one.starts_with(&other), "{format} {one} {other}");
                    assert!(!other.starts_with(&one), "{format} {one} {other}");
                }
            }
        }
    }
}
