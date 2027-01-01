//! Per-tenant configuration, the equivalent of stancl/tenancy's `TenantConfigBootstrapper`.
//!
//! stancl/tenancy writes tenant attributes into Laravel's `config()` while a tenant is current.
//! `laravel::config()` is a shared `Arc<Config>` fixed once the application boots, so this crate
//! can't overwrite it. Instead, [`config::<S>()`](config) is an explicit read API: it returns the
//! application's section `S` with the current tenant's values laid over it, and the section as
//! configured in the central context.
//!
//! A tenant's values come from two places, applied in this order over the application's section:
//!
//! 1. **Mapped attributes**, as v4's `tenancy.tenant_config` map: register them with
//!    [`TenancyConfig::tenant_config`](crate::TenancyConfig::tenant_config), such as the
//!    tenant's `contact_email` attribute for the section's `from.address` field.
//! 2. **Stored overrides**: a partial section saved on the tenant with [`set_config`], as an
//!    internal attribute (`tenancy_config_{KEY}`), encrypted with the application's key when the
//!    section sets [`TenantSection::ENCRYPTED`].
//!
//! Objects are merged field by field; any other value replaces the application's, and a `null`
//! keeps it. Only the application's own sections take part: they must derive `Clone`,
//! `Serialize` and `Deserialize` and implement [`TenantSection`]. Without a tenant value to lay
//! over it, the section is returned as the application set it; with one, it goes through JSON, so
//! a field serde skips takes its default.

use crate::{CurrentTenant, Error, INTERNAL_PREFIX, TenancyConfig, TenantId};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::{borrow::Cow, collections::BTreeMap};

/// A configuration section tenants may override.
///
/// Serde ignores unknown fields by default, so [`set_config`] accepts and stores a misspelled key
/// that changes nothing. To have it rejected with [`Error::InvalidTenantConfig`], declare
/// `#[serde(deny_unknown_fields)]` on the section and on each struct nested in it. That attribute
/// doesn't combine with `#[serde(flatten)]`; a section that flattens checks its keys itself.
///
/// ```ignore
/// #[derive(Clone, Serialize, Deserialize, laravel::config::Section)]
/// #[serde(deny_unknown_fields)]
/// pub struct Billing {
///     #[env("STRIPE_KEY")]
///     pub stripe_key: String,
///     #[env("BILLING_CURRENCY", default = "usd")]
///     pub currency: String,
/// }
///
/// impl TenantSection for Billing {
///     const KEY: &'static str = "billing";
///     const ENCRYPTED: bool = true;
/// }
/// ```
pub trait TenantSection: Clone + Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The section's name, which stores its overrides in the tenant's `tenancy_config_{KEY}`
    /// internal attribute and its attribute mapping in [`TenancyConfig`]. Keep it stable: renaming
    /// it orphans the stored overrides.
    const KEY: &'static str;

    /// Whether [`set_config`] encrypts the overrides with `laravel::crypt`, for secrets such as
    /// API keys. Reading accepts both forms, so turning it on or off doesn't lose stored values.
    const ENCRYPTED: bool = false;
}

/// Which tenant attributes fill which section fields, by section [`KEY`](TenantSection::KEY)
/// (v4's `tenancy.tenant_config` map). Register entries with
/// [`TenancyConfig::tenant_config`](crate::TenancyConfig::tenant_config).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TenantConfigMap(BTreeMap<&'static str, Vec<(String, String)>>);

impl TenantConfigMap {
    /// Fill the section's dotted `path` (such as `from.address`) with the tenant's `attribute`.
    pub fn set<S: TenantSection>(&mut self, path: impl Into<String>, attribute: impl Into<String>) {
        self.0
            .entry(S::KEY)
            .or_default()
            .push((path.into(), attribute.into()));
    }

    /// The `(path, attribute)` pairs of a section.
    #[must_use]
    pub fn of<S: TenantSection>(&self) -> &[(String, String)] {
        self.0.get(S::KEY).map_or(&[], Vec::as_slice)
    }
}

/// The internal attribute holding a section's overrides.
fn attribute<S: TenantSection>() -> String {
    format!("{INTERNAL_PREFIX}config_{}", S::KEY)
}

/// The application's section `S`.
fn app_section<S: TenantSection>(config: &laravel::config::Config) -> laravel::Result<&S> {
    Ok(config
        .get::<S>()
        .ok_or(Error::ConfigSectionNotSet(std::any::type_name::<S>()))?)
}

/// The application's section `S` with `tenant`'s mapped attributes and then `overrides` laid over
/// it. The outer error is from serializing the section; the inner one says why the values don't fit `S`,
/// without quoting them for an [encrypted](TenantSection::ENCRYPTED) section.
fn layered<S: TenantSection>(
    config: &laravel::config::Config,
    section: &S,
    tenant: &CurrentTenant,
    overrides: Option<&Value>,
) -> laravel::Result<Result<S, String>> {
    let tenancy = TenancyConfig::for_app(config);
    let mut layers = tenancy
        .tenant_config
        .of::<S>()
        .iter()
        .filter_map(|(path, attribute)| Some((path, tenant.get(attribute)?)))
        .peekable();
    if layers.peek().is_none() && overrides.is_none() {
        return Ok(Ok(section.clone()));
    }
    let mut value = serde_json::to_value(section)?;
    for (path, patch) in layers {
        merge(&mut value, &nest(path, patch.clone()));
    }
    if let Some(layer) = overrides {
        merge(&mut value, layer);
    }
    Ok(fit(value))
}

/// Deserialize the section, with an error message that never quotes an encrypted section's values.
fn fit<S: TenantSection>(value: Value) -> Result<S, String> {
    S::deserialize(value).map_err(|error| {
        if S::ENCRYPTED {
            format!("the values of `{}` don't fit the section", S::KEY)
        } else {
            format!("`{}`: {error}", S::KEY)
        }
    })
}

/// Lay `patch` over `base`: objects merge field by field, `null` keeps the base value, and
/// anything else replaces it.
fn merge(base: &mut Value, patch: &Value) {
    match (base, patch) {
        (_, Value::Null) => {}
        (Value::Object(base), Value::Object(patch)) => {
            for (key, value) in patch {
                merge(base.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
        (base, patch) => *base = patch.clone(),
    }
}

/// The value `value` nested under the dotted `path`.
fn nest(path: &str, value: Value) -> Value {
    path.rsplit('.').fold(value, |value, key| {
        let mut object = Map::new();
        object.insert(key.to_owned(), value);
        Value::Object(object)
    })
}

/// The tenant's stored overrides of `S`, decrypted. `None` when it has none.
///
/// # Errors
/// Returns the decryption error when the overrides were encrypted with a key the application no
/// longer has.
pub fn overrides<S: TenantSection>(tenant: &CurrentTenant) -> laravel::Result<Option<Value>> {
    Ok(read_overrides::<S>(tenant)?.map(Cow::into_owned))
}

fn read_overrides<S: TenantSection>(
    tenant: &CurrentTenant,
) -> laravel::Result<Option<Cow<'_, Value>>> {
    match tenant.get(&attribute::<S>()) {
        None => Ok(None),
        Some(Value::String(payload)) => Ok(Some(Cow::Owned(laravel::crypt::decrypt(payload)?))),
        Some(value) => Ok(Some(Cow::Borrowed(value))),
    }
}

/// The application's section `S` with `tenant`'s mapped attributes and stored overrides laid
/// over it.
///
/// # Errors
/// Returns [`Error::ConfigSectionNotSet`] when the application has no section `S`, decryption
/// errors, and [`Error::TenantConfigMismatch`] when the tenant's values don't fit the section
/// (fix them with [`set_config`] or [`forget_config`]).
///
/// # Panics
/// Panics outside the application.
pub fn config_for<S: TenantSection>(tenant: &CurrentTenant) -> laravel::Result<S> {
    // A missing section is reported before the stored overrides are decrypted.
    let config = laravel::config();
    let section = app_section::<S>(&config)?;
    let overrides = read_overrides::<S>(tenant)?;
    Ok(layered(&config, section, tenant, overrides.as_deref())?
        .map_err(Error::TenantConfigMismatch)?)
}

/// The section `S` for the current tenant, or as the application configured it in the central
/// context.
///
/// ```ignore
/// let billing = laravel_tenancy::tenant_config::config::<Billing>()?;
/// ```
///
/// # Errors
/// See [`config_for`].
///
/// # Panics
/// Panics outside the application.
pub fn config<S: TenantSection>() -> laravel::Result<S> {
    match crate::current() {
        Some(tenant) => config_for(&tenant),
        None => Ok(app_section::<S>(&laravel::config())?.clone()),
    }
}

/// Store a tenant's overrides of `S`, replacing the ones it had, and return the updated tenant.
///
/// `overrides` is a partial section: a struct of `Option` fields, a `serde_json::json!` object,
/// or the section itself. It is checked as a later read combines it, over the application's
/// section and the tenant's mapped attributes, before it is stored; unknown keys are rejected only
/// when the section denies unknown fields (see [`TenantSection`]). When the tenant is current,
/// or will be restored by a running [`run`](crate::run) or [`central`](crate::central), the
/// context sees the new values at once.
///
/// # Errors
/// Returns [`Error::InvalidTenantConfig`] when `overrides` isn't an object or doesn't fit the
/// section, [`Error::TenantCouldNotBeIdentifiedById`], [`Error::ConfigSectionNotSet`],
/// encryption errors, and the tenant model's
/// [`write_internal`](crate::TenantModel::write_internal) errors.
///
/// # Panics
/// Panics outside the application.
pub async fn set_config<S: TenantSection>(
    tenant: TenantId,
    overrides: impl Serialize,
) -> laravel::Result<CurrentTenant> {
    let overrides = serde_json::to_value(overrides)?;
    if !overrides.is_object() {
        return Err(Error::InvalidTenantConfig(format!(
            "the overrides of `{}` must be an object",
            S::KEY
        ))
        .into());
    }
    let current = TenancyConfig::current()
        .model
        .find(tenant.clone())
        .await?
        .ok_or_else(|| Error::TenantCouldNotBeIdentifiedById(tenant.clone()))?;
    let config = laravel::config();
    layered(
        &config,
        app_section::<S>(&config)?,
        &current,
        Some(&overrides),
    )?
    .map_err(Error::InvalidTenantConfig)?;
    let stored = if S::ENCRYPTED {
        Value::String(laravel::crypt::encrypt(&overrides)?)
    } else {
        overrides
    };
    write::<S>(tenant, stored).await
}

/// Remove a tenant's stored overrides of `S`, so it reads the application's section again
/// (mapped attributes still apply). Returns the updated tenant.
///
/// # Errors
/// Returns the tenant model's [`write_internal`](crate::TenantModel::write_internal) errors.
///
/// # Panics
/// Panics outside the application.
pub async fn forget_config<S: TenantSection>(tenant: TenantId) -> laravel::Result<CurrentTenant> {
    write::<S>(tenant, Value::Null).await
}

async fn write<S: TenantSection>(id: TenantId, value: Value) -> laravel::Result<CurrentTenant> {
    let mut values = Map::new();
    values.insert(attribute::<S>(), value);
    TenancyConfig::current()
        .model
        .write_internal(id, values)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn merge_keeps_base_on_null_and_merges_objects() {
        let mut base = json!({ "a": 1, "b": { "c": 2, "d": 3 }, "e": [1] });
        merge(
            &mut base,
            &json!({ "a": null, "b": { "c": 20 }, "e": [2, 3], "f": "new" }),
        );
        assert_eq!(
            base,
            json!({ "a": 1, "b": { "c": 20, "d": 3 }, "e": [2, 3], "f": "new" })
        );
    }

    #[test]
    fn nest_builds_dotted_paths() {
        assert_eq!(
            nest("from.address", json!("a@b.c")),
            json!({ "from": { "address": "a@b.c" } })
        );
        assert_eq!(nest("name", json!(1)), json!({ "name": 1 }));
    }
}
