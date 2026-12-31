use crate::TenantId;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::fmt;

/// Prefix of internal tenant attributes, as stancl/tenancy's `HasInternalKeys::internalPrefix()`.
pub const INTERNAL_PREFIX: &str = "tenancy_";

/// The current tenant as the context stores it: its key, its serialized attributes and the model
/// it was read through.
///
/// Bootstrappers and events receive this generic-free view; use [`tenant`](crate::tenant) for the
/// application's model. Attributes are looked up on the model first and then in its `data` JSON
/// column, as stancl/tenancy's virtual columns.
///
/// A copy made from a model ([`TenantModel::to_current`](crate::TenantModel::to_current), and
/// every tenant the crate reads) knows its model, so two models' tenants with one key stay apart:
/// [`initialize_current`](crate::initialize_current), [`run_current`](crate::run_current) and the
/// [`database`](crate::database) helpers keep it, and features that read the tenant's row (such
/// as [`mail`](crate::mail)) read it through that model. A copy built with [`new`](Self::new)
/// (or `testing::fake_tenant`, or stored before the model was recorded) has no model and
/// is taken as a row of [`TenancyConfig::model`](crate::TenancyConfig).
///
/// Its `Debug` output, and so that of the tenant events, hides the values the crate stores on the
/// tenant (`tenancy_*` and the maintenance settings), such as its database password.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct CurrentTenant {
    /// The tenant's key.
    pub id: TenantId,
    /// The tenant model serialized as JSON.
    pub attributes: Value,
    /// The type path of the tenant's model, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

impl fmt::Debug for CurrentTenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CurrentTenant")
            .field("id", &self.id)
            .field(
                "attributes",
                &Redacted {
                    attributes: &self.attributes,
                    data: true,
                },
            )
            .field("model", &self.model)
            .finish()
    }
}

/// Tenant attributes whose crate-owned values are left out of `Debug` output, in the `data` column
/// too when `data`.
struct Redacted<'a> {
    attributes: &'a Value,
    data: bool,
}

impl fmt::Debug for Redacted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Value::Object(attributes) = self.attributes else {
            return self.attributes.fmt(f);
        };
        let mut map = f.debug_map();
        for (key, value) in attributes {
            if key.starts_with(INTERNAL_PREFIX) || key == crate::maintenance::ATTRIBUTE {
                map.entry(key, &format_args!("[redacted]"));
            } else if self.data && key == "data" {
                map.entry(
                    key,
                    &Self {
                        attributes: value,
                        data: false,
                    },
                );
            } else {
                map.entry(key, value);
            }
        }
        map.finish()
    }
}

impl CurrentTenant {
    /// A tenant copy of no known model, taken as a row of
    /// [`TenancyConfig::model`](crate::TenancyConfig).
    #[must_use]
    pub const fn new(id: TenantId, attributes: Value) -> Self {
        Self {
            id,
            attributes,
            model: None,
        }
    }

    /// The type path of the model this copy was read through ([`std::any::type_name`]), when known.
    #[must_use]
    pub fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    /// The copy labelled as a row of the model whose type path is `model`.
    #[must_use]
    pub(crate) fn labelled(mut self, model: &str) -> Self {
        self.model = Some(model.to_owned());
        self
    }

    /// Whether `other` is the very same copy, whatever either's label: the same key and
    /// attributes.
    pub(crate) fn same_copy(&self, other: &Self) -> bool {
        self.id == other.id && self.attributes == other.attributes
    }

    /// The copy with `model`'s label, or none.
    #[must_use]
    pub(crate) fn with_model(mut self, model: Option<&str>) -> Self {
        self.model = model.map(str::to_owned);
        self
    }

    /// An attribute, from a column or from the `data` JSON column.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.attributes
            .get(key)
            .filter(|value| !value.is_null())
            .or_else(|| self.attributes.get("data")?.get(key))
            .filter(|value| !value.is_null())
    }

    /// An attribute as a string, when it is one.
    #[must_use]
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.get(key)?.as_str()
    }

    /// An internal attribute (`tenancy_{key}`), as `$tenant->getInternal($key)`.
    #[must_use]
    pub fn internal(&self, key: &str) -> Option<&Value> {
        self.get(&format!("{INTERNAL_PREFIX}{key}"))
    }

    /// The attributes as the application's tenant model.
    ///
    /// # Errors
    /// Returns the deserialization error when `T` isn't the model the tenant was initialized with.
    pub fn to_model<T: DeserializeOwned>(&self) -> serde_json::Result<T> {
        T::deserialize(&self.attributes)
    }
}

/// The lowercase hex of `key`'s bytes: a name or value made of `[0-9a-f]` only, whatever the key
/// holds (a NUL, URI or shell syntax), and distinct for distinct keys.
pub(crate) fn hex_key(key: &str) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(key.len() * 2);
    for byte in key.bytes() {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The key [`hex_key`] encoded, or `None` when `hex` isn't the hex of UTF-8 bytes.
pub(crate) fn key_from_hex(hex: &str) -> Option<TenantId> {
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16))
        .collect::<Result<Vec<u8>, _>>()
        .ok()?;
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_hides_the_values_the_crate_stores() {
        let tenant = CurrentTenant::new(
            "acme".into(),
            serde_json::json!({
                "tenancy_db_password": "column-secret",
                "data": {
                    "name": "Acme",
                    "tenancy_db_password": "data-secret",
                    "maintenance_mode": { "secret": "bypass-secret" },
                },
            }),
        );
        let event = crate::TenancyInitialized { tenant };
        for output in [format!("{event:?}"), format!("{event:#?}")] {
            assert!(!output.contains("-secret"), "{output}");
            assert!(output.contains("Acme"), "{output}");
            assert!(output.contains("tenancy_db_password"), "{output}");
        }
    }
}
