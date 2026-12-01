use crate::TenantId;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

/// Prefix of internal tenant attributes, as stancl/tenancy's `HasInternalKeys::internalPrefix()`.
pub const INTERNAL_PREFIX: &str = "tenancy_";

/// The current tenant as the context stores it: its key and its serialized attributes.
///
/// Bootstrappers and events receive this generic-free view; use [`tenant`](crate::tenant) for the
/// application's model. Attributes are looked up on the model first and then in its `data` JSON
/// column, as stancl/tenancy's virtual columns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CurrentTenant {
    /// The tenant's key.
    pub id: TenantId,
    /// The tenant model serialized as JSON.
    pub attributes: Value,
}

impl CurrentTenant {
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
