//! Per-context state of bootstrappers.
//!
//! Bootstrappers keep what they change in this one context object, so that saving, restoring
//! and clearing the tenancy of a context (as [`run`](crate::run) and [`central`](crate::central)
//! do, including when a callback panics) always moves the tenant and its bootstrappers' state
//! together. Custom bootstrappers should use it too.

use laravel::context;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};

const STATE: &str = "tenancy.state";

pub(crate) fn all() -> Map<String, Value> {
    read().unwrap_or_default()
}

/// Deserialize just the fields a bootstrapper needs from the same snapshot used by `all`.
pub(crate) fn read<T: DeserializeOwned>() -> Option<T> {
    if let Some(state) = crate::tenancy::left_over_state() {
        return T::deserialize(Value::Object(state)).ok();
    }
    crate::tenancy::adopt();
    raw()
}

/// [`read`] of the context's own state, without adopting the process tenant.
pub(crate) fn raw<T: DeserializeOwned>() -> Option<T> {
    context::get_hidden(STATE)
}

/// Write the state [`all`] read, back where it came from.
fn store(state: &Map<String, Value>) {
    if !crate::tenancy::store_left_over_state(state) {
        replace(state);
    }
}

pub(crate) fn replace(state: &Map<String, Value>) {
    context::add_hidden(STATE, state);
}

pub(crate) fn clear() {
    context::forget_hidden(STATE);
}

/// Store a value of the current tenant's bootstrapper state.
///
/// # Panics
/// Panics outside the application, or when the value can't be serialized as JSON.
pub fn set(key: &str, value: impl Serialize) {
    let mut state = all();
    state.insert(
        key.to_owned(),
        serde_json::to_value(value).expect("tenancy state values serialize as JSON"),
    );
    store(&state);
}

/// A value of the current tenant's bootstrapper state.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn get<T: DeserializeOwned>(key: &str) -> Option<T> {
    T::deserialize(all().get(key)?).ok()
}

/// Forget a value of the bootstrapper state.
///
/// # Panics
/// Panics outside the application.
pub fn forget(key: &str) {
    let mut state = all();
    if state.remove(key).is_some() {
        store(&state);
    }
}
