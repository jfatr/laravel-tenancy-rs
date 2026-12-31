//! Tenant maintenance mode, as stancl/tenancy's `MaintenanceMode` concern and
//! `CheckTenantForMaintenanceMode` middleware (laravel-rust has no maintenance mode of its own).

use crate::{CurrentTenant, Error, TenancyConfig, TenantId, events::tenant_event};
use laravel::http::{Middleware, Next, Redirect, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

tenant_event!(
    /// A tenant was put into maintenance mode.
    TenantMaintenanceModeEnabled
);
tenant_event!(
    /// A tenant was brought out of maintenance mode.
    TenantMaintenanceModeDisabled
);

/// The `maintenance_mode` attribute of a tenant in maintenance.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceMode {
    /// Paths that stay reachable, such as `/status` (a trailing `*` matches a prefix).
    #[serde(default)]
    pub except: Vec<String>,
    /// Redirect every other path here.
    pub redirect: Option<String>,
    /// `Retry-After` seconds.
    pub retry: Option<u64>,
    /// `Refresh` seconds.
    pub refresh: Option<u64>,
    /// Visiting `/{secret}` sets a cookie that bypasses maintenance mode. An empty secret is none.
    pub secret: Option<String>,
    /// Response status, `503` by default.
    pub status: Option<u16>,
}

/// The attribute holding the maintenance settings.
pub const ATTRIBUTE: &str = "maintenance_mode";
/// The bypass cookie's name.
pub const BYPASS_COOKIE: &str = "tenancy_maintenance";

/// Put a tenant into maintenance mode (`putDownForMaintenance`).
///
/// # Errors
/// Returns [`Error::Unsupported`] when the tenant model can't store attributes.
pub async fn put_down(id: TenantId, mode: MaintenanceMode) -> laravel::Result<CurrentTenant> {
    let mut values = Map::new();
    values.insert(ATTRIBUTE.into(), serde_json::to_value(mode)?);
    let tenant = TenancyConfig::current()
        .model
        .write_internal(id, values)
        .await?;
    TenantMaintenanceModeEnabled {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    Ok(tenant)
}

/// Bring a tenant out of maintenance mode (`bringUpFromMaintenance`).
///
/// # Errors
/// Returns [`Error::Unsupported`] when the tenant model can't store attributes.
pub async fn bring_up(id: TenantId) -> laravel::Result<CurrentTenant> {
    let mut values = Map::new();
    values.insert(ATTRIBUTE.into(), Value::Null);
    let tenant = TenancyConfig::current()
        .model
        .write_internal(id, values)
        .await?;
    TenantMaintenanceModeDisabled {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    Ok(tenant)
}

/// The tenant's maintenance settings, if it is down.
#[must_use]
pub fn maintenance_of(tenant: &CurrentTenant) -> Option<MaintenanceMode> {
    tenant
        .get(ATTRIBUTE)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

fn bypass_value(tenant: &str, secret: &str) -> String {
    format!("{tenant}:{secret}")
}

/// Answers for tenants in maintenance mode (`CheckTenantForMaintenanceMode`). Attach it after the
/// identification middleware; central requests pass through.
#[derive(Debug, Clone, Copy, Default)]
pub struct CheckTenantForMaintenanceMode;

impl Middleware for CheckTenantForMaintenanceMode {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let Some(tenant) = crate::current() else {
            return Ok(next.run(request).await);
        };
        let Some(mode) = maintenance_of(&tenant) else {
            return Ok(next.run(request).await);
        };
        let path = request.path().to_owned();
        // An empty secret would match `/` and let every visitor through.
        if let Some(secret) = mode.secret.as_deref().filter(|secret| !secret.is_empty()) {
            if path.trim_start_matches('/') == secret {
                let value = laravel::crypt::encrypt_string(&bypass_value(&tenant.id, secret))?;
                return Ok(Response::new(Redirect::to("/")).with_cookie((BYPASS_COOKIE, value)));
            }
            let bypassed = request
                .cookie(BYPASS_COOKIE)
                .and_then(|cookie| laravel::crypt::decrypt_string(&cookie).ok())
                .is_some_and(|value| value == bypass_value(&tenant.id, secret));
            if bypassed {
                return Ok(next.run(request).await);
            }
        }
        let excepted = mode
            .except
            .iter()
            .any(|pattern| match pattern.strip_suffix('*') {
                Some(prefix) => path.starts_with(prefix),
                None => path == *pattern,
            });
        if excepted {
            return Ok(next.run(request).await);
        }
        if let Some(redirect) = &mode.redirect
            && path != *redirect
        {
            return Ok(Response::new(Redirect::to(redirect.clone())));
        }
        let status = StatusCode::from_u16(mode.status.unwrap_or(503))
            .map_err(|_| Error::Unsupported("invalid maintenance status"))?;
        let mut response = Response::new((status, "Service Unavailable"));
        if let Some(retry) = mode.retry {
            response = response.with_header("retry-after", retry.to_string());
        }
        if let Some(refresh) = mode.refresh {
            response = response.with_header("refresh", refresh.to_string());
        }
        Ok(response)
    }
}
