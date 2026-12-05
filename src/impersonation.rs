//! User impersonation, as stancl/tenancy's `UserImpersonation` feature: central code creates a
//! short-lived token for a user of a tenant; a tenant route redeems it, logs the user in and
//! redirects.

use crate::{Error, TenantId, database::on_central};
use laravel::{
    auth::{Auth, Authenticatable},
    http::Redirect,
    model::{create, model},
    session::Session,
    time::Timestamp,
};
use serde::Deserialize;

/// Seconds a token stays valid (`UserImpersonation::$ttl`).
pub const DEFAULT_TTL: i64 = 60;
/// Session key marking an impersonated session.
pub const SESSION_KEY: &str = "tenancy_impersonating";

/// An impersonation token (`tenant_user_impersonation_tokens`).
#[model(table = "tenant_user_impersonation_tokens")]
#[derive(Deserialize)]
pub struct ImpersonationToken {
    /// 128 random characters.
    #[key]
    pub token: String,
    /// The tenant the user belongs to.
    pub tenant_id: TenantId,
    /// The user's key, as a string.
    pub user_id: String,
    /// Log in with "remember me".
    pub remember: bool,
    /// The authentication guard's name, informational.
    pub auth_guard: String,
    /// Where to send the user after logging in.
    pub redirect_url: String,
    /// Creation time.
    pub created_at: Timestamp,
}

/// Create the impersonation tokens table. Call it from a central migration.
///
/// # Errors
/// Returns database errors.
pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("tenant_user_impersonation_tokens", |table| {
            table.string("token").length(128).primary();
            table.string("tenant_id").index();
            table.string("user_id");
            table.boolean("remember");
            table.string("auth_guard");
            table.string("redirect_url");
            table.timestamp("created_at");
        })
        .await
}

/// Create a token to log `user_id` into `tenant` and redirect to `redirect_url`
/// (`tenancy()->impersonate()`).
///
/// # Errors
/// Returns database errors.
pub async fn impersonate(
    tenant: TenantId,
    user_id: impl ToString,
    redirect_url: impl Into<String>,
    remember: bool,
) -> laravel::Result<ImpersonationToken> {
    let token = laravel::str::random(128);
    let user_id = user_id.to_string();
    let redirect_url = redirect_url.into();
    on_central(async move {
        create!(ImpersonationToken {
            token,
            tenant_id: tenant,
            user_id,
            remember,
            auth_guard: "web",
            redirect_url,
            created_at: laravel::now().timestamp()
        })
        .await
    })
    .await
}

/// Redeem a token in the tenant's context (`UserImpersonation::makeResponse()`): the token must
/// be younger than `ttl` seconds and belong to the current tenant. `find_user` loads the user by
/// the stored key. The token is deleted in every case.
///
/// # Errors
/// Responds `403` for expired or foreign tokens, `404` for unknown tokens or users.
pub async fn make_response<U, F, Fut>(
    token: &str,
    ttl: Option<i64>,
    auth: &Auth<U>,
    session: &Session,
    find_user: F,
) -> laravel::Result<Redirect>
where
    U: Authenticatable,
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = laravel::Result<Option<U>>>,
{
    let token = token.to_owned();
    let found = on_central(async {
        ImpersonationToken::query()
            .filter(ImpersonationToken::token.eq(token.clone()))
            .first()
            .await
    })
    .await?
    .ok_or_else(|| laravel::abort(404))?;
    // Redeem atomically: only the request whose delete removed the row may log in.
    let redeemed = on_central(async {
        ImpersonationToken::query()
            .filter(ImpersonationToken::token.eq(token.clone()))
            .delete()
            .await
    })
    .await?;
    if redeemed != 1 {
        return Err(laravel::abort(404));
    }
    let age = laravel::now().timestamp().as_second() - found.created_at.as_second();
    if age > ttl.unwrap_or(DEFAULT_TTL) {
        return Err(laravel::abort(403));
    }
    if crate::tenant_id().ok_or(Error::NotInitialized)? != found.tenant_id {
        return Err(laravel::abort(403));
    }
    let user = find_user(found.user_id)
        .await?
        .ok_or_else(|| laravel::abort(404))?;
    auth.login(&user).remember(found.remember).await?;
    session.put(SESSION_KEY, true);
    Ok(Redirect::to(found.redirect_url))
}

/// Whether the session was started by impersonation (`isImpersonating()`).
#[must_use]
pub fn is_impersonating(session: &Session) -> bool {
    session.has(SESSION_KEY)
}

/// End an impersonated session, logging the user out (`stopImpersonating()`).
///
/// # Errors
/// Returns [`Error::Unsupported`] when the session isn't impersonated, and logout errors.
pub async fn stop_impersonating<U: Authenticatable>(
    auth: &Auth<U>,
    session: &Session,
    logout: bool,
) -> laravel::Result<()> {
    if !is_impersonating(session) {
        return Err(Error::Unsupported("not impersonating any user").into());
    }
    if logout {
        auth.logout().await?;
    }
    session.forget(SESSION_KEY);
    Ok(())
}

/// Delete expired tokens (`tenants:purge-impersonation-tokens`). Returns how many were deleted.
///
/// # Errors
/// Returns database errors.
pub async fn purge_expired(ttl: Option<i64>) -> laravel::Result<u64> {
    use laravel::time::ToSpan;
    let cutoff = laravel::now().timestamp() - ttl.unwrap_or(DEFAULT_TTL).seconds();
    on_central(async move {
        ImpersonationToken::query()
            .filter(ImpersonationToken::created_at.lt(cutoff))
            .delete()
            .await
    })
    .await
}
