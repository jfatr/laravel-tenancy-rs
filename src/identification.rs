//! Tenant identification: resolvers, their cache, and the `InitializeTenancyBy*` middleware.

use crate::{
    CurrentTenant, Domain, Error, TenancyConfig, TenantId, TenantModel, TenantModelHandle,
    cache::global, database,
};
use laravel::http::{Middleware, Next, Request, Response};
use std::{fmt, marker::PhantomData, sync::Arc};

/// How [`InitializeTenancy`] finds the tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Identification {
    /// The whole host is a row of `domains` (`acme.com`). Central domains are refused
    /// (`InitializeTenancyByDomain`).
    Domain,
    /// The host is `{subdomain}.{central domain}` and `{subdomain}` is a row of `domains`
    /// (`InitializeTenancyBySubdomain`).
    Subdomain,
    /// [`Subdomain`](Self::Subdomain) under a central domain, otherwise [`Domain`](Self::Domain)
    /// (`InitializeTenancyByDomainOrSubdomain`).
    DomainOrSubdomain,
    /// The route parameter [`TenancyConfig::path_parameter`] holds the tenant's key or
    /// [`TenancyConfig::tenant_column`] (`InitializeTenancyByPath`).
    Path,
    /// A header, query parameter or cookie holds the tenant's key or column, as configured in
    /// [`TenancyConfig::request_data`] (`InitializeTenancyByRequestData`). `OPTIONS` requests pass
    /// through.
    RequestData,
    /// The host of the `Origin` header, matched as [`DomainOrSubdomain`](Self::DomainOrSubdomain)
    /// (`InitializeTenancyByOriginHeader`).
    OriginHeader,
}

/// Builds the response for an identification failure.
pub type FailResponder = Arc<dyn Fn(&Error, &Request) -> laravel::Result<Response> + Send + Sync>;

/// What the middleware does when no tenant is identified (`$onFail`).
#[derive(Clone, Default)]
pub enum OnFail {
    /// Fail the request with the identification error (`404`).
    #[default]
    Error,
    /// Continue the request in the central context.
    Continue,
    /// Build the response from the error.
    Respond(FailResponder),
}

impl fmt::Debug for OnFail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Error => f.write_str("Error"),
            Self::Continue => f.write_str("Continue"),
            Self::Respond(_) => f.write_str("Respond(..)"),
        }
    }
}

/// Route middleware that identifies the tenant, makes it current (with its bootstrappers and
/// database connection) for the route, and ends tenancy afterwards.
///
/// The tenant stays current for the rest of the request, so code in the middleware around this one
/// is the tenant's too, except inside [`central`](crate::central). The connection isn't: outside this
/// middleware, the default connection is the central one again. With a database per tenant or
/// row-level security, attach Inertia's middleware after this one, because it computes lazy
/// and deferred props after the route's middleware, and calls `share` before it.
///
/// ```ignore
/// route.middleware(InitializeTenancy::by_subdomain()).group(|route| { .. });
/// route.middleware(InitializeTenancy::by_path().model::<Customer>()).group(|route| {
///     route.get("/{tenant}/issues", issues::index);
/// });
/// ```
///
/// Path identification reads route parameters, so attach it to routes or groups. Domain
/// identification may also be global middleware, prepended so it runs before `StartSession` when
/// sessions live in tenant databases.
pub struct InitializeTenancy<T = crate::Tenant> {
    mode: Identification,
    on_fail: OnFail,
    universal: bool,
    path_parameter: Option<String>,
    tenant: PhantomData<fn() -> T>,
}

impl InitializeTenancy<crate::Tenant> {
    /// Identify by full domain.
    #[must_use]
    pub fn by_domain() -> Self {
        Self::new(Identification::Domain)
    }

    /// Identify by subdomain of a central domain.
    #[must_use]
    pub fn by_subdomain() -> Self {
        Self::new(Identification::Subdomain)
    }

    /// Identify by subdomain under a central domain, otherwise by full domain.
    #[must_use]
    pub fn by_domain_or_subdomain() -> Self {
        Self::new(Identification::DomainOrSubdomain)
    }

    /// Identify by the tenant route parameter.
    #[must_use]
    pub fn by_path() -> Self {
        Self::new(Identification::Path)
    }

    /// Identify by header, query parameter or cookie.
    #[must_use]
    pub fn by_request_data() -> Self {
        Self::new(Identification::RequestData)
    }

    /// Identify by the `Origin` header's host.
    #[must_use]
    pub fn by_origin_header() -> Self {
        Self::new(Identification::OriginHeader)
    }

    /// Identify with `mode`.
    #[must_use]
    pub fn new(mode: Identification) -> Self {
        Self {
            mode,
            on_fail: OnFail::Error,
            universal: false,
            path_parameter: None,
            tenant: PhantomData,
        }
    }
}

impl<T> InitializeTenancy<T> {
    /// Use the application's tenant model instead of [`Tenant`](crate::Tenant), for
    /// [`tenant`](crate::tenant)`::<T>()` to work in handlers.
    #[must_use]
    pub fn model<U: TenantModel>(self) -> InitializeTenancy<U> {
        InitializeTenancy {
            mode: self.mode,
            on_fail: self.on_fail,
            universal: self.universal,
            path_parameter: self.path_parameter,
            tenant: PhantomData,
        }
    }

    /// Read the tenant from this route parameter instead of
    /// [`TenancyConfig::path_parameter`] (path identification).
    #[must_use]
    pub fn path_parameter(mut self, name: impl Into<String>) -> Self {
        self.path_parameter = Some(name.into());
        self
    }

    /// Choose what happens when no tenant is identified.
    #[must_use]
    pub fn on_fail(mut self, on_fail: OnFail) -> Self {
        self.on_fail = on_fail;
        self
    }

    /// Serve the route centrally when the request carries no tenant at all — a central domain,
    /// no path parameter, no request data (universal routes). A tenant that is named but not
    /// found still fails.
    #[must_use]
    pub fn universal(mut self) -> Self {
        self.universal = true;
        self
    }

    /// The identification mode.
    #[must_use]
    pub const fn mode(&self) -> Identification {
        self.mode
    }
}

impl<T> Clone for InitializeTenancy<T> {
    fn clone(&self) -> Self {
        Self {
            mode: self.mode,
            on_fail: self.on_fail.clone(),
            universal: self.universal,
            path_parameter: self.path_parameter.clone(),
            tenant: PhantomData,
        }
    }
}

impl<T> fmt::Debug for InitializeTenancy<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InitializeTenancy")
            .field("mode", &self.mode)
            .field("on_fail", &self.on_fail)
            .field("universal", &self.universal)
            .field("path_parameter", &self.path_parameter)
            .finish()
    }
}

/// What a request names as its tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    /// A host or subdomain of the `domains` table.
    Domain(String),
    /// A tenant key, or a value of [`TenancyConfig::tenant_column`].
    Key(String),
}

/// The request's tenant payload for `mode`, or `None` when the request names no tenant.
///
/// # Errors
/// Returns [`Error::CentralDomain`] when domain identification sees a central domain.
pub fn payload(mode: Identification, request: &Request) -> laravel::Result<Option<Payload>> {
    payload_with(mode, request, None)
}

fn payload_with(
    mode: Identification,
    request: &Request,
    path_parameter: Option<&str>,
) -> laravel::Result<Option<Payload>> {
    let app = laravel::config();
    let config = TenancyConfig::for_app(&app);
    let central = || config.resolved_central_domains(&app.app.url);
    let from_host = |host: String| -> Option<Payload> {
        let domains = central();
        if domains.contains(&host) {
            return None;
        }
        let domain = subdomain_of(&host, &domains)
            .map(str::to_owned)
            .unwrap_or(host);
        Some(Payload::Domain(domain))
    };
    Ok(match mode {
        Identification::Domain => {
            let host = request.host().to_ascii_lowercase();
            if central().contains(&host) {
                return Err(Error::CentralDomain(host).into());
            }
            Some(Payload::Domain(host))
        }
        Identification::Subdomain => {
            let host = request.host().to_ascii_lowercase();
            let domains = central();
            // A central domain under another one (`app.support.test`) is never a tenant's.
            if domains.contains(&host) {
                return Ok(None);
            }
            subdomain_of(&host, &domains).map(|subdomain| Payload::Domain(subdomain.to_owned()))
        }
        Identification::DomainOrSubdomain => from_host(request.host().to_ascii_lowercase()),
        Identification::OriginHeader => request
            .header("origin")
            .and_then(|origin| url::Url::parse(origin).ok())
            .and_then(|origin| origin.host_str().map(str::to_ascii_lowercase))
            .and_then(from_host),
        Identification::Path => request
            .route(path_parameter.unwrap_or(&config.path_parameter))
            .map(|key| Payload::Key(key.to_owned())),
        Identification::RequestData => request_data(request, &config).map(Payload::Key),
    })
}

fn request_data(request: &Request, config: &TenancyConfig) -> Option<String> {
    let data = &config.request_data;
    let non_empty = |value: String| (!value.trim().is_empty()).then(|| value.trim().to_owned());
    if let Some(value) = data
        .header
        .as_deref()
        .and_then(|header| request.header(header))
        .map(str::to_owned)
        .and_then(non_empty)
    {
        return Some(value);
    }
    if let Some(name) = data.query_parameter.as_deref()
        && let Some(value) = request.uri().query().and_then(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.into_owned())
        })
        && let Some(value) = non_empty(value)
    {
        return Some(value);
    }
    data.cookie
        .as_deref()
        .and_then(|cookie| request.cookie(cookie))
        .and_then(non_empty)
}

/// The single label in front of a central domain, as `acme` in `acme.support.test`.
fn subdomain_of<'a>(host: &'a str, central: &[String]) -> Option<&'a str> {
    central.iter().find_map(|domain| {
        let subdomain = host.strip_suffix(domain.as_str())?.strip_suffix('.')?;
        (!subdomain.is_empty() && !subdomain.contains('.')).then_some(subdomain)
    })
}

fn domain_cache_key(domain: &str) -> String {
    let mut key = format!("_tenancy_resolver:domain:{domain}");
    key.make_ascii_lowercase();
    key
}

/// Resolve a payload to a tenant of the configured model, through the resolver cache when it
/// is enabled (`CachedTenantResolver`).
///
/// # Errors
/// Returns [`Error::TenantCouldNotBeIdentified`] and database or cache errors.
pub async fn resolve(payload: &Payload) -> laravel::Result<CurrentTenant> {
    let app = laravel::config();
    let config = TenancyConfig::for_app(&app);
    resolve_configured(payload, config.model, &config).await
}

/// [`resolve`] with another tenant model.
///
/// # Errors
/// See [`resolve`].
pub async fn resolve_with(
    payload: &Payload,
    model: TenantModelHandle,
) -> laravel::Result<CurrentTenant> {
    let app = laravel::config();
    resolve_configured(payload, model, &TenancyConfig::for_app(&app)).await
}

async fn resolve_configured(
    payload: &Payload,
    model: TenantModelHandle,
    config: &TenancyConfig,
) -> laravel::Result<CurrentTenant> {
    let Some(ttl) = config.resolver_cache else {
        return lookup(payload, model, config, false).await;
    };
    // A cached result could hide this transaction's writes. Conversely, a lookup
    // inside it may see rows that will never commit, even on a cache miss.
    if crate::models::in_transaction().await? {
        return lookup(payload, model, config, false).await;
    }
    let key = match payload {
        // The domains table normalizes names. A custom column can be case-sensitive,
        // so a mixed-case manual payload cannot safely share the normalized key.
        Payload::Domain(domain)
            if config.single_domain_column.is_some()
                && domain.bytes().any(|byte| byte.is_ascii_uppercase()) =>
        {
            return lookup(payload, model, config, false).await;
        }
        Payload::Domain(domain) => domain_cache_key(domain),
        // The lookup by key ignores surrounding whitespace, so every spelling shares one entry: a
        // client can't fill the cache with copies of a tenant.
        Payload::Key(key) if config.tenant_column.is_none() => {
            format!("_tenancy_resolver:key:{}", key.trim())
        }
        Payload::Key(key) => format!("_tenancy_resolver:key:{key}"),
    };
    // A different model using the same payload must miss this entry.
    if let Some(entry) = global(laravel::cache::get::<CachedTenant>(&key)).await?
        && entry.tenant.model() == Some(model.type_id())
        && Some(&entry.generation) == generation(&entry.tenant.id).await?.as_ref()
    {
        return Ok(entry.tenant);
    }
    // Read both the domain and tenant from the writer. A lagging replica could otherwise
    // return stale rows twice under a new generation after invalidation.
    // Look up, make sure the tenant has a generation token, look up again and read the token
    // again: the entry is cached only when no invalidation ran in between, so it can't hold data
    // older than the token it is stored with. A missing token never validates an entry.
    let first_id = lookup(payload, model, config, true).await?.id;
    let before = ensure_generation(&first_id, ttl).await?;
    let tenant = lookup(payload, model, config, true).await?;
    let after = generation(&tenant.id).await?;
    if let Some(token) = before
        && first_id == tenant.id
        && after.as_ref() == Some(&token)
    {
        let entry = CachedTenant {
            tenant,
            generation: token,
        };
        global(laravel::cache::put(&key, &entry, ttl)).await?;
        return Ok(entry.tenant);
    }
    Ok(tenant)
}

/// A cached identification and the tenant's generation token when it was cached.
#[derive(serde::Serialize, serde::Deserialize)]
struct CachedTenant {
    tenant: CurrentTenant,
    generation: String,
}

fn generation_key(tenant: &str) -> String {
    format!("_tenancy_resolver:gen:{tenant}")
}

/// The tenant's current generation token, if it has one.
async fn generation(tenant: &str) -> laravel::Result<Option<String>> {
    global(laravel::cache::get::<String>(&generation_key(tenant))).await
}

/// The tenant's generation token, creating one (only when absent) with twice the resolver TTL.
async fn ensure_generation(
    tenant: &str,
    ttl: std::time::Duration,
) -> laravel::Result<Option<String>> {
    if let Some(token) = generation(tenant).await? {
        return Ok(Some(token));
    }
    let token = laravel::str::uuid7().to_string();
    let doubled = ttl.saturating_mul(2);
    global(laravel::cache::add(&generation_key(tenant), token, doubled)).await?;
    generation(tenant).await
}

async fn lookup(
    payload: &Payload,
    model: TenantModelHandle,
    config: &TenancyConfig,
    writer: bool,
) -> laravel::Result<CurrentTenant> {
    let by_id = async |id| {
        if writer {
            model.find_fresh(id).await
        } else {
            model.find(id).await
        }
    };
    let found = match payload {
        Payload::Domain(domain) => match &config.single_domain_column {
            Some(column) => model.find_by_on(column, domain, writer).await?,
            None => match Domain::find_by_domain_on(domain, writer).await? {
                Some(domain) => by_id(domain.tenant_id).await?,
                None => None,
            },
        },
        Payload::Key(key) => match &config.tenant_column {
            Some(column) => model.find_by_on(column, key, writer).await?,
            None => match key.trim().parse::<TenantId>() {
                Ok(id) => by_id(id).await?,
                Err(_) => None,
            },
        },
    };
    Ok(found.ok_or_else(|| {
        Error::TenantCouldNotBeIdentified(match payload {
            Payload::Domain(domain) => format!("domain `{domain}`"),
            Payload::Key(key) => format!("key `{key}`"),
        })
    })?)
}

/// Forget the cached identification of a domain.
///
/// # Errors
/// Returns cache errors.
pub async fn invalidate_domain(domain: &str) -> laravel::Result<()> {
    if TenancyConfig::for_app(&laravel::config())
        .resolver_cache
        .is_some()
    {
        global(laravel::cache::forget(&domain_cache_key(domain))).await?;
    }
    Ok(())
}

/// Invalidate every cached identification of a tenant — by domain, key or tenant column, the
/// renamed and deleted ones included — by giving the tenant a new generation token
/// (`Tenancy::invalidateResolverCache`). Tokens are UUIDs, so they never repeat, and live twice
/// the resolver TTL, so an entry always expires before the token it was checked against.
///
/// # Errors
/// Returns cache errors.
pub async fn invalidate_tenant(id: &str) -> laravel::Result<()> {
    let Some(ttl) = TenancyConfig::for_app(&laravel::config()).resolver_cache else {
        return Ok(());
    };
    let doubled = ttl.saturating_mul(2);
    global(laravel::cache::put(
        &generation_key(id),
        laravel::str::uuid7().to_string(),
        doubled,
    ))
    .await
}

impl<T: TenantModel> InitializeTenancy<T> {
    /// Find the request's tenant without making it current. `Ok(None)` when the request names
    /// no tenant.
    ///
    /// # Errors
    /// Returns identification, database and cache errors.
    pub async fn identify(&self, request: &Request) -> laravel::Result<Option<CurrentTenant>> {
        match payload_with(self.mode, request, self.path_parameter.as_deref())? {
            Some(payload) => Ok(Some(
                resolve_with(&payload, TenantModelHandle::of::<T>()).await?,
            )),
            None => Ok(None),
        }
    }

    async fn fail(
        &self,
        error: laravel::Error,
        request: Request,
        next: Next,
    ) -> laravel::Result<Response> {
        let Some(tenancy_error) = error.downcast_ref::<Error>().cloned() else {
            return Err(error);
        };
        match &self.on_fail {
            OnFail::Error => Err(error),
            OnFail::Continue => Ok(next.run(request).await),
            OnFail::Respond(respond) => respond(&tenancy_error, &request),
        }
    }
}

impl<T: TenantModel> Middleware for InitializeTenancy<T> {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        if self.mode == Identification::RequestData
            && request.method() == laravel::http::Method::OPTIONS
        {
            return Ok(next.run(request).await);
        }
        let payload = match payload_with(self.mode, &request, self.path_parameter.as_deref()) {
            Ok(payload) => payload,
            Err(_) if self.universal => None,
            Err(error) => return self.fail(error, request, next).await,
        };
        let Some(payload) = payload else {
            if self.universal {
                return Ok(next.run(request).await);
            }
            let error = Error::TenantCouldNotBeIdentified(format!("`{}`", request.path()));
            return self.fail(error.into(), request, next).await;
        };
        let model = TenantModelHandle::of::<T>();
        let tenant = match resolve_with(&payload, model).await {
            Ok(tenant) => tenant,
            Err(error) => return self.fail(error, request, next).await,
        };
        crate::tenancy::initialize_context(tenant.labelled(model.type_id())).await?;
        // The rest of the request, a streamed body and a task the handler started stay the tenant's.
        crate::tenancy::keep_after_request();
        let response = database::scoped(next.run(request)).await;
        crate::tenancy::end_request().await?;
        Ok(response)
    }
}

/// Refuses tenant routes on central domains and central routes on tenant domains
/// (`PreventAccessFromUnwantedDomains`), with `404`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreventAccessFromUnwantedDomains {
    /// Attach to tenant routes: refuse central domains.
    TenantRoutes,
    /// Attach to central routes: refuse every other domain.
    CentralRoutes,
}

impl Middleware for PreventAccessFromUnwantedDomains {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let app = laravel::config();
        let config = TenancyConfig::for_app(&app);
        let central = config.resolved_central_domains(&app.app.url);
        let host = request.host().to_ascii_lowercase();
        let is_central = central.contains(&host);
        let unwanted = match self {
            Self::TenantRoutes => is_central,
            Self::CentralRoutes => !is_central,
        };
        if unwanted {
            return Err(laravel::abort(404));
        }
        Ok(next.run(request).await)
    }
}

/// Keeps a session to the tenant it started in (`ScopeSessions`): the first request stores the
/// tenant's key in the session; later requests for another tenant fail with `403`. Attach it
/// after the identification middleware, on routes with sessions (the `web` group).
#[derive(Debug, Clone, Copy, Default)]
pub struct ScopeSessions;

impl ScopeSessions {
    /// The session key holding the tenant.
    pub const KEY: &'static str = "_tenant_id";
}

impl Middleware for ScopeSessions {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let tenant = crate::tenant_id().ok_or(Error::NotInitialized)?;
        let session = request
            .extension::<laravel::session::Session>()
            .cloned()
            .ok_or(Error::Unsupported(
                "ScopeSessions needs a session (the web group)",
            ))?;
        match session.get::<TenantId>(Self::KEY) {
            None => session.put(Self::KEY, tenant),
            Some(stored) if stored != tenant => return Err(laravel::abort(403)),
            Some(_) => {}
        }
        Ok(next.run(request).await)
    }
}

#[cfg(test)]
mod tests {
    use super::subdomain_of;

    #[test]
    fn subdomains_are_one_label_under_a_central_domain() {
        let central = vec!["support.test".to_owned()];
        assert_eq!(subdomain_of("acme.support.test", &central), Some("acme"));
        assert_eq!(subdomain_of("support.test", &central), None);
        assert_eq!(subdomain_of("a.b.support.test", &central), None);
        assert_eq!(subdomain_of("acmesupport.test", &central), None);
        assert_eq!(subdomain_of("acme.other.test", &central), None);
    }
}
