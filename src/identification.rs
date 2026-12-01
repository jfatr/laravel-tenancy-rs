//! Middleware that identifies the request's tenant, as stancl/tenancy's `InitializeTenancyBy*`.

use crate::{Domain, Error, TenancyConfig, Tenant, TenantId, TenantModel, end, initialize};
use laravel::http::{Middleware, Next, Request, Response};
use std::{fmt, marker::PhantomData};

/// How [`InitializeTenancy`] finds the tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Identification {
    /// The whole host is a row of `domains` (`acme.com`). Central domains are refused.
    Domain,
    /// The host is `{subdomain}.{central domain}` and `{subdomain}` is a row of `domains`.
    Subdomain,
    /// [`Subdomain`](Self::Subdomain) for hosts under a central domain, otherwise
    /// [`Domain`](Self::Domain).
    DomainOrSubdomain,
    /// The route parameter [`TenancyConfig::path_parameter`] (`/{tenant}/...`) holds the
    /// tenant's key.
    Path,
    /// The `X-Tenant` header holds the tenant's key.
    RequestHeader,
}

/// Route middleware that identifies the tenant, makes it current for the rest of the request,
/// and ends tenancy when the handler returns. Unidentified requests fail with
/// [`Error::TenantCouldNotBeIdentified`] (`404`).
///
/// ```ignore
/// route.domain("{tenant}.support.test")
///     .middleware(InitializeTenancy::by_subdomain())
///     .group(|route| { route.get("/issues", issues::index); });
///
/// route.middleware(InitializeTenancy::by_path().model::<Customer>())
///     .group(|route| { route.get("/{tenant}/issues", issues::index); });
/// ```
///
/// The middleware reads route parameters, so attach it to routes or groups, not as global
/// middleware.
pub struct InitializeTenancy<T = Tenant> {
    mode: Identification,
    tenant: PhantomData<fn() -> T>,
}

impl InitializeTenancy<Tenant> {
    /// Identify by full domain.
    #[must_use]
    pub const fn by_domain() -> Self {
        Self::new(Identification::Domain)
    }

    /// Identify by subdomain of a central domain.
    #[must_use]
    pub const fn by_subdomain() -> Self {
        Self::new(Identification::Subdomain)
    }

    /// Identify by subdomain under a central domain, otherwise by full domain.
    #[must_use]
    pub const fn by_domain_or_subdomain() -> Self {
        Self::new(Identification::DomainOrSubdomain)
    }

    /// Identify by the tenant route parameter.
    #[must_use]
    pub const fn by_path() -> Self {
        Self::new(Identification::Path)
    }

    /// Identify by the `X-Tenant` header.
    #[must_use]
    pub const fn by_request_header() -> Self {
        Self::new(Identification::RequestHeader)
    }

    /// Identify with `mode`.
    #[must_use]
    pub const fn new(mode: Identification) -> Self {
        Self {
            mode,
            tenant: PhantomData,
        }
    }
}

impl<T> InitializeTenancy<T> {
    /// Use the application's tenant model instead of [`Tenant`].
    #[must_use]
    pub const fn model<U: TenantModel>(self) -> InitializeTenancy<U> {
        InitializeTenancy {
            mode: self.mode,
            tenant: PhantomData,
        }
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
            tenant: PhantomData,
        }
    }
}

impl<T> fmt::Debug for InitializeTenancy<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InitializeTenancy")
            .field("mode", &self.mode)
            .field("model", &std::any::type_name::<T>())
            .finish()
    }
}

impl<T: TenantModel> InitializeTenancy<T> {
    /// Find the request's tenant without making it current.
    ///
    /// # Errors
    /// Returns [`Error::TenantCouldNotBeIdentified`] or [`Error::CentralDomain`] when no tenant
    /// matches, and database errors unchanged.
    pub async fn identify(&self, request: &Request) -> laravel::Result<T> {
        let config = TenancyConfig::current();
        let host = request.host().to_ascii_lowercase();
        let central = config.resolved_central_domains();
        let found = match self.mode {
            Identification::Domain => by_domain(&host, &central).await?,
            Identification::Subdomain => match subdomain_of(&host, &central) {
                Some(subdomain) => by_domain_row(subdomain).await?,
                None => None,
            },
            Identification::DomainOrSubdomain => match subdomain_of(&host, &central) {
                Some(subdomain) => by_domain_row(subdomain).await?,
                None => by_domain(&host, &central).await?,
            },
            Identification::Path => match request.route(&config.path_parameter) {
                Some(key) => by_key(key),
                None => None,
            },
            Identification::RequestHeader => match request.header("x-tenant") {
                Some(key) => by_key(key),
                None => None,
            },
        };
        let id = found.ok_or_else(|| Error::TenantCouldNotBeIdentified(self.subject(request)))?;
        Ok(T::find_tenant(id)
            .await?
            .ok_or_else(|| Error::TenantCouldNotBeIdentified(self.subject(request)))?)
    }

    fn subject(&self, request: &Request) -> String {
        match self.mode {
            Identification::Path => format!("path `{}`", request.path()),
            Identification::RequestHeader => "the `X-Tenant` header".into(),
            _ => format!("domain `{}`", request.host()),
        }
    }
}

async fn by_domain(host: &str, central: &[String]) -> laravel::Result<Option<TenantId>> {
    if central.iter().any(|domain| domain == host) {
        return Err(Error::CentralDomain(host.into()).into());
    }
    by_domain_row(host).await
}

async fn by_domain_row(domain: &str) -> laravel::Result<Option<TenantId>> {
    Ok(Domain::find_by_domain(domain)
        .await?
        .map(|domain| domain.tenant_id))
}

/// A malformed key identifies no tenant, rather than failing with a parse error.
fn by_key(key: &str) -> Option<TenantId> {
    key.trim().parse().ok()
}

/// The single label in front of a central domain, as `acme` in `acme.support.test`.
fn subdomain_of<'a>(host: &'a str, central: &[String]) -> Option<&'a str> {
    central.iter().find_map(|domain| {
        let subdomain = host.strip_suffix(domain.as_str())?.strip_suffix('.')?;
        (!subdomain.is_empty() && !subdomain.contains('.')).then_some(subdomain)
    })
}

impl<T: TenantModel> Middleware for InitializeTenancy<T> {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let tenant = self.identify(&request).await?;
        initialize(&tenant).await?;
        let response = next.run(request).await;
        end().await?;
        Ok(response)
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
