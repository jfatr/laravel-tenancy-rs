//! Route and URL helpers: `CloneRoutesAsTenant`, `CrossDomainRedirect` and tenant URLs.
//!
//! laravel-rust can't change the root URL or add default route parameters per context
//! (`RootUrlBootstrapper`, `UrlGeneratorBootstrapper`); build tenant URLs explicitly instead.

use crate::InitializeTenancy;
use laravel::{http::Redirect, routing::Router};

/// Register `routes` twice: as central routes, and as tenant routes under `/{tenant}` with path
/// identification (`CloneRoutesAsTenant`). Handlers read the tenant with
/// [`tenant_id`](crate::tenant_id); it is `None` on the central copies.
pub fn clone_routes_as_tenant(route: &mut Router, routes: impl Fn(&mut Router)) {
    route.group(&routes);
    let parameter = crate::TenancyConfig::current_or_default().path_parameter;
    route
        .prefix(&format!("/{{{parameter}}}"))
        .middleware(InitializeTenancy::by_path())
        .group(&routes);
}

/// The URL of `path` on a tenant's domain, with the scheme of `APP_URL`. A bare subdomain
/// (`acme`) is placed under the first central domain.
#[must_use]
pub fn tenant_url(domain: &str, path: &str) -> String {
    let config = crate::TenancyConfig::current();
    let url = &laravel::config().app.url;
    let scheme = url.split_once("://").map_or("https", |(scheme, _)| scheme);
    let host = if domain.contains('.') {
        domain.to_owned()
    } else {
        match config.resolved_central_domains().first() {
            Some(central) => format!("{domain}.{central}"),
            None => domain.to_owned(),
        }
    };
    format!("{scheme}://{host}/{}", path.trim_start_matches('/'))
}

/// Redirect to `path` on a tenant's domain (`CrossDomainRedirect`).
#[must_use]
pub fn redirect_to_domain(domain: &str, path: &str) -> Redirect {
    Redirect::to(tenant_url(domain, path))
}
