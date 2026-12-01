use laravel::config::Env;

/// Typed configuration, the equivalent of stancl/tenancy's `config/tenancy.php`.
///
/// Set it with `Application::configure().with_config(|sections, _| { sections.set(config); })`
/// or let [`service_provider`](crate::service_provider) read it from the environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenancyConfig {
    /// Hosts that belong to the central application, never to a tenant. Subdomain
    /// identification strips one of them from the request's host. When empty, the host of
    /// `APP_URL` is the only central domain.
    pub central_domains: Vec<String>,
    /// Route parameter that path identification reads, as in `/{tenant}/dashboard`.
    pub path_parameter: String,
}

impl Default for TenancyConfig {
    fn default() -> Self {
        Self {
            central_domains: Vec::new(),
            path_parameter: "tenant".into(),
        }
    }
}

impl TenancyConfig {
    /// Read `TENANCY_CENTRAL_DOMAINS` (comma separated) and `TENANCY_PATH_PARAMETER`.
    #[must_use]
    pub fn from_env(env: &Env) -> Self {
        let defaults = Self::default();
        Self {
            central_domains: env
                .get::<String>("TENANCY_CENTRAL_DOMAINS")
                .map(|domains| {
                    domains
                        .split(',')
                        .map(str::trim)
                        .filter(|domain| !domain.is_empty())
                        .map(str::to_ascii_lowercase)
                        .collect()
                })
                .unwrap_or(defaults.central_domains),
            path_parameter: env
                .get("TENANCY_PATH_PARAMETER")
                .unwrap_or(defaults.path_parameter),
        }
    }

    /// Add central domains.
    #[must_use]
    pub fn central_domains(mut self, domains: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.central_domains.extend(
            domains
                .into_iter()
                .map(|domain| domain.into().to_ascii_lowercase()),
        );
        self
    }

    /// The configuration of the current application, or the defaults when no section is set.
    pub(crate) fn current() -> Self {
        laravel::config().get::<Self>().cloned().unwrap_or_default()
    }

    /// The configured central domains, or the host of `APP_URL` when none are configured.
    pub(crate) fn resolved_central_domains(&self) -> Vec<String> {
        if !self.central_domains.is_empty() {
            return self.central_domains.clone();
        }
        let url = &laravel::config().app.url;
        let host = url
            .split_once("://")
            .map_or(url.as_str(), |(_, rest)| rest)
            .split(['/', ':'])
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if host.is_empty() {
            Vec::new()
        } else {
            vec![host]
        }
    }
}
