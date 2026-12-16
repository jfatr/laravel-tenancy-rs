use crate::{
    Bootstrappers, TenancyBootstrapper, Tenant, TenantModel, TenantModelHandle,
    database::DatabaseTenancyConfig,
};
use laravel::config::{Config, Env};
use std::borrow::Cow;

/// Typed configuration, the equivalent of stancl/tenancy's `config/tenancy.php`.
///
/// Set it with `Application::configure().with_config(|sections, _| { sections.set(config); })`
/// or let [`service_provider`](crate::service_provider) read it from the environment.
#[derive(Debug, Clone)]
pub struct TenancyConfig {
    /// Hosts that belong to the central application, never to a tenant. Subdomain
    /// identification strips one of them from the request's host. When empty, the host of
    /// `APP_URL` is the only central domain.
    pub central_domains: Vec<String>,
    /// Route parameter that path identification reads, as in `/{tenant}/dashboard`.
    pub path_parameter: String,
    /// Tenants carry their domain in this column instead of the `domains` table
    /// (`SingleDomainTenant`).
    pub single_domain_column: Option<String>,
    /// Column path and request-data identification match instead of the key (for example a
    /// `slug`). `None` matches the key.
    pub tenant_column: Option<String>,
    /// Where request-data identification reads the tenant.
    pub request_data: RequestDataConfig,
    /// Cache identified tenants for this long (`resolvers.*.cache`). `None` disables the cache.
    pub resolver_cache: Option<std::time::Duration>,
    /// Pipelines run when tenants are created and deleted.
    pub pipelines: crate::lifecycle::Pipelines,
    /// Prefix of tenant storage directories, `tenant` (`filesystem.suffix_base`).
    pub storage_suffix_base: String,
    /// Bootstrappers that run when a tenant becomes current, in order.
    pub bootstrappers: Bootstrappers,
    /// The tenant model (`tenancy.models.tenant`).
    pub model: TenantModelHandle,
    /// Multi-database settings.
    pub database: DatabaseTenancyConfig,
    /// PostgreSQL row-level security settings.
    pub rls: crate::rls::RlsConfig,
    /// Tenant attributes that fill configuration fields (`tenancy.tenant_config`), read through
    /// [`tenant_config::config`](crate::tenant_config::config).
    pub tenant_config: crate::tenant_config::TenantConfigMap,
}

impl Default for TenancyConfig {
    fn default() -> Self {
        Self {
            central_domains: Vec::new(),
            path_parameter: "tenant".into(),
            single_domain_column: None,
            tenant_column: None,
            request_data: RequestDataConfig::default(),
            resolver_cache: None,
            pipelines: crate::lifecycle::Pipelines::default(),
            storage_suffix_base: "tenant".into(),
            bootstrappers: Bootstrappers::default(),
            model: TenantModelHandle::with_pending::<Tenant>(),
            database: DatabaseTenancyConfig::default(),
            rls: crate::rls::RlsConfig::default(),
            tenant_config: crate::tenant_config::TenantConfigMap::default(),
        }
    }
}

impl TenancyConfig {
    /// Read `TENANCY_CENTRAL_DOMAINS` (comma separated), `TENANCY_PATH_PARAMETER` and the other
    /// `TENANCY_*` variables, such as `TENANCY_MAX_OPEN_CONNECTIONS`.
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
            single_domain_column: env.get("TENANCY_SINGLE_DOMAIN_COLUMN"),
            tenant_column: env.get("TENANCY_TENANT_COLUMN"),
            request_data: defaults.request_data,
            resolver_cache: env
                .get::<u64>("TENANCY_RESOLVER_CACHE_SECONDS")
                .filter(|seconds| *seconds > 0)
                .map(std::time::Duration::from_secs),
            pipelines: defaults.pipelines,
            storage_suffix_base: env
                .get("TENANCY_STORAGE_SUFFIX_BASE")
                .unwrap_or(defaults.storage_suffix_base),
            bootstrappers: defaults.bootstrappers,
            model: defaults.model,
            database: DatabaseTenancyConfig {
                central_connection: env.get("TENANCY_CENTRAL_CONNECTION"),
                template_tenant_connection: env.get("TENANCY_TEMPLATE_CONNECTION"),
                prefix: env
                    .get("TENANCY_DATABASE_PREFIX")
                    .unwrap_or(defaults.database.prefix),
                suffix: env
                    .get("TENANCY_DATABASE_SUFFIX")
                    .unwrap_or(defaults.database.suffix),
                max_open_connections: env.get("TENANCY_MAX_OPEN_CONNECTIONS"),
                ..defaults.database
            },
            rls: crate::rls::RlsConfig {
                username: env.get("TENANCY_RLS_USERNAME"),
                password: env.get("TENANCY_RLS_PASSWORD"),
                ..defaults.rls
            },
            tenant_config: defaults.tenant_config,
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

    /// Use the application's tenant model.
    #[must_use]
    pub fn model<T: TenantModel>(mut self) -> Self {
        self.model = TenantModelHandle::of::<T>();
        self
    }

    /// Use the application's tenant model, which has pending tenants.
    #[must_use]
    pub fn model_with_pending<T: crate::HasPending>(mut self) -> Self {
        self.model = TenantModelHandle::with_pending::<T>();
        self
    }

    /// Set the multi-database settings.
    #[must_use]
    pub fn database(mut self, database: DatabaseTenancyConfig) -> Self {
        self.database = database;
        self
    }

    /// Set the tenant pipelines.
    #[must_use]
    pub fn pipelines(mut self, pipelines: crate::lifecycle::Pipelines) -> Self {
        self.pipelines = pipelines;
        self
    }

    /// Add a bootstrapper after the ones already configured.
    #[must_use]
    pub fn bootstrapper(mut self, bootstrapper: impl TenancyBootstrapper) -> Self {
        self.bootstrappers = self.bootstrappers.with(bootstrapper);
        self
    }

    /// Fill fields of the section `S` with tenant attributes, as `(dotted path, attribute)`
    /// pairs (v4's `tenancy.tenant_config` map):
    ///
    /// ```ignore
    /// TenancyConfig::default().tenant_config::<Billing>([("currency", "billing_currency")])
    /// ```
    ///
    /// Read the result with [`tenant_config::config`](crate::tenant_config::config).
    #[must_use]
    pub fn tenant_config<S: crate::tenant_config::TenantSection>(
        mut self,
        mapping: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (path, attribute) in mapping {
            self.tenant_config.set::<S>(path, attribute);
        }
        self
    }

    /// The configuration of the current application, or the defaults when no section is set
    /// (also outside the application, such as while routes are registered).
    #[must_use]
    pub fn current_or_default() -> Self {
        laravel::context::Context::current().map_or_else(Self::default, |_| Self::current())
    }

    /// The configuration of the current application, or the defaults when no section is set.
    pub(crate) fn current() -> Self {
        laravel::config().get::<Self>().cloned().unwrap_or_default()
    }

    /// Borrow the active application's section without copying bootstrappers and settings.
    pub(crate) fn for_app(app: &Config) -> Cow<'_, Self> {
        app.get::<Self>()
            .map_or_else(|| Cow::Owned(Self::default()), Cow::Borrowed)
    }

    /// The configured central domains, or the host of `APP_URL` when none are configured.
    pub(crate) fn resolved_central_domains(&self, app_url: &str) -> Cow<'_, [String]> {
        if !self.central_domains.is_empty() {
            return Cow::Borrowed(&self.central_domains);
        }
        let host = app_url
            .split_once("://")
            .map_or(app_url, |(_, rest)| rest)
            .split(['/', ':'])
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if host.is_empty() {
            Cow::Borrowed(&[])
        } else {
            Cow::Owned(vec![host])
        }
    }
}

/// Where `RequestDataTenantResolver` reads the tenant, in this order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestDataConfig {
    /// Header name, `X-Tenant` by default.
    pub header: Option<String>,
    /// Query string parameter, `tenant` by default.
    pub query_parameter: Option<String>,
    /// Cookie name, `tenant` by default. Cookies of the `web` group are decrypted by
    /// `EncryptCookies` before route middleware runs.
    pub cookie: Option<String>,
}

impl Default for RequestDataConfig {
    fn default() -> Self {
        Self {
            header: Some("X-Tenant".into()),
            query_parameter: Some("tenant".into()),
            cookie: Some("tenant".into()),
        }
    }
}
