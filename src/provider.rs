use crate::TenancyConfig;
use laravel::{
    config::{Config, Env},
    foundation::ServiceProvider,
};

/// Reads [`TenancyConfig`] from the environment unless the application sets the section.
/// Migrations, identification middleware and job middleware stay application-owned.
#[must_use]
pub fn service_provider() -> impl ServiceProvider {
    TenancyServiceProvider
}

#[derive(Debug)]
struct TenancyServiceProvider;

impl ServiceProvider for TenancyServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        if config.get::<TenancyConfig>().is_none() {
            config.set(TenancyConfig::from_env(env));
        }
    }
}
