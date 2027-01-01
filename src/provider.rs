use crate::{
    Domain, TenancyConfig, Tenant, TenantModel, TenantModelHandle,
    cache::TenantAwareStore,
    commands::{RUN_TENANT_ENV, RUN_TENANT_HEX_ENV, TenantCommand, TenantCommands},
    lifecycle::{self, DomainChange},
};
use laravel::{
    config::{Config, Env},
    container::{Container, Registrar},
    event::Event,
    foundation::ServiceProvider,
    model::{Created, Deleted, Updated},
};
use std::marker::PhantomData;

/// Settings of the `tenancy` cache driver: the store it wraps.
#[derive(Debug, Clone)]
pub struct TenantAwareStoreSettings {
    /// The wrapped store's name.
    pub store: String,
}

/// The equivalent of stancl/tenancy's `TenancyServiceProvider`:
///
/// - reads [`TenancyConfig`] from the environment unless the application sets the section;
/// - turns the tenant model's and [`Domain`]'s `Created`/`Updated`/`Deleted` events into
///   [`lifecycle`] events and runs the configured [pipelines](lifecycle::Pipelines);
/// - registers the `tenants:*` [commands](crate::commands), the
///   [tenant-aware commands](Self::tenant_command) `tenants:run` runs in-process, and the
///   `tenancy` cache driver ([`TenantAwareStore`]);
/// - registers the `tenant` mail driver ([`mail`](crate::mail));
/// - in a `tenants:run` subprocess (the [`RUN_TENANT_ENV`] or [`RUN_TENANT_HEX_ENV`] variable is
///   set), initializes that tenant at boot for the whole process.
///
/// Migrations, identification middleware and job middleware stay application-owned.
pub struct TenancyServiceProvider<T = Tenant> {
    commands: TenantCommands,
    model: PhantomData<fn() -> T>,
}

/// The provider for the default [`Tenant`] model.
#[must_use]
pub fn service_provider() -> TenancyServiceProvider<Tenant> {
    TenancyServiceProvider {
        commands: TenantCommands::default(),
        model: PhantomData,
    }
}

impl<T: TenantModel> TenancyServiceProvider<T> {
    /// The provider for the application's tenant model. Set the same model in the configuration
    /// with [`TenancyConfig::model`] when the application sets the section itself.
    #[must_use]
    pub fn for_model() -> Self {
        Self {
            commands: TenantCommands::default(),
            model: PhantomData,
        }
    }

    /// Let `tenants:run` run `C` in this process, inside [`run`](crate::run) for each tenant,
    /// instead of spawning a subprocess per tenant (jonobuilds' `TenantCommands`).
    #[must_use]
    pub fn tenant_command<C: TenantCommand>(mut self) -> Self {
        self.commands.add::<C>();
        self
    }
}

impl<T> std::fmt::Debug for TenancyServiceProvider<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenancyServiceProvider")
            .field("model", &std::any::type_name::<T>())
            .field("commands", &self.commands)
            .finish()
    }
}

impl<T: TenantModel> ServiceProvider for TenancyServiceProvider<T> {
    fn config(&self, config: &mut Config, env: &Env) {
        if config.get::<TenancyConfig>().is_none() {
            let section = TenancyConfig::from_env(env);
            let section = if std::any::TypeId::of::<T>() == std::any::TypeId::of::<Tenant>() {
                section
            } else {
                section.model::<T>()
            };
            config.set(section);
        }
    }

    fn register(&self, app: &mut Registrar) {
        // A queue worker finds the model of a job's tenant by its type path before it uses it.
        let _ = TenantModelHandle::of::<T>();
        crate::commands::register(app.commands());
        app.commands().add::<crate::commands::RunTenants>();
        app.instance(self.commands.clone());
        crate::mail::register(app.mail());
        app.cache()
            .extend("tenancy", |_app, definition| async move {
                let store = definition
                    .settings::<TenantAwareStoreSettings>()
                    .map_or_else(|_| "redis".to_owned(), |settings| settings.store.clone());
                Ok(TenantAwareStore::new(store))
            });
        let events = app.events();
        events.listen(|event: Event<Created<T>>| async move {
            Box::pin(lifecycle::tenant_created(event.model.to_current()?)).await
        });
        events.listen(|event: Event<Updated<T>>| async move {
            lifecycle::tenant_updated(event.model.to_current()?).await
        });
        events.listen(|event: Event<Deleted<T>>| async move {
            Box::pin(lifecycle::tenant_deleted(event.model.to_current()?)).await
        });
        events.listen(|event: Event<Created<Domain>>| async move {
            lifecycle::domain_changed(
                event.model.domain.clone(),
                event.model.tenant_id.clone(),
                DomainChange::Created,
            )
            .await
        });
        events.listen(|event: Event<Updated<Domain>>| async move {
            // A renamed domain, or one moved to another tenant, also invalidates its old values.
            if event.changes.has(Domain::domain) {
                let previous: &String = event.changes.old(Domain::domain);
                crate::invalidate_domain(previous).await?;
            }
            if event.changes.has(Domain::tenant_id) {
                let previous: &crate::TenantId = event.changes.old(Domain::tenant_id);
                crate::invalidate_tenant(previous).await?;
            }
            lifecycle::domain_changed(
                event.model.domain.clone(),
                event.model.tenant_id.clone(),
                DomainChange::Updated,
            )
            .await
        });
        events.listen(|event: Event<Deleted<Domain>>| async move {
            lifecycle::domain_changed(
                event.model.domain.clone(),
                event.model.tenant_id.clone(),
                DomainChange::Deleted,
            )
            .await
        });
    }

    async fn boot(&self, _app: &Container) -> laravel::Result<()> {
        // A key holding a NUL comes as hex, in the variable read first.
        let (name, id) = match std::env::var_os(RUN_TENANT_HEX_ENV) {
            Some(hex) => (
                RUN_TENANT_HEX_ENV,
                hex.to_str().and_then(crate::current::key_from_hex),
            ),
            None => match std::env::var_os(RUN_TENANT_ENV) {
                Some(id) => (RUN_TENANT_ENV, id.to_str().map(str::to_owned)),
                None => return Ok(()),
            },
        };
        let id = id.ok_or_else(|| {
            let value = std::env::var_os(name).unwrap_or_default();
            laravel::abort_with(
                500,
                format!("{name} is not a tenant key: `{}`", value.display()),
            )
        })?;
        crate::tenancy::boot_process_tenant(id).await
    }
}
