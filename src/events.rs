//! Events, as stancl/tenancy v4's `Stancl\Tenancy\Events`.
//!
//! Lifecycle order: [`InitializingTenancy`] → [`BootstrappingTenancy`] → bootstrappers →
//! [`TenancyBootstrapped`] → [`TenancyInitialized`]; and [`EndingTenancy`] →
//! [`RevertingToCentralContext`] → bootstrappers revert → [`RevertedToCentralContext`] →
//! [`TenancyEnded`]. The tenant is current while every one of them is dispatched, including
//! `TenancyEnded`, as in v4.
//!
//! Listeners run when the event is dispatched; inside a database transaction Laravel defers
//! them until the transaction commits.

macro_rules! tenant_event {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, laravel::event::Event)]
        pub struct $name {
            /// The tenant the event is about.
            pub tenant: $crate::CurrentTenant,
        }

        impl $name {
            /// The tenant's key.
            #[must_use]
            pub const fn tenant_id(&self) -> $crate::TenantId {
                self.tenant.id
            }
        }
    };
}
pub(crate) use tenant_event;

tenant_event!(
    /// A tenant is about to become current; bootstrappers haven't run.
    InitializingTenancy
);
tenant_event!(
    /// Bootstrappers are about to run.
    BootstrappingTenancy
);
tenant_event!(
    /// Every bootstrapper ran.
    TenancyBootstrapped
);
tenant_event!(
    /// The tenant is current and bootstrapped.
    TenancyInitialized
);
tenant_event!(
    /// The tenant is about to stop being current.
    EndingTenancy
);
tenant_event!(
    /// Bootstrappers are about to revert.
    RevertingToCentralContext
);
tenant_event!(
    /// Every bootstrapper reverted.
    RevertedToCentralContext
);
tenant_event!(
    /// Tenancy ended; the context becomes central right after the listeners return.
    TenancyEnded
);
