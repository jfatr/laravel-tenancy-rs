//! The connection cap reconciles registrations removed directly in the database manager.

#![cfg(feature = "database-sqlite")]
use laravel::{Application, config::database::ConnectionConfig};
use laravel_tenancy::{
    TenancyConfig,
    database::{DatabaseTenancyConfig, lease_connection, register_connection},
};

#[laravel::test]
async fn externally_removed_connection_does_not_count_against_the_cap() {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_config(|config, _| {
            config.set(
                TenancyConfig::default()
                    .database(DatabaseTenancyConfig::default().max_open_connections(Some(2))),
            );
        })
        .create();
    app.scope(async || {
        let manager = laravel::db::manager();
        let register = |name| {
            register_connection(
                name,
                ConnectionConfig::new(format!("sqlite://{name}.sqlite")),
            );
        };
        register("tenant_a");
        register("tenant_b");
        manager.remove_connection("tenant_b");
        register("tenant_c");
        assert!(manager.configuration("tenant_a").is_ok());
        assert!(manager.configuration("tenant_c").is_ok());

        let b = lease_connection("tenant_b").unwrap();
        assert!(manager.configuration("tenant_a").is_err());
        assert!(manager.configuration("tenant_b").is_ok());
        assert!(manager.configuration("tenant_c").is_ok());
        drop(b);
    })
    .await;
}
