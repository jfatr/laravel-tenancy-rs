//! A tenant connection derived with its own credentials logs in with them, not with the
//! template's password provider.
#![allow(missing_docs)]

use laravel::config::database::ConnectionConfig;
use laravel_tenancy::database::derive_connection;

fn template() -> ConnectionConfig {
    ConnectionConfig::new("postgres://central@db.example.test/central")
        .password_provider(|_| async { Ok("iam-token".to_owned()) })
}

#[test]
fn credentials_drop_the_template_password_provider() {
    let derived =
        derive_connection(template(), Some("tenant_acme"), Some(("acme", "generated"))).unwrap();

    assert!(derived.password_provider.is_none());
}

#[test]
fn the_template_login_keeps_its_password_provider() {
    let derived = derive_connection(template(), Some("tenant_acme"), None).unwrap();

    assert!(derived.password_provider.is_some());
}
