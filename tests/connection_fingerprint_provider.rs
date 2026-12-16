//! A tenant connection's fingerprint changes when the template's password provider changes, so
//! `register_connection` replaces a connection that would keep logging in the old way.
#![allow(missing_docs)]

use laravel::config::database::ConnectionConfig;
use laravel_tenancy::database::connection_fingerprint;

#[test]
fn fingerprint_changes_when_a_password_provider_is_added() {
    let plain = ConnectionConfig::new("postgres://app:secret@primary/tenant_db");
    let provided = plain
        .clone()
        .password_provider(|_| async { Ok("token".to_owned()) });

    assert_ne!(
        connection_fingerprint(&plain),
        connection_fingerprint(&provided)
    );
}
