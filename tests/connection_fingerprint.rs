//! A tenant connection's fingerprint changes when its replica endpoints point elsewhere, so
//! `register_connection` replaces the connection.
#![allow(missing_docs)]

use laravel::config::database::{ConnectionConfig, Endpoint};
use laravel_tenancy::database::connection_fingerprint;

#[test]
fn fingerprint_changes_when_the_write_url_changes() {
    let mut old = ConnectionConfig::new("postgres://tenant:secret@primary/tenant_db");
    old.write = Some(Endpoint::new(
        "postgres://tenant:secret@old-writer/tenant_db",
    ));
    let mut moved = old.clone();
    moved.write = Some(Endpoint::new(
        "postgres://tenant:secret@new-writer/tenant_db",
    ));

    assert_ne!(connection_fingerprint(&old), connection_fingerprint(&moved));
}

#[test]
fn fingerprint_changes_when_the_read_url_changes() {
    let mut old = ConnectionConfig::new("postgres://tenant:secret@primary/tenant_db");
    old.read = Some(Endpoint::new(
        "postgres://tenant:secret@old-reader/tenant_db",
    ));
    let mut moved = old.clone();
    moved.read = Some(Endpoint::new(
        "postgres://tenant:secret@new-reader/tenant_db",
    ));

    assert_ne!(connection_fingerprint(&old), connection_fingerprint(&moved));
}
