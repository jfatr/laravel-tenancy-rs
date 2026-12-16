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

/// laravel-rust's (since 0.3) `Debug` of the typed options redacts the password and leaves out the
/// TLS files and other fields: each of them must still change the fingerprint.
#[cfg(feature = "database-postgres")]
#[test]
fn fingerprint_covers_every_postgres_option() {
    use laravel::config::database::{PostgresOptions, Source};

    let config = |options: PostgresOptions| {
        let mut config = ConnectionConfig::new("postgres://ignored");
        config.source = Source::Postgres(options);
        config
    };
    let base = || {
        PostgresOptions::new()
            .host("db")
            .database("tenant_db")
            .username("tenant")
    };
    let fingerprint = connection_fingerprint(&config(base()));
    assert_eq!(fingerprint, connection_fingerprint(&config(base())));
    for (field, changed) in [
        ("password", base().password("secret")),
        ("ssl_root_cert", base().ssl_root_cert("/ca.pem")),
        ("ssl_client_cert", base().ssl_client_cert("/client.pem")),
        ("ssl_client_key", base().ssl_client_key("/client.key")),
        ("application_name", base().application_name("tenancy")),
        ("options", base().options("-c search_path=tenant")),
    ] {
        assert_ne!(
            fingerprint,
            connection_fingerprint(&config(changed)),
            "{field}"
        );
    }
    assert_ne!(
        connection_fingerprint(&config(base().password("one"))),
        connection_fingerprint(&config(base().password("two"))),
    );
}

/// The same for MySQL's typed options.
#[cfg(feature = "database-mysql")]
#[test]
fn fingerprint_covers_every_mysql_option() {
    use laravel::config::database::{MySqlOptions, Source};

    let config = |options: MySqlOptions| {
        let mut config = ConnectionConfig::new("mysql://ignored");
        config.source = Source::MySql(options);
        config
    };
    let base = || {
        MySqlOptions::new()
            .host("db")
            .database("tenant_db")
            .username("tenant")
    };
    let fingerprint = connection_fingerprint(&config(base()));
    assert_eq!(fingerprint, connection_fingerprint(&config(base())));
    for (field, changed) in [
        ("password", base().password("secret")),
        ("ssl_root_cert", base().ssl_root_cert("/ca.pem")),
        ("ssl_client_cert", base().ssl_client_cert("/client.pem")),
        ("ssl_client_key", base().ssl_client_key("/client.key")),
    ] {
        assert_ne!(
            fingerprint,
            connection_fingerprint(&config(changed)),
            "{field}"
        );
    }
    assert_ne!(
        connection_fingerprint(&config(base().password("one"))),
        connection_fingerprint(&config(base().password("two"))),
    );
}

/// The same typed options as MySQL and as MariaDB open different drivers.
#[cfg(feature = "database-mysql")]
#[test]
fn fingerprint_tells_mysql_from_mariadb() {
    use laravel::config::database::{MySqlOptions, Source};

    let options = || MySqlOptions::new().host("db").database("tenant_db");
    let mut mysql = ConnectionConfig::new("mysql://ignored");
    mysql.source = Source::MySql(options());
    let mut mariadb = mysql.clone();
    mariadb.source = Source::MariaDb(options());

    assert_ne!(
        connection_fingerprint(&mysql),
        connection_fingerprint(&mariadb)
    );
}
