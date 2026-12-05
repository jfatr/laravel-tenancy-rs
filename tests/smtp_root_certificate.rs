//! A root certificate the TLS trust store can't use is refused when the mailer is built, not on
//! the first send.
#![cfg(feature = "mail-smtp")]

use laravel_tenancy::{Error, mail::Smtp};

#[test]
fn a_pem_block_that_is_not_a_certificate_is_refused() {
    // Valid PEM and base64, but the decoded bytes are not an X.509 certificate.
    let pem = b"-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";

    let error = Smtp::default()
        .add_root_certificate(pem)
        .expect_err("a block that is not a certificate was accepted");

    assert!(
        matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidMailSettings(_))
        ),
        "{error}"
    );
}

#[test]
fn a_pem_without_a_certificate_is_refused() {
    let error = Smtp::default()
        .add_root_certificate(b"not a certificate")
        .expect_err("a PEM without a certificate was accepted");

    assert!(
        matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidMailSettings(_))
        ),
        "{error}"
    );
}

#[test]
fn a_ca_certificate_is_accepted() {
    Smtp::default()
        .add_root_certificate(include_bytes!("fixtures/tls/ca.pem"))
        .unwrap();
}
