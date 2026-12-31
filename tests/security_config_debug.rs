//! The configuration's `Debug` text, which applications log, holds no password.
#![allow(missing_docs)]

use laravel_tenancy::{TenancyConfig, rls::RlsConfig};

#[test]
fn debug_redacts_the_rls_password() {
    let config = TenancyConfig {
        rls: RlsConfig {
            username: Some("tenancy_rls".into()),
            password: Some("hunter2".into()),
            ..RlsConfig::default()
        },
        ..TenancyConfig::default()
    };
    for text in [format!("{config:?}"), format!("{:#?}", config.rls)] {
        assert!(!text.contains("hunter2"), "{text}");
        assert!(text.contains("tenancy_rls"), "{text}");
    }
}
