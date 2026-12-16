//! Per-tenant configuration: mapped attributes, stored overrides and encrypted overrides laid
//! over the application's sections.
#![allow(missing_docs)]

use laravel::{
    Application, config::database::ConnectionConfig, db::Json, event::Event, model::create,
    testing::MakesConsoleRequests,
};
use laravel_tenancy::{
    Error, TenancyConfig, TenancyEnded, Tenant, TenantId, TenantModel,
    tenant_config::{self, TenantSection},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Mutex;
use tempfile::TempDir;

/// Writes a `TenancyEnded` listener makes: when the first tenant ends, set the second tenant's
/// Mail port. Keyed by tenant, so tests running at once don't see each other's entries.
static WRITE_ON_END: Mutex<Vec<(TenantId, TenantId, u16)>> = Mutex::new(Vec::new());

laravel::db::migrations!(fn migrations = "tests/migrations");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Mail {
    from: From,
    host: String,
    port: u16,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct From {
    address: String,
    name: String,
}

impl TenantSection for Mail {
    const KEY: &'static str = "mail";
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Billing {
    stripe_key: String,
    currency: String,
}

impl TenantSection for Billing {
    const KEY: &'static str = "billing";
    const ENCRYPTED: bool = true;
}

/// A section whose optional block needs a mapped attribute to be complete.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Relay {
    smtp: Option<Smtp>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Smtp {
    host: String,
    port: u16,
}

impl TenantSection for Relay {
    const KEY: &'static str = "relay";
}

/// A section with a field serde skips.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Limits {
    max_users: u32,
    #[serde(skip)]
    internal_quota: u32,
}

impl TenantSection for Limits {
    const KEY: &'static str = "limits";
}

/// A section the application never sets.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Unset {
    value: String,
}

impl TenantSection for Unset {
    const KEY: &'static str = "unset";
}

fn app_mail() -> Mail {
    Mail {
        from: From {
            address: "hello@central.test".into(),
            name: "Central".into(),
        },
        host: "smtp.central.test".into(),
        port: 587,
    }
}

fn app_billing() -> Billing {
    Billing {
        stripe_key: "sk_central".into(),
        currency: "usd".into(),
    }
}

async fn setup() -> (TempDir, Application, Tenant, Tenant) {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("app.sqlite").display()
            ),
        )
        .with_providers(|providers| {
            providers.add(laravel_tenancy::service_provider());
        })
        .with_config(|config, _| {
            config.set(
                TenancyConfig::default()
                    .tenant_config::<Mail>([
                        ("from.address", "contact_email"),
                        ("from.name", "name"),
                    ])
                    .tenant_config::<Relay>([("smtp.host", "relay_host")]),
            );
            config.set(app_mail());
            config.set(app_billing());
            config.set(Relay { smtp: None });
            config.set(Limits {
                max_users: 10,
                internal_quota: 7,
            });
        })
        .with_events(|events, _| {
            events.listen(|event: Event<TenancyEnded>| async move {
                let write = {
                    let mut writes = WRITE_ON_END.lock().unwrap();
                    writes
                        .iter()
                        .position(|(ended, _, _)| *ended == event.tenant_id())
                        .map(|index| writes.remove(index))
                };
                if let Some((_, target, port)) = write {
                    tenant_config::set_config::<Mail>(target, json!({ "port": port }))
                        .await
                        .unwrap();
                }
            });
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();
    let (acme, globex) = app
        .scope(async || {
            let acme = create!(Tenant {
                data: Json(json!({
                    "name": "Acme",
                    "contact_email": "team@acme.test",
                    "relay_host": "relay.acme.test"
                }))
            })
            .await?;
            let globex = create!(Tenant {
                data: Json(json!({ "name": "Globex" }))
            })
            .await?;
            Ok::<_, laravel::Error>((acme, globex))
        })
        .await
        .unwrap();
    (directory, app, acme, globex)
}

/// Another connection, on a database file of its own: since laravel-rust 0.4 a transaction on a
/// writable SQLite connection takes the write lock at `BEGIN`, so a second writable connection to
/// the central file would block the central writes these tests make.
fn other_connection(directory: &TempDir) -> laravel::Result<laravel::db::Connection> {
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("other.sqlite").display()
    );
    laravel::db::manager().add_connection("other".to_owned(), ConnectionConfig::new(url));
    laravel::db::connection("other")
}

#[laravel::test]
async fn central_context_reads_the_application_section() -> laravel::Result<()> {
    let (_directory, app, _, _) = setup().await;
    app.scope(async || {
        assert_eq!(tenant_config::config::<Mail>()?, app_mail());
        assert_eq!(tenant_config::config::<Billing>()?, app_billing());
        Ok(())
    })
    .await
}

#[laravel::test]
async fn mapped_attributes_and_overrides_are_laid_over_the_section() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup().await;
    app.scope(async || {
        tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "host": "smtp.acme.test" }))
            .await?;

        let acme = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        let mail = laravel_tenancy::run(&acme, async || tenant_config::config::<Mail>()).await??;
        assert_eq!(
            mail,
            Mail {
                from: From {
                    address: "team@acme.test".into(),
                    name: "Acme".into(),
                },
                host: "smtp.acme.test".into(),
                port: 587,
            }
        );

        // Globex has no contact email and no overrides: only its name is mapped.
        let mail =
            laravel_tenancy::run(&globex, async || tenant_config::config::<Mail>()).await??;
        assert_eq!(mail.from.address, "hello@central.test");
        assert_eq!(mail.from.name, "Globex");
        assert_eq!(mail.host, "smtp.central.test");

        // Overrides win over mapped attributes.
        tenant_config::set_config::<Mail>(
            acme.id.clone(),
            json!({ "from": { "address": "billing@acme.test" } }),
        )
        .await?;
        let acme = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        let mail = laravel_tenancy::run(&acme, async || tenant_config::config::<Mail>()).await??;
        assert_eq!(mail.from.address, "billing@acme.test");
        assert_eq!(mail.from.name, "Acme");
        // `set_config` replaces the previous overrides.
        assert_eq!(mail.host, "smtp.central.test");

        // The central context is untouched.
        assert_eq!(tenant_config::config::<Mail>()?, app_mail());
        Ok(())
    })
    .await
}

#[laravel::test]
async fn writing_the_current_tenant_updates_the_context() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 })).await?;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2525);

            tenant_config::forget_config::<Mail>(acme.id.clone()).await?;
            assert_eq!(tenant_config::config::<Mail>()?.port, 587);
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}

#[laravel::test]
async fn encrypted_overrides_round_trip() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        let stored = tenant_config::set_config::<Billing>(
            acme.id.clone(),
            json!({ "stripe_key": "sk_acme" }),
        )
        .await?;
        let raw = stored
            .internal("config_billing")
            .and_then(|value| value.as_str())
            .expect("encrypted overrides are stored as a string");
        assert!(!raw.contains("sk_acme"));
        assert_eq!(
            tenant_config::overrides::<Billing>(&stored)?,
            Some(json!({ "stripe_key": "sk_acme" }))
        );

        let acme = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        let billing =
            laravel_tenancy::run(&acme, async || tenant_config::config::<Billing>()).await??;
        assert_eq!(
            billing,
            Billing {
                stripe_key: "sk_acme".into(),
                currency: "usd".into(),
            }
        );
        Ok(())
    })
    .await
}

#[laravel::test]
async fn unknown_sections_and_invalid_overrides_error() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        let error = tenant_config::config::<Unset>().unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::ConfigSectionNotSet(_))
        ));
        let error = tenant_config::set_config::<Unset>(acme.id.clone(), json!({ "value": "x" }))
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::ConfigSectionNotSet(_))
        ));

        for overrides in [json!("smtp.acme.test"), json!({ "port": "not a port" })] {
            let error = tenant_config::set_config::<Mail>(acme.id.clone(), overrides)
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<Error>(),
                Some(Error::InvalidTenantConfig(_))
            ));
        }
        Ok(())
    })
    .await
}

#[laravel::test]
async fn writes_inside_central_survive_the_restore() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup().await;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::central(async || {
                tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 })).await
            })
            .await??;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2525);

            laravel_tenancy::run(&globex, async || {
                tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2626 })).await
            })
            .await??;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2626);
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}

#[laravel::test]
async fn overrides_are_validated_with_mapped_attributes() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup().await;
    app.scope(async || {
        // Acme's `relay_host` completes the block the override starts.
        tenant_config::set_config::<Relay>(acme.id.clone(), json!({ "smtp": { "port": 25 } }))
            .await?;
        let acme = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        let relay =
            laravel_tenancy::run(&acme, async || tenant_config::config::<Relay>()).await??;
        assert_eq!(
            relay.smtp,
            Some(Smtp {
                host: "relay.acme.test".into(),
                port: 25,
            })
        );

        // Globex has no `relay_host`: the same override would never read.
        let error = tenant_config::set_config::<Relay>(
            globex.id.clone(),
            json!({ "smtp": { "port": 25 } }),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidTenantConfig(_))
        ));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn sections_without_tenant_values_are_returned_as_set() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        let limits = Limits {
            max_users: 10,
            internal_quota: 7,
        };
        assert_eq!(tenant_config::config::<Limits>()?, limits);
        let in_tenant =
            laravel_tenancy::run(&acme, async || tenant_config::config::<Limits>()).await??;
        assert_eq!(in_tenant, limits);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn encrypted_sections_keep_values_out_of_errors() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        let error =
            tenant_config::set_config::<Billing>(acme.id.clone(), json!({ "stripe_key": 424_242 }))
                .await
                .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidTenantConfig(_))
        ));
        assert!(!error.to_string().contains("424242"));

        let error =
            tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": "smtp-port" }))
                .await
                .unwrap_err();
        assert!(error.to_string().contains("smtp-port"));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_missing_section_is_reported_before_decrypting() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        let mut tenant = Tenant::find_tenant(acme.id.clone())
            .await?
            .unwrap()
            .to_current()?;
        tenant.attributes["data"]["tenancy_config_unset"] = json!("not a payload");
        let error = tenant_config::config_for::<Unset>(&tenant).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::ConfigSectionNotSet(_))
        ));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn writes_by_ending_listeners_survive_the_restore() -> laravel::Result<()> {
    let (_directory, app, acme, globex) = setup().await;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            WRITE_ON_END
                .lock()
                .unwrap()
                .push((globex.id.clone(), acme.id.clone(), 2727));
            laravel_tenancy::run(&globex, async || ()).await?;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2727);

            WRITE_ON_END
                .lock()
                .unwrap()
                .push((acme.id.clone(), acme.id.clone(), 2828));
            laravel_tenancy::reinitialize().await?;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2828);
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}

#[laravel::test]
async fn the_context_carries_no_saved_tenant_attributes() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::central(async || {
                // Jobs copy the hidden context: inside `central` it holds no tenant at all.
                let hidden = |key| laravel::context::get_hidden::<serde_json::Value>(key);
                assert!(hidden("tenancy.tenant").is_none());
                assert!(hidden("tenancy.restores").is_none());
            })
            .await
        })
        .await?
    })
    .await
}

#[laravel::test]
async fn writes_made_without_the_tenancy_api_survive_the_restore() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            laravel_tenancy::central(async || {
                // The model's own write doesn't tell tenancy about it.
                let mut tenant = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
                let mut values = serde_json::Map::new();
                values.insert("tenancy_config_mail".into(), json!({ "port": 2929 }));
                tenant.write_internal(values).await
            })
            .await??;
            assert_eq!(tenant_config::config::<Mail>()?.port, 2929);
            Ok::<_, laravel::Error>(())
        })
        .await?
    })
    .await
}

#[laravel::test]
async fn a_rolled_back_write_is_not_seen_by_the_context() -> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;

        let saved = central
            .transaction(async |_| {
                tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 })).await?;
                // The write happened: the transaction's own connection sees it.
                let written = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
                assert_eq!(written.data.0["tenancy_config_mail"]["port"], 2525);
                Err::<(), _>(laravel::abort_with(500, "rolled back"))
            })
            .await;

        assert_eq!(saved.unwrap_err().to_string(), "rolled back");
        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert!(stored.data.0.get("tenancy_config_mail").is_none());
        assert_eq!(tenant_config::config::<Mail>()?.port, 587);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_write_rolled_back_by_the_central_transaction_is_not_seen_through_another_connection()
-> laravel::Result<()> {
    let (directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        let other = other_connection(&directory)?;

        let saved = central
            .transaction(async |_| {
                other
                    .transaction(async |_| {
                        tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 }))
                            .await
                    })
                    .await?;
                Err::<(), _>(laravel::abort_with(500, "rolled back"))
            })
            .await;

        assert_eq!(saved.unwrap_err().to_string(), "rolled back");
        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert!(stored.data.0.get("tenancy_config_mail").is_none());
        assert_eq!(tenant_config::config::<Mail>()?.port, 587);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn the_last_committed_write_wins_over_an_earlier_one_in_the_parent_transaction()
-> laravel::Result<()> {
    let (_directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;

        central
            .transaction(async |_| {
                tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 })).await?;
                central
                    .transaction(async |_| {
                        tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2626 }))
                            .await
                    })
                    .await?;
                Ok(())
            })
            .await?;

        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert_eq!(stored.data.0["tenancy_config_mail"]["port"], 2626);
        assert_eq!(tenant_config::config::<Mail>()?.port, 2626);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn writes_inside_central_survive_the_restore_within_another_connections_transaction()
-> laravel::Result<()> {
    let (directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        let other = other_connection(&directory)?;

        let inside = other
            .transaction(async |_| {
                laravel_tenancy::central(async || {
                    tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 }))
                        .await
                })
                .await??;
                let port = tenant_config::config::<Mail>()?.port;
                Err::<(), _>(laravel::abort_with(
                    500,
                    format!("rolled back at port {port}"),
                ))
            })
            .await;

        // The central write committed on its own connection.
        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert_eq!(stored.data.0["tenancy_config_mail"]["port"], 2525);
        assert_eq!(inside.unwrap_err().to_string(), "rolled back at port 2525");
        assert_eq!(tenant_config::config::<Mail>()?.port, 2525);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn reinitialize_inside_a_rolled_back_central_transaction_keeps_the_committed_settings()
-> laravel::Result<()> {
    let (directory, app, acme, _) = setup().await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        let other = other_connection(&directory)?;

        let saved = central
            .transaction(async |_| {
                other
                    .transaction(async |_| {
                        tenant_config::set_config::<Mail>(acme.id.clone(), json!({ "port": 2525 }))
                            .await
                    })
                    .await?;
                laravel_tenancy::reinitialize().await?;
                Err::<(), _>(laravel::abort_with(500, "rolled back"))
            })
            .await;

        assert_eq!(saved.unwrap_err().to_string(), "rolled back");
        let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
        assert!(stored.data.0.get("tenancy_config_mail").is_none());
        assert_eq!(tenant_config::config::<Mail>()?.port, 587);
        Ok(())
    })
    .await
}
