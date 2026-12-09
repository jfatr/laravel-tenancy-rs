//! Single-database tenancy end to end: scoping, run/initialize/end, events, identification
//! middleware and queued jobs.

mod support;

use laravel::{
    model::{create, update},
    testing::prelude::*,
};
use laravel_tenancy::{BelongsToTenant, Error, TenantModel};
use support::*;

#[laravel::test]
async fn scoped_queries_isolate_two_tenants() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        let titles = |issues: Vec<Issue>| issues.into_iter().map(|i| i.title).collect::<Vec<_>>();

        let seen = laravel_tenancy::run(&acme, async || {
            Issue::scoped().order_by(Issue::title).get().await
        })
        .await??;
        assert_eq!(titles(seen), ["acme: login broken", "acme: slow search"]);

        let seen = laravel_tenancy::run(&globex, async || Issue::scoped().get().await).await??;
        assert_eq!(titles(seen), ["globex: invoice missing"]);

        // Another tenant's row can't be found by key from inside a tenant.
        let foreign = Issue::for_tenant(globex.id.clone()).first().await?.unwrap();
        let found = laravel_tenancy::run(&acme, async || {
            Issue::scoped()
                .filter(Issue::id.eq(foreign.id))
                .first()
                .await
        })
        .await??;
        assert!(found.is_none());

        // The central context sees every tenant, as stancl's TenantScope does...
        assert_eq!(Issue::scoped().count().await?, 3);
        assert_eq!(Issue::central().count().await?, 3);
        // ...unless the query asks to fail closed.
        let error = Issue::strict().unwrap_err();
        assert_eq!(error.downcast_ref::<Error>(), Some(&Error::NotInitialized));
        let inside =
            laravel_tenancy::run(&globex, async || Issue::strict()?.count().await).await??;
        assert_eq!(inside, 1);

        // Opting out inside a tenant.
        let everything =
            laravel_tenancy::run(&acme, async || Issue::central().count().await).await??;
        assert_eq!(everything, 3);
        Ok(())
    })
    .await
}

#[laravel::test]
async fn creates_fill_the_tenant_and_updates_cannot_move_rows() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, globex } = world(&app).await;

    app.scope(async || {
        let issue = laravel_tenancy::run(&acme, async || create!(Issue { title: "filled" }).await)
            .await??;
        assert_eq!(issue.tenant_id, acme.id.clone());

        // An explicit tenant is kept, so central code can create rows for any tenant.
        let issue = create!(Issue {
            title: "central",
            tenant_id: globex.id.clone()
        })
        .await?;
        assert_eq!(issue.tenant_id, globex.id.clone());

        // Tenant code can't move a row to another tenant...
        let mut moved = Issue::for_tenant(acme.id.clone()).first().await?.unwrap();
        let error = laravel_tenancy::run(&acme, async || {
            update!(moved {
                tenant_id: globex.id.clone()
            })
            .await
        })
        .await?
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Error>(),
            Some(&Error::TenantChanged("Issue"))
        );
        // ...but may change other columns.
        let mut renamed = Issue::for_tenant(acme.id.clone()).first().await?.unwrap();
        laravel_tenancy::run(&acme, async || update!(renamed { title: "renamed" }).await).await??;

        // Central code may reassign it.
        let mut reassigned = Issue::for_tenant(acme.id.clone()).first().await?.unwrap();
        update!(reassigned {
            tenant_id: globex.id.clone()
        })
        .await?;
        assert_eq!(reassigned.tenant_id, globex.id.clone());
        Ok(())
    })
    .await
}

#[laravel::test]
async fn run_restores_the_previous_context_and_dispatches_events() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, globex } = world(&app).await;
    let (a, g) = (acme.id.clone(), globex.id.clone());

    app.scope(async || {
        assert!(!laravel_tenancy::initialized());
        laravel_tenancy::initialize(&acme).await?;
        laravel_tenancy::initialize(&acme).await?; // Already current: no events.
        assert_eq!(laravel_tenancy::tenant_id(), Some(a.clone()));
        assert_eq!(
            laravel::context::get::<String>("tenant_id"),
            Some(a.clone()),
            "logged"
        );
        assert_eq!(
            laravel_tenancy::tenant::<laravel_tenancy::Tenant>()
                .unwrap()
                .data
                .0["name"],
            "Acme"
        );

        let nested = laravel_tenancy::run(&globex, async || {
            let inner = laravel_tenancy::central(async || laravel_tenancy::tenant_id()).await?;
            Ok::<_, laravel::Error>((laravel_tenancy::tenant_id(), inner))
        })
        .await??;
        assert_eq!(nested, (Some(g.clone()), None));
        assert_eq!(
            laravel_tenancy::tenant_id(),
            Some(a.clone()),
            "acme is current again"
        );

        laravel_tenancy::end().await?;
        laravel_tenancy::end().await?; // Already central: no events.
        assert!(!laravel_tenancy::initialized());
        assert!(laravel_tenancy::tenant::<laravel_tenancy::Tenant>().is_none());
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        audit(&app).await,
        [
            format!("initialized {a}"),
            // run(globex) replaces acme...
            format!("ended {a}"),
            format!("initialized {g}"),
            // ...central() leaves globex and restores it...
            format!("ended {g}"),
            format!("initialized {g}"),
            // ...and run() restores acme, which end() ends.
            format!("ended {g}"),
            format!("initialized {a}"),
            format!("ended {a}"),
        ]
    );
    Ok(())
}

#[laravel::test]
async fn requests_are_identified_by_domain_subdomain_path_and_header() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, globex } = world(&app).await;
    let acme_titles = json!(["acme: login broken", "acme: slow search"]);
    let globex_titles = json!(["globex: invoice missing"]);

    app.get("http://acme.com/domain/issues")
        .await
        .assert_ok()
        .assert_exact_json(acme_titles.clone());
    app.get("http://globex.com/domain/issues")
        .await
        .assert_ok()
        .assert_exact_json(globex_titles.clone());
    app.get("http://acme.support.test/subdomain/issues")
        .await
        .assert_exact_json(acme_titles.clone());
    app.get("http://globex.support.test/either/issues")
        .await
        .assert_exact_json(globex_titles.clone());
    app.get("http://acme.com/either/issues")
        .await
        .assert_exact_json(acme_titles.clone());
    app.get(format!("http://{CENTRAL}/{}/issues", globex.id.clone()))
        .await
        .assert_exact_json(globex_titles.clone());
    app.get(format!("http://{CENTRAL}/header/issues"))
        .header("x-tenant", acme.id.clone())
        .await
        .assert_exact_json(acme_titles);

    // The central application is never a tenant, and unknown hosts and keys are not found.
    app.get(format!("http://{CENTRAL}/domain/issues"))
        .await
        .assert_not_found();
    app.get(format!("http://{CENTRAL}/subdomain/issues"))
        .await
        .assert_not_found();
    app.get("http://unknown.com/domain/issues")
        .await
        .assert_not_found();
    app.get("http://nested.acme.support.test/subdomain/issues")
        .await
        .assert_not_found();
    app.get(format!("http://{CENTRAL}/not-a-uuid/issues"))
        .await
        .assert_not_found();
    app.get(format!("http://{CENTRAL}/{}/issues", laravel::str::uuid()))
        .await
        .assert_not_found();
    app.get(format!("http://{CENTRAL}/header/issues"))
        .await
        .assert_not_found();
    // Routes without the middleware stay central.
    app.get(format!("http://{CENTRAL}/central/issues"))
        .await
        .assert_ok()
        .assert_json_count(3);

    // Every identified request initializes and then ends tenancy.
    let events = audit(&app).await;
    assert_eq!(events.len(), 14, "{events:?}");
    assert!(
        events
            .chunks(2)
            .all(|pair| pair[0].starts_with("initialized") && pair[1].starts_with("ended"))
    );
    Ok(())
}

#[laravel::test]
async fn http_creates_belong_to_the_identified_tenant() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { globex, .. } = world(&app).await;

    app.post(format!("http://{CENTRAL}/{}/issues", globex.id.clone()))
        .json(json!({ "title": "globex: new" }))
        .await
        .assert_ok()
        .assert_json_path("tenant_id", globex.id.clone());
    let count = app
        .scope(async || Issue::for_tenant(globex.id.clone()).count().await)
        .await?;
    assert_eq!(count, 2);
    Ok(())
}

#[laravel::test]
async fn an_application_tenant_model_can_be_identified() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let customer = app
        .scope(async || {
            create!(Customer {
                id: "initech",
                name: "Initech"
            })
            .await
        })
        .await?;

    app.get(format!("http://{CENTRAL}/customers/{}/name", customer.id))
        .await
        .assert_ok()
        .assert_see("Initech");
    let found = app
        .scope(async || Customer::find_tenant(customer.id.clone()).await)
        .await?
        .unwrap();
    assert_eq!(found.tenant_key(), customer.id);
    Ok(())
}

#[laravel::test]
async fn queued_jobs_run_for_the_tenant_they_were_dispatched_for() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, globex } = world(&app).await;
    let (a, g) = (acme.id.clone(), globex.id.clone());

    app.scope(async || {
        laravel_tenancy::run(&acme, async || {
            CountIssues {
                label: "carried".into(),
                reinitialize: false,
            }
            .dispatch()
            .await
        })
        .await??;
        laravel_tenancy::run(&globex, async || {
            CountIssues {
                label: "reinitialized".into(),
                reinitialize: true,
            }
            .dispatch()
            .await
        })
        .await??;
        CountIssues {
            label: "central".into(),
            reinitialize: true,
        }
        .dispatch()
        .await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;

    assert_eq!(
        audit(&app).await,
        [
            format!("initialized {a}"),
            format!("carried job {a} sees 2"),
            format!("ended {a}"),
            format!("initialized {g}"),
            // The middleware reloads the tenant and initializes it afresh in the job.
            format!("initialized {g}"),
            format!("reinitialized job {g} sees 1"),
            format!("ended {g}"),
            format!("ended {g}"),
            "central job central sees 3".to_owned(),
        ]
    );
    Ok(())
}

#[laravel::test]
async fn jobs_of_deleted_tenants_fail() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;

    let result = app
        .scope(async || {
            laravel_tenancy::run(&acme, async || {
                laravel_tenancy::Tenant::query()
                    .filter(laravel_tenancy::Tenant::id.eq(acme.id.clone()))
                    .delete()
                    .await?;
                CountIssues {
                    label: "orphan".into(),
                    reinitialize: true,
                }
                .dispatch()
                .await
            })
            .await?
        })
        .await;
    let error = result.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Error>(),
        Some(&Error::TenantNotFound(acme.id.clone())),
        "{error}"
    );
    Ok(())
}

#[laravel::test]
async fn central_restores_the_tenant_of_the_model_it_was_initialized_with() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let customer = create!(Customer {
            id: "initech",
            name: "Initech"
        })
        .await?;
        // A row of the configured tenant model with the same key.
        create!(laravel_tenancy::Tenant {
            id: customer.id.clone(),
            data: laravel::db::Json(serde_json::json!({ "name": "Other" }))
        })
        .await?;
        laravel_tenancy::initialize(&customer).await?;

        laravel_tenancy::central(async || ()).await?;

        let restored = laravel_tenancy::tenant::<Customer>().map(|customer| customer.name);
        assert_eq!(restored.as_deref(), Some("Initech"));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_dropped_central_restores_the_tenant_before_queries_run() -> laravel::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::task::Poll;

    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;
    app.scope(async || {
        laravel_tenancy::initialize(&acme).await?;
        // laravel-rust's SQLite worker thread can answer a query before its reply is first
        // polled, so a restore may finish without waiting: try until one waits.
        let mut waited = false;
        for _ in 0..200 {
            let finished = AtomicBool::new(false);
            let mut call = Box::pin(laravel_tenancy::central(|| async {
                finished.store(true, SeqCst);
            }));
            // Drop the call (as a timeout would) while the restore is waiting, after the callback.
            let waiting_after_callback = std::future::poll_fn(|cx| match call.as_mut().poll(cx) {
                Poll::Ready(_) => Poll::Ready(false),
                Poll::Pending if finished.load(SeqCst) => Poll::Ready(true),
                Poll::Pending => Poll::Pending,
            })
            .await;
            drop(call);

            assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id.clone()));
            assert_eq!(Issue::scoped().count().await?, 2);
            if waiting_after_callback {
                waited = true;
                break;
            }
        }
        assert!(waited, "the restore never waited");
        Ok(())
    })
    .await
}

#[laravel::test]
async fn writes_through_another_model_leave_the_current_tenant_alone() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let customer = create!(Customer {
            id: "initech",
            name: "Initech"
        })
        .await?;
        // A row of the configured tenant model with the same key.
        create!(laravel_tenancy::Tenant {
            id: customer.id.clone(),
            data: laravel::db::Json(serde_json::json!({ "name": "Other" }))
        })
        .await?;
        laravel_tenancy::initialize(&customer).await?;

        let mut values = serde_json::Map::new();
        values.insert("tenancy_note".into(), serde_json::json!(1));
        laravel_tenancy::TenancyConfig::current_or_default()
            .model
            .write_internal(customer.id, values)
            .await?;

        let current = laravel_tenancy::tenant::<Customer>().map(|customer| customer.name);
        assert_eq!(current.as_deref(), Some("Initech"));
        Ok(())
    })
    .await
}

/// A typed `run` given the very copy a model-less context stores changes nothing, so an internal
/// write inside it stays in the context after it ends.
#[laravel::test]
async fn a_typed_run_over_the_same_labelled_copy_keeps_its_writes() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;
    app.scope(async || {
        laravel_tenancy::initialize_current(acme.to_current()?).await?;
        laravel_tenancy::run(&acme, async || {
            let mut values = serde_json::Map::new();
            values.insert("tenancy_note".into(), serde_json::json!(1));
            laravel_tenancy::TenancyConfig::current_or_default()
                .model
                .write_internal(acme.id.clone(), values)
                .await
        })
        .await??;
        let current = laravel_tenancy::current().expect("acme stays current");
        assert_eq!(current.id, acme.id);
        assert_eq!(current.attributes["data"]["tenancy_note"], 1);
        laravel_tenancy::end().await?;
        Ok(())
    })
    .await
}

#[laravel::test]
async fn a_typed_run_over_the_same_unlabelled_copy_keeps_its_writes() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;
    app.scope(async || {
        // A copy of no known model, with the very attributes of Acme's row.
        let copy =
            laravel_tenancy::CurrentTenant::new(acme.id.clone(), serde_json::to_value(&acme)?);
        laravel_tenancy::initialize_current(copy).await?;
        laravel_tenancy::run(&acme, async || {
            let mut values = serde_json::Map::new();
            values.insert("tenancy_note".into(), serde_json::json!(1));
            laravel_tenancy::TenancyConfig::current_or_default()
                .model
                .write_internal(acme.id.clone(), values)
                .await
        })
        .await??;
        let current = laravel_tenancy::current().expect("acme stays current");
        assert_eq!(current.attributes["data"]["tenancy_note"], 1);
        laravel_tenancy::end().await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;
    // The same copy is neither initialized again nor restored.
    assert_eq!(
        audit(&app).await,
        [
            format!("initialized {}", acme.id),
            format!("ended {}", acme.id)
        ]
    );
    Ok(())
}

/// An application tenant model that shares the crate model's struct name.
mod app {
    use laravel::{db::Builder, model::model, time::Timestamp};
    use laravel_tenancy::{TenantId, TenantModel};
    use serde::Deserialize;

    #[model(table = "customers")]
    #[derive(Deserialize)]
    pub struct Tenant {
        pub id: TenantId,
        pub name: String,
        pub created_at: Timestamp,
        pub updated_at: Timestamp,
    }

    impl TenantModel for Tenant {
        fn query() -> Builder<Self> {
            Self::query()
        }
    }
}

#[laravel::test]
async fn central_restores_an_application_model_named_tenant() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let tenant = create!(app::Tenant {
            id: "initech",
            name: "Initech"
        })
        .await?;
        // A row of the crate's `Tenant` with the same key.
        create!(laravel_tenancy::Tenant {
            id: tenant.id.clone(),
            data: laravel::db::Json(serde_json::json!({ "name": "Other" }))
        })
        .await?;
        laravel_tenancy::initialize(&tenant).await?;

        laravel_tenancy::central(async || ()).await?;

        let restored = laravel_tenancy::tenant::<app::Tenant>().map(|tenant| tenant.name);
        assert_eq!(restored.as_deref(), Some("Initech"));
        Ok(())
    })
    .await
}

/// A tenant model whose own table is absent: its rows are found through its own finder.
mod catalog {
    use laravel::{db::Builder, model::model, time::Timestamp};
    use laravel_tenancy::{TenantId, TenantModel};
    use serde::Deserialize;

    #[model(table = "catalog_tenants")]
    #[derive(Deserialize)]
    pub struct Account {
        pub id: TenantId,
        pub name: String,
        pub created_at: Timestamp,
        pub updated_at: Timestamp,
    }

    impl TenantModel for Account {
        fn query() -> Builder<Self> {
            Self::query()
        }

        async fn find_tenant(id: TenantId) -> laravel::Result<Option<Self>> {
            let customer = super::Customer::find_tenant(id).await?;
            Ok(customer
                .map(|customer| serde_json::from_value(serde_json::to_value(customer)?))
                .transpose()?)
        }

        async fn find_tenant_fresh(id: TenantId) -> laravel::Result<Option<Self>> {
            let customer = super::Customer::find_tenant_fresh(id).await?;
            Ok(customer
                .map(|customer| serde_json::from_value(serde_json::to_value(customer)?))
                .transpose()?)
        }

        async fn find_tenant_committed(id: TenantId) -> laravel::Result<Option<Self>> {
            let customer = super::Customer::find_tenant_committed(id).await?;
            Ok(customer
                .map(|customer| serde_json::from_value(serde_json::to_value(customer)?))
                .transpose()?)
        }
    }
}

#[laravel::test]
async fn central_restores_a_tenant_through_its_own_finder() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        let customer = create!(Customer {
            id: "initech",
            name: "Initech"
        })
        .await?;
        laravel_tenancy::initialize_by_id::<catalog::Account>(customer.id).await?;

        laravel_tenancy::central(async || ()).await?;

        let restored = laravel_tenancy::tenant::<catalog::Account>().map(|account| account.name);
        assert_eq!(restored.as_deref(), Some("Initech"));
        Ok(())
    })
    .await
}

#[laravel::test]
async fn reinitialize_inside_a_transaction_opens_no_savepoint() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;
    app.scope(async || {
        let central =
            laravel::db::connection(&laravel_tenancy::database::central_connection_name())?;
        // The application forbids nested transactions, and allows reads inside one.
        central.before_starting_transaction(|_, level| {
            if level > 0 {
                return Err(laravel::abort_with(
                    500,
                    "nested transactions are forbidden",
                ));
            }
            Ok(())
        });
        laravel_tenancy::initialize(&acme).await?;

        central
            .transaction(async |_| laravel_tenancy::reinitialize().await)
            .await?;

        assert_eq!(laravel_tenancy::tenant_id(), Some(acme.id));
        Ok(())
    })
    .await
}
