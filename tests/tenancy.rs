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
