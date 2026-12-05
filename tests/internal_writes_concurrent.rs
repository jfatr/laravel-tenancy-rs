//! Internal attributes written at the same time for one tenant are all kept: one write doesn't
//! overwrite the other with the row as it read it.

mod support;

use laravel_tenancy::{
    Tenant, TenantModel,
    mail::{self, MailSettings},
    maintenance::{self, MaintenanceMode},
};
use support::*;

#[laravel::test]
async fn concurrent_internal_writes_keep_each_other() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    let World { acme, .. } = world(&app).await;
    app.scope(async || {
        for round in 0..20_u16 {
            let settings = MailSettings::new("smtp.acme.test", 2000 + round);
            // Two scopes, as two requests or jobs: each has its own context and connections.
            let (mailed, down) = tokio::join!(
                app.scope(async || mail::set_mail(acme.id.clone(), &settings).await),
                app.scope(async || {
                    maintenance::put_down(acme.id.clone(), MaintenanceMode::default()).await
                }),
            );
            mailed?;
            down?;
            let stored = Tenant::find_tenant(acme.id.clone()).await?.unwrap();
            assert_eq!(
                mail::mail(acme.id.clone()).await?,
                Some(settings),
                "round {round}: the mail settings were lost"
            );
            assert!(
                stored
                    .get(maintenance::ATTRIBUTE)
                    .is_some_and(|mode| !mode.is_null()),
                "round {round}: maintenance mode was lost"
            );
            maintenance::bring_up(acme.id.clone()).await?;
            mail::forget_mail(acme.id.clone()).await?;
        }
        Ok::<_, laravel::Error>(())
    })
    .await
}
