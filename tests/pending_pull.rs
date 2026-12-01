//! Pulling a pending tenant applies the signup data, as stancl/tenancy's `pullPendingFromPool`.

mod support;

use laravel_tenancy::Tenant;
use support::*;

#[laravel::test]
async fn pulled_pending_tenants_receive_the_given_data() -> laravel::Result<()> {
    let (_directory, app) = setup().await;
    app.scope(async || {
        Tenant::create_pending(serde_json::json!({})).await?;
        let pulled =
            Tenant::pull_pending_or_create(serde_json::json!({ "name": "Acme", "plan": "pro" }))
                .await?;
        assert!(pulled.pending_since.is_none());
        assert_eq!(pulled.data.0["name"], "Acme");
        assert_eq!(pulled.data.0["plan"], "pro");
        let stored = Tenant::query().find(pulled.id).await?.unwrap();
        assert_eq!(stored.data.0["name"], "Acme");
        Ok::<_, laravel::Error>(())
    })
    .await
}
