pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    laravel_tenancy::migrate(tx).await?;
    laravel_tenancy::impersonation::migrate(tx).await?;
    laravel_tenancy::resource_syncing::migrate(tx).await
}
