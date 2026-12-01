pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
    laravel_tenancy::impersonation::migrate(tx).await?;
    tx.schema().create("comments", |table| {
        table.id();
        table.foreign_id("issue_id").references("issues").cascade_on_delete();
        table.string("body");
        table.timestamps();
    }).await
}
