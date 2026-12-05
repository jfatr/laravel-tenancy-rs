pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema().create("customers", |table| {
        table.string("id").primary();
        table.string("name");
        table.timestamps();
    }).await?;
    tx.schema().create("issues", |table| {
        table.id();
        laravel_tenancy::tenant_id_column(table, "tenants");
        table.string("title");
        table.timestamps();
    }).await
}
