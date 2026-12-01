pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema().create("central_users", |table| {
        table.id();
        table.string("global_id").unique();
        table.string("name");
        table.string("email");
        table.timestamps();
    }).await
}
