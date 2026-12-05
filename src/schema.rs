use laravel::db::{AnyTransaction, schema::Blueprint};

/// Create the `tenants` and `domains` tables. Call it from a migration file included by
/// `laravel::db::migrations!`:
///
/// ```ignore
/// pub async fn migrate(tx: &mut laravel::db::AnyTransaction<'_>) -> laravel::Result<()> {
///     laravel_tenancy::migrate(tx).await
/// }
/// ```
///
/// # Errors
/// Returns database errors unchanged.
pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    migrate_tenants(tx).await?;
    migrate_domains(tx, "tenants").await
}

/// Create the `tenants` table of the default [`Tenant`](crate::Tenant) model.
///
/// # Errors
/// Returns database errors unchanged.
pub async fn migrate_tenants(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("tenants", |table| {
            table.string("id").primary();
            table.json("data");
            table.timestamp("pending_since").nullable().index();
            table.timestamps();
        })
        .await
}

/// Create the `domains` table, referencing the tenant model's table (such as `customers`).
///
/// # Errors
/// Returns database errors unchanged.
pub async fn migrate_domains(
    tx: &mut AnyTransaction<'_>,
    tenants_table: &str,
) -> laravel::Result<()> {
    let tenants_table = tenants_table.to_owned();
    tx.schema()
        .create("domains", move |table| {
            table.id();
            table.string("domain").unique();
            tenant_id_column(table, &tenants_table);
            table.timestamps();
        })
        .await
}

/// Add an indexed `tenant_id` string column that cascades when the tenant is deleted, for the
/// tables of [`BelongsToTenant`](crate::BelongsToTenant) models.
pub fn tenant_id_column(table: &mut Blueprint, tenants_table: &str) {
    table.string("tenant_id").index();
    table
        .foreign(["tenant_id"])
        .references(tenants_table, ["id"])
        .cascade_on_delete();
}
