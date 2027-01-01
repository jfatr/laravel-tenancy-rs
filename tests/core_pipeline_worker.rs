//! A queue worker creates the database of a tenant of another model than the configured one, though
//! only the process that dispatched the pipeline has used that model.
#![cfg(feature = "database-sqlite")]
#![allow(missing_docs)]

use laravel::{
    db::{Builder, Json},
    model::{model, update},
    testing::prelude::*,
};
use laravel_tenancy::{
    CurrentTenant, TenancyConfig, TenancyServiceProvider, TenantId, TenantModel,
    database::DatabaseTenancyConfig,
    lifecycle::{PipelineStep, run_pipeline},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

laravel::db::migrations!(fn migrations = "tests/migrations");

/// A second tenant model that stores internal attributes.
#[model(table = "workspaces")]
#[derive(Deserialize)]
pub struct Workspace {
    pub id: TenantId,
    pub data: Json<Value>,
}

impl TenantModel for Workspace {
    fn query() -> Builder<Self> {
        Self::query()
    }
    async fn write_internal(&mut self, values: Map<String, Value>) -> laravel::Result<()> {
        let mut data = self.data.0.as_object().cloned().unwrap_or_default();
        data.extend(values);
        let data = Json(Value::Object(data));
        update!(self { data }).await
    }
}

#[laravel::test]
async fn a_worker_knows_the_model_of_a_provider() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let databases = directory.path().join("tenants");
    let app = laravel::Application::configure()
        .for_testing(directory.path())
        .with_env("APP_URL", "http://support.test")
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
            providers.add(TenancyServiceProvider::<Workspace>::for_model());
        })
        .with_config(move |config, _| {
            config.set(
                TenancyConfig::default()
                    .central_domains(["support.test"])
                    .database(DatabaseTenancyConfig {
                        sqlite_path: Some(databases.clone()),
                        ..DatabaseTenancyConfig::default()
                    }),
            );
        })
        .with_migrations(migrations())
        .create();
    app.command("migrate --no-interaction")
        .await
        .assert_successful();

    app.scope(async || {
        laravel::db::default_connection()?
            .transaction(async |tx| {
                tx.schema()
                    .create("workspaces", |table| {
                        table.string("id").primary();
                        table.json("data");
                    })
                    .await
            })
            .await?;
        // Nothing here builds a `Workspace` copy: the job's payload comes from another process.
        laravel::db::query!("INSERT INTO workspaces (id, data) VALUES ('acme', '{{}}')")
            .statement()
            .await?;
        let tenant: CurrentTenant = serde_json::from_value(json!({
            "id": "acme",
            "attributes": { "id": "acme", "data": {} },
            "model": std::any::type_name::<Workspace>(),
        }))?;
        assert!(tenant.model().is_some());

        run_pipeline(&tenant, &[PipelineStep::CreateDatabase]).await?;

        let workspace = Workspace::query().first().await?.unwrap();
        assert!(workspace.data.0["tenancy_db_name"].is_string());
        Ok::<_, laravel::Error>(())
    })
    .await
}
