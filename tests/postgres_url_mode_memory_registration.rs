//! A PostgreSQL connection whose URL carries `mode=memory` is not an in-memory SQLite database:
//! registering it again with other settings replaces it.
#![allow(missing_docs)]

use laravel::{Application, config::database::ConnectionConfig};
use laravel_tenancy::database::register_connection;

#[laravel::test]
async fn a_postgres_url_with_mode_memory_follows_its_new_settings() -> laravel::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("DB_CONNECTION", "sqlite")
        .with_env(
            "DATABASE_URL",
            format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("central.sqlite").display()
            ),
        )
        .create();

    app.scope(async || {
        let url = "postgres://tenant:secret@localhost/tenant_db?mode=memory";
        let mut config = ConnectionConfig::new(url);
        config.max_connections = 10;
        register_connection("tenant_pg", config.clone());
        config.max_connections = 3;
        register_connection("tenant_pg", config);

        let max_connections = laravel::db::manager()
            .configuration("tenant_pg")?
            .max_connections;
        assert_eq!(max_connections, 3);
        Ok::<_, laravel::Error>(())
    })
    .await
}
