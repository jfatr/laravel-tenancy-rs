//! `-p/--processes`: tenants migrated in processes of their own, several at once.
//!
//! The commands re-run this binary per tenant (`current_exe() tenants:migrate --tenants <id>`), so
//! this test has no libtest harness: run with a `tenants:*` command it is the application, and
//! otherwise it runs the tests. The application's files live in a directory named after the test
//! process, which a child finds through its parent's pid.
#![allow(missing_docs)]

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    unix::main()
}

#[cfg(unix)]
mod unix {
    use laravel::{
        Application,
        db::{AnyTransaction, Json},
        model::create,
        testing::prelude::*,
        time::ToSpan,
    };
    use laravel_tenancy::{
        TenancyConfig, Tenant,
        database::{DatabaseTenancyBootstrapper, DatabaseTenancyConfig},
        lifecycle::{PipelineStep, Pipelines},
    };
    use std::path::{Path, PathBuf};
    use std::process::ExitCode;
    use std::time::{SystemTime, UNIX_EPOCH};

    laravel::db::migrations!(fn central_migrations = "tests/central_migrations");

    /// How long each tenant's migration takes, so that runs overlap visibly.
    const MIGRATION_MILLIS: i64 = 1000;

    fn base(pid: u32) -> PathBuf {
        std::env::temp_dir().join(format!("laravel-tenancy-processes-{pid}"))
    }

    fn millis() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
    }

    /// Records when the tenant's migration started and ended, in `markers/<tenant id>`.
    async fn create_notes(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
        let started = millis();
        laravel::task::sleep(MIGRATION_MILLIS.milliseconds()).await;
        tx.schema()
            .create("notes", |table| {
                table.id();
                table.string("body");
                table.timestamps();
            })
            .await?;
        let tenant = laravel_tenancy::tenant_id().expect("a tenant is current");
        let markers = base(std::os::unix::process::parent_id()).join("markers");
        std::fs::write(
            markers.join(tenant.to_string()),
            format!("{started} {} {}", millis(), std::process::id()),
        )
        .map_err(|error| laravel::abort_with(500, error.to_string()))?;
        Ok(())
    }

    async fn drop_notes(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
        tx.schema().drop("notes").await
    }

    fn application(directory: &Path) -> Application {
        let tenants = directory.join("tenants");
        Application::configure()
            .for_testing(directory)
            .with_env("APP_URL", "http://support.test")
            .with_env("DB_CONNECTION", "sqlite")
            .with_env(
                "DATABASE_URL",
                format!(
                    "sqlite://{}?mode=rwc",
                    directory.join("central.sqlite").display()
                ),
            )
            .with_providers(|providers| {
                providers.add(laravel_tenancy::service_provider());
            })
            .with_config(move |config, _| {
                let migrations = laravel_tenancy::tenant_migrations! {
                    "2026_12_01_000000_create_notes" => create_notes, down = drop_notes;
                };
                config.set(
                    TenancyConfig::default()
                        .central_domains(["support.test"])
                        .bootstrapper(DatabaseTenancyBootstrapper::default())
                        .database(DatabaseTenancyConfig {
                            sqlite_path: Some(tenants.clone()),
                            ..DatabaseTenancyConfig::default().migrations(migrations)
                        })
                        // Databases are created, not migrated: the commands migrate them.
                        .pipelines(Pipelines {
                            created: vec![PipelineStep::CreateDatabase],
                            ..Pipelines::multi_database()
                        }),
                );
                config.queue.default = "sync".into();
            })
            .with_migrations(central_migrations())
            .create()
    }

    pub fn main() -> ExitCode {
        if std::env::args()
            .nth(1)
            .is_some_and(|command| command.starts_with("tenants:"))
        {
            return application(&base(std::os::unix::process::parent_id())).run();
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let tests: [(&str, Test); 3] = [
            ("tenants_migrate_in_parallel_processes", || {
                Box::pin(tenants_migrate_in_parallel_processes())
            }),
            ("a_failing_tenant_stops_new_processes", || {
                Box::pin(a_failing_tenant_stops_new_processes())
            }),
            ("skip_failing_runs_every_other_tenant", || {
                Box::pin(skip_failing_runs_every_other_tenant())
            }),
        ];
        let selection = Selection::parse(std::env::args().skip(1));
        let mut failed = false;
        for (name, test) in tests {
            if !selection.runs(name) {
                continue;
            }
            if selection.list {
                println!("{name}: test");
                continue;
            }
            let outcome = std::panic::catch_unwind(|| runtime.block_on(test()));
            let _ = std::fs::remove_dir_all(base(std::process::id()));
            match outcome {
                Ok(Ok(())) => println!("test {name} ... ok"),
                Ok(Err(error)) => {
                    println!("test {name} ... FAILED: {error:#}");
                    failed = true;
                }
                Err(_) => {
                    println!("test {name} ... FAILED (panicked)");
                    failed = true;
                }
            }
        }
        if failed {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        }
    }

    /// The tests libtest's arguments select, for the arguments cargo, nextest or an IDE pass to
    /// a test binary: filters (any matches), `--exact`, `--skip`, `--list` and `--ignored` (no
    /// test here is ignored). Options with a value don't become filters.
    #[derive(Default)]
    struct Selection {
        filters: Vec<String>,
        skip: Vec<String>,
        exact: bool,
        list: bool,
        ignored: bool,
    }

    impl Selection {
        fn parse(arguments: impl IntoIterator<Item = String>) -> Self {
            const WITH_VALUE: [&str; 6] = [
                "--test-threads",
                "--format",
                "--color",
                "--logfile",
                "-Z",
                "--shuffle-seed",
            ];
            let mut selection = Self::default();
            let mut arguments = arguments.into_iter();
            while let Some(argument) = arguments.next() {
                match argument.as_str() {
                    "--list" => selection.list = true,
                    "--exact" => selection.exact = true,
                    "--ignored" => selection.ignored = true,
                    "--skip" => selection.skip.extend(arguments.next()),
                    option if WITH_VALUE.contains(&option) => {
                        arguments.next();
                    }
                    option if option.starts_with('-') => {
                        if let Some(skip) = option.strip_prefix("--skip=") {
                            selection.skip.push(skip.to_owned());
                        }
                    }
                    _ => selection.filters.push(argument),
                }
            }
            selection
        }

        fn runs(&self, name: &str) -> bool {
            let matches = |pattern: &String| {
                if self.exact {
                    name == pattern
                } else {
                    name.contains(pattern.as_str())
                }
            };
            !self.ignored
                && (self.filters.is_empty() || self.filters.iter().any(matches))
                && !self.skip.iter().any(matches)
        }
    }

    type TestFuture = std::pin::Pin<Box<dyn Future<Output = laravel::Result<()>>>>;
    type Test = fn() -> TestFuture;

    /// A fresh application with `count` tenants whose databases exist but aren't migrated.
    async fn setup(count: usize) -> (Application, Vec<Tenant>) {
        let directory = base(std::process::id());
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(directory.join("markers")).unwrap();
        let app = application(&directory);
        app.command("migrate --no-interaction")
            .await
            .assert_successful();
        let mut tenants = Vec::new();
        for index in 0..count {
            let tenant = app
                .scope(async || {
                    create!(Tenant {
                        data: Json(serde_json::json!({ "name": format!("tenant{index}") }))
                    })
                    .await
                })
                .await
                .unwrap();
            tenants.push(tenant);
        }
        // `tenants:*` run tenants in key order.
        tenants.sort_by_key(|tenant| tenant.id);
        (app, tenants)
    }

    /// `(started, ended, pid)` of a tenant's migration, if it ran.
    fn marker(tenant: &Tenant) -> Option<(u128, u128, u32)> {
        let text = std::fs::read_to_string(
            base(std::process::id())
                .join("markers")
                .join(tenant.id.to_string()),
        )
        .ok()?;
        let mut parts = text.split(' ').map(|part| part.parse::<u128>().unwrap());
        Some((
            parts.next()?,
            parts.next()?,
            u32::try_from(parts.next()?).unwrap(),
        ))
    }

    /// Make a tenant's database unreadable, so its migration fails.
    fn break_database(tenant: &Tenant) {
        let path = base(std::process::id())
            .join("tenants")
            .join(format!("tenant{}.sqlite", tenant.id));
        assert!(path.is_file(), "{} exists", path.display());
        std::fs::write(path, vec![b'x'; 4096]).unwrap();
    }

    async fn tenants_migrate_in_parallel_processes() -> laravel::Result<()> {
        let (app, tenants) = setup(4).await;
        let result = app.command("tenants:migrate --processes 4").await;
        result.assert_successful();
        for tenant in &tenants {
            // Every line of a tenant's process carries its id.
            result.assert_output_contains(&format!(
                "[{}] Migrated 2026_12_01_000000_create_notes",
                tenant.id
            ));
        }

        let markers: Vec<_> = tenants
            .iter()
            .map(|tenant| marker(tenant).unwrap())
            .collect();
        let pids: std::collections::HashSet<_> = markers.iter().map(|marker| marker.2).collect();
        assert_eq!(pids.len(), 4, "a process per tenant: {markers:?}");
        assert!(!pids.contains(&std::process::id()), "not in this process");
        // Tenants ran at the same time: at some instant, more than one migration was running.
        // (All four at once would also need every process to start within one window.)
        let mut points: Vec<(u128, i32)> = markers
            .iter()
            .flat_map(|marker| [(marker.0, 1), (marker.1, -1)])
            .collect();
        // At the same instant, an end comes before a start: touching isn't overlapping.
        points.sort_unstable();
        let mut running = 0;
        let mut most = 0;
        for (_, change) in points {
            running += change;
            most = most.max(running);
        }
        assert!(most >= 2, "migrations overlap: {markers:?}");

        // Each tenant's database was migrated (a second run has nothing to do), and `-p 1` is
        // still the in-process run.
        app.command("tenants:migrate -p 1")
            .await
            .assert_successful()
            .assert_output_contains("Nothing to migrate.")
            .assert_output_missing("[");
        app.command("tenants:rollback --parallel 2")
            .await
            .assert_successful()
            .assert_output_contains(&format!(
                "[{}] Rolled back 2026_12_01_000000_create_notes",
                tenants[3].id
            ));
        Ok(())
    }

    async fn a_failing_tenant_stops_new_processes() -> laravel::Result<()> {
        let (app, tenants) = setup(4).await;
        break_database(&tenants[0]);
        let result = app.command("tenants:migrate -p 2").await;
        result
            .assert_failed()
            .assert_error_output_contains(&format!("Migrating failed for tenant {}", tenants[0].id))
            .assert_error_output_contains("1 tenant(s) failed")
            .assert_error_output_contains("tenant(s) not started");

        // The second tenant started with the first and finished; once the first failed, no other
        // tenant started.
        assert!(marker(&tenants[0]).is_none());
        assert!(marker(&tenants[1]).is_some(), "{}", result.output());
        assert!(marker(&tenants[2]).is_none(), "{}", result.output());
        assert!(marker(&tenants[3]).is_none(), "{}", result.output());
        Ok(())
    }

    async fn skip_failing_runs_every_other_tenant() -> laravel::Result<()> {
        let (app, tenants) = setup(4).await;
        break_database(&tenants[1]);
        let result = app.command("tenants:migrate -p 2 --skip-failing").await;
        result
            .assert_failed()
            .assert_error_output_contains(&format!("1 tenant(s) failed: {}.", tenants[1].id))
            .assert_error_output_missing("not started");
        for (index, tenant) in tenants.iter().enumerate() {
            assert_eq!(marker(tenant).is_some(), index != 1, "{}", result.output());
        }
        Ok(())
    }
}
