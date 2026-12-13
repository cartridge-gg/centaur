//! api-rs starting against databases a separate step migrated, as a role
//! that may not create anything.
//!
//! Set `SESSION_SQLX_TEST_DATABASE_URL` to a Postgres URL whose role may
//! create databases and roles (the CI job's superuser). Each test creates its
//! own databases and runtime role and drops them afterwards. Without the
//! variable the tests skip.

use std::{
    env,
    error::Error,
    str::FromStr,
    sync::atomic::{AtomicU32, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use centaur_api_server::{SchemaStartup, SchemaStartupError, prepare_schemas};
use centaur_session_sqlx::{PgSessionStore, SessionStoreError, TextSearchBackend};
use centaur_workflows::WorkflowRuntimeError;
use sqlx::{
    Connection, Executor, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};

type TestResult = Result<(), Box<dyn Error>>;

/// Session migrations create cluster-wide roles, which concurrent runs would
/// race to create, so the tests in this file take turns.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static NEXT_FIXTURE: AtomicU32 = AtomicU32::new(0);

const RUNTIME_PASSWORD: &str = "runtime-test-password";
// The backend every Postgres with pgvector supports.
const TEXT_SEARCH: TextSearchBackend = TextSearchBackend::Postgres;

/// One test's databases and runtime role on the shared test server.
struct Fixture {
    admin: PgConnectOptions,
    session_db: String,
    console_db: String,
    runtime_role: String,
}

impl Fixture {
    async fn create() -> Result<Option<Self>, Box<dyn Error>> {
        let Ok(url) = env::var("SESSION_SQLX_TEST_DATABASE_URL")
            .or_else(|_| env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
        else {
            eprintln!("skipping: set SESSION_SQLX_TEST_DATABASE_URL to a Postgres URL");
            return Ok(None);
        };
        let admin = PgConnectOptions::from_str(&url)?;
        let suffix = format!(
            "{}_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let fixture = Self {
            admin,
            session_db: format!("premigrated_session_{suffix}"),
            console_db: format!("premigrated_console_{suffix}"),
            runtime_role: format!("premigrated_runtime_{suffix}"),
        };
        let mut conn = PgConnection::connect_with(&fixture.admin).await?;
        conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"create database "{}""#,
            fixture.session_db
        ))))
        .await?;
        // template0 keeps an image's demo extensions out of the Console
        // database, as the CI job does.
        conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"create database "{}" template template0"#,
            fixture.console_db
        ))))
        .await?;
        let create_role = format!(
            r#"create role "{}" login nosuperuser nocreatedb nocreaterole noinherit password '{RUNTIME_PASSWORD}'"#,
            fixture.runtime_role
        );
        conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(create_role)))
            .await?;
        conn.close().await?;
        Ok(Some(fixture))
    }

    fn admin_options(&self, database: &str) -> PgConnectOptions {
        self.admin.clone().database(database)
    }

    fn runtime_options(&self, database: &str) -> PgConnectOptions {
        self.admin
            .clone()
            .database(database)
            .username(&self.runtime_role)
            .password(RUNTIME_PASSWORD)
    }

    async fn pool(options: PgConnectOptions) -> Result<PgPool, Box<dyn Error>> {
        Ok(PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await?)
    }

    /// The migration step: everything `centaur-api-server migrate` applies,
    /// run as the server's admin role.
    async fn migrate(&self) -> TestResult {
        let store = PgSessionStore::new(Self::pool(self.admin_options(&self.session_db)).await?);
        let console = Self::pool(self.admin_options(&self.console_db)).await?;
        prepare_schemas(
            SchemaStartup::Migrate { session: true },
            &store,
            TEXT_SEARCH,
            Some(&console),
        )
        .await?;
        store.pool().close().await;
        console.close().await;
        Ok(())
    }

    /// Give the runtime role the data privileges a least-privilege deployment
    /// grants it, and take every CREATE away from it.
    async fn grant_runtime(&self) -> TestResult {
        let role = &self.runtime_role;
        for (database, schemas) in [
            (&self.session_db, &["public", "absurd"][..]),
            (&self.console_db, &["public"][..]),
        ] {
            let mut conn = PgConnection::connect_with(&self.admin_options(database)).await?;
            let mut statements = vec![
                format!(r#"revoke create, temporary on database "{database}" from public"#),
                format!(r#"grant connect on database "{database}" to "{role}""#),
                "revoke create on schema public from public".to_owned(),
            ];
            let mut present = Vec::new();
            for schema in schemas {
                let exists: bool = sqlx::query_scalar(
                    "select exists (select 1 from pg_namespace where nspname = $1)",
                )
                .bind(schema)
                .fetch_one(&mut conn)
                .await?;
                if exists {
                    present.push(*schema);
                }
            }
            for schema in &present {
                statements.extend([
                    format!(r#"grant usage on schema {schema} to "{role}""#),
                    format!(
                        r#"grant select, insert, update, delete on all tables in schema {schema} to "{role}""#
                    ),
                    format!(
                        r#"grant usage, select, update on all sequences in schema {schema} to "{role}""#
                    ),
                    format!(r#"grant execute on all functions in schema {schema} to "{role}""#),
                ]);
            }
            for statement in statements {
                conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(statement)))
                    .await?;
            }
            for schema in &present {
                let (database_create, schema_create): (bool, bool) = sqlx::query_as(
                    "select has_database_privilege($1, current_database(), 'CREATE'), \
                            has_schema_privilege($1, $2, 'CREATE')",
                )
                .bind(role)
                .bind(schema)
                .fetch_one(&mut conn)
                .await?;
                assert!(
                    !database_create && !schema_create,
                    "the runtime role must not be able to create in {database}.{schema}"
                );
            }
            conn.close().await?;
        }
        Ok(())
    }

    /// Start api-rs's schema step as the runtime role.
    async fn start_as_runtime(&self, startup: SchemaStartup) -> Result<(), SchemaStartupError> {
        let store = PgSessionStore::new(
            Self::pool(self.runtime_options(&self.session_db))
                .await
                .expect("the runtime role connects to the session database"),
        );
        let console = Self::pool(self.runtime_options(&self.console_db))
            .await
            .expect("the runtime role connects to the Console database");
        let result = prepare_schemas(startup, &store, TEXT_SEARCH, Some(&console)).await;
        if result.is_ok() {
            // The rest of the start that writes before serving: the initial
            // operator, created once and found on every later start.
            centaur_console_db::bootstrap_initial_admin(
                &console,
                &centaur_console_db::InitialAdmin {
                    email: "operator@example.com".to_owned(),
                    password: "correct horse battery staple".to_owned(),
                },
            )
            .await
            .expect("the runtime role bootstraps the initial operator");
        }
        store.pool().close().await;
        console.close().await;
        result
    }

    async fn drop(self) -> TestResult {
        let mut conn = PgConnection::connect_with(&self.admin).await?;
        for database in [&self.session_db, &self.console_db] {
            conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"drop database if exists "{database}" with (force)"#
            ))))
            .await?;
        }
        conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"drop role if exists "{}""#,
            self.runtime_role
        ))))
        .await?;
        conn.close().await?;
        Ok(())
    }
}

#[tokio::test]
async fn verify_only_start_and_restart_need_no_create_privilege() -> TestResult {
    let _serial = SERIAL.lock().await;
    let Some(fixture) = Fixture::create().await? else {
        return Ok(());
    };
    let result = async {
        fixture.migrate().await?;
        fixture.grant_runtime().await?;

        // The old start issues DDL, which this role may not.
        let refused = fixture
            .start_as_runtime(SchemaStartup::Migrate { session: false })
            .await;
        let refused = refused.expect_err("migrating on start must fail without CREATE privileges");
        assert!(
            format!("{refused:?}").contains("permission denied"),
            "unexpected error: {refused:?}"
        );

        // Cold start, then a restart against the same databases.
        fixture.start_as_runtime(SchemaStartup::VerifyOnly).await?;
        fixture.start_as_runtime(SchemaStartup::VerifyOnly).await?;
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    fixture.drop().await?;
    result
}

#[tokio::test]
async fn verify_only_start_refuses_an_unmigrated_database() -> TestResult {
    let _serial = SERIAL.lock().await;
    let Some(fixture) = Fixture::create().await? else {
        return Ok(());
    };
    let result = async {
        fixture.grant_runtime().await?;
        let error = fixture
            .start_as_runtime(SchemaStartup::VerifyOnly)
            .await
            .expect_err("an unmigrated session database must be refused");
        assert!(
            matches!(
                error,
                SchemaStartupError::Session(SessionStoreError::SchemaNotCurrent(_))
            ),
            "unexpected error: {error}"
        );
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    fixture.drop().await?;
    result
}

#[tokio::test]
async fn verify_only_start_refuses_missing_queues_and_console_schema() -> TestResult {
    let _serial = SERIAL.lock().await;
    let Some(fixture) = Fixture::create().await? else {
        return Ok(());
    };
    let result = async {
        // Session migrations only (which create the queues), then one queue
        // dropped, and no Console schema.
        let store =
            PgSessionStore::new(Fixture::pool(fixture.admin_options(&fixture.session_db)).await?);
        store.run_migrations(TEXT_SEARCH).await?;
        sqlx::query("select absurd.drop_queue($1)")
            .bind(centaur_workflows::WORKFLOW_SCHEDULE_QUEUE)
            .execute(store.pool())
            .await?;
        store.pool().close().await;
        fixture.grant_runtime().await?;

        let error = fixture
            .start_as_runtime(SchemaStartup::VerifyOnly)
            .await
            .expect_err("missing workflow queues must be refused");
        assert!(
            matches!(
                error,
                SchemaStartupError::WorkflowQueues(WorkflowRuntimeError::QueuesNotReady(_))
            ),
            "unexpected error: {error}"
        );

        let store =
            PgSessionStore::new(Fixture::pool(fixture.admin_options(&fixture.session_db)).await?);
        centaur_workflows::create_workflow_queues(store.pool()).await?;
        store.pool().close().await;
        fixture.grant_runtime().await?;

        let error = fixture
            .start_as_runtime(SchemaStartup::VerifyOnly)
            .await
            .expect_err("an unmigrated Console database must be refused");
        assert!(
            matches!(
                error,
                SchemaStartupError::Console(centaur_console_db::SetupError::Schema(_))
            ),
            "unexpected error: {error}"
        );
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    fixture.drop().await?;
    result
}
