//! Starting against a database a separate, privileged step migrated, as a
//! runtime role that may not create anything (`COMPANY_CONTEXT_MIGRATE_ON_START
//! =false`).
//!
//! Needs `COMPANY_CONTEXT_TEST_DATABASE_URL`, a superuser URL: the tests create
//! databases, a login role per test, and an event trigger that rejects any DDL
//! the runtime role issues, so "creates nothing" is checked by the server, not
//! only by the missing privileges.

use std::{
    env, io,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use absurd::{Client, ClientOptions, SpawnOptions, WorkBatchOptions};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, PgConnection, PgPool};

use crate::{
    credentials::PrincipalIdentity,
    custom_documents::project,
    custom_documents_api::{self, DocumentRequest},
    database::{self, QUEUES, SchemaStartup, TextSearchBackend, UnknownMigrations},
    query, sampler,
    test_support::{MIGRATIONS, fake_embeddings, test_text_search},
};

/// The `absurd` schema, which the session database migrations install in the
/// shared database before company-context creates its queues.
const ABSURD_SCHEMA: [&str; 3] = [
    include_str!("../../centaur-session-sqlx/migrations/0007_absurd_workflows.sql"),
    include_str!(
        "../../centaur-session-sqlx/migrations/0008_absurd_complete_run_clears_failure.sql"
    ),
    include_str!("../../centaur-session-sqlx/migrations/0009_absurd_await_event_task_guard.sql"),
];

const QUERY_ROLE: &str = "centaur_company_context_v2_query";
const RUNTIME_PASSWORD: &str = "runtime";

/// A database, its runtime role, and the URLs to reach it as each role.
struct Fixture {
    server_url: String,
    name: String,
    /// The database as the superuser, which migrates it.
    admin_url: String,
    /// The database as the runtime role.
    runtime_url: String,
    role: String,
    backend: TextSearchBackend,
}

impl Fixture {
    /// A new database with the `absurd` schema installed, and a login role
    /// that may connect to it and nothing else yet.
    async fn create(server_url: &str, label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let suffix = format!("{}_{nanos}", std::process::id());
        let name = format!("company_context_{label}_{suffix}");
        let role = format!("company_context_runtime_{label}_{suffix}");
        let mut server = PgConnection::connect(server_url).await.unwrap();
        let backend = test_text_search(&mut server).await;
        server
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"create database "{name}""#
            ))))
            .await
            .unwrap();
        server
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"create role "{role}" login password '{RUNTIME_PASSWORD}'
                       nosuperuser nocreatedb nocreaterole"#
            ))))
            .await
            .unwrap();
        server.close().await.unwrap();

        let mut admin_url = url::Url::parse(server_url).unwrap();
        admin_url.set_path(&name);
        let mut runtime_url = admin_url.clone();
        runtime_url.set_username(&role).unwrap();
        runtime_url.set_password(Some(RUNTIME_PASSWORD)).unwrap();
        let fixture = Self {
            server_url: server_url.to_owned(),
            name,
            admin_url: admin_url.to_string(),
            runtime_url: runtime_url.to_string(),
            role,
            backend,
        };

        let mut admin = fixture.admin().await;
        for sql in ABSURD_SCHEMA {
            sqlx::raw_sql(sql).execute(&mut admin).await.unwrap();
        }
        // Only what is granted below: no CREATE or TEMPORARY on the database,
        // and (before PostgreSQL 15) no CREATE on `public`.
        admin
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"revoke all on database "{name}" from public;
                       revoke create on schema public from public;
                       grant connect on database "{name}" to "{role}";"#,
                name = fixture.name,
                role = fixture.role,
            ))))
            .await
            .unwrap();
        admin.close().await.unwrap();
        fixture
    }

    async fn admin(&self) -> PgConnection {
        PgConnection::connect(&self.admin_url).await.unwrap()
    }

    /// `centaur-company-context migrate`, run as the superuser.
    async fn migrate(&self) {
        let _guard = MIGRATIONS.lock().await;
        let pool = database::connect(&self.admin_url, self.backend, SchemaStartup::Migrate)
            .await
            .unwrap();
        pool.close().await;
    }

    /// The runtime role's privileges: USAGE on the three schemas, DML on the
    /// service's tables and its queues' tables, SELECT on the queue registry,
    /// and membership in the query role the read API switches to.
    async fn grant_runtime_privileges(&self) {
        let role = &self.role;
        let mut sql = format!(
            r#"grant usage on schema company_context_system, company_context_data, absurd to "{role}";
               grant select, insert, update, delete
                   on all tables in schema company_context_system, company_context_data to "{role}";
               grant select on absurd.queues to "{role}";
               grant {QUERY_ROLE} to "{role}";"#
        );
        for queue in QUEUES {
            for prefix in ["t_", "r_", "c_", "e_", "w_"] {
                sql.push_str(&format!(
                    r#"grant select, insert, update, delete on absurd."{prefix}{queue}" to "{role}";"#
                ));
            }
        }
        let mut admin = self.admin().await;
        admin
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql)))
            .await
            .unwrap();
        admin.close().await.unwrap();
    }

    /// Take CREATE away from PUBLIC on every schema that grants it, as a
    /// least-privilege setup does: a schema an extension installs, or one
    /// preinstalled in the database template, can let every role create in it,
    /// which would reach the runtime role whatever it is granted itself.
    /// Returns the schemas it changed.
    async fn revoke_public_create(&self) -> Vec<String> {
        let mut admin = self.admin().await;
        let schemas: Vec<String> = sqlx::query_scalar(
            "select nspname::text from pg_namespace
             where has_schema_privilege('public', oid, 'CREATE') order by 1",
        )
        .fetch_all(&mut admin)
        .await
        .unwrap();
        for schema in &schemas {
            admin
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    r#"revoke create on schema "{schema}" from public"#
                ))))
                .await
                .unwrap();
        }
        admin.close().await.unwrap();
        schemas
    }

    /// Make the server reject any DDL the runtime role issues, temporary
    /// objects included, whatever its privileges.
    async fn reject_runtime_ddl(&self) {
        let mut admin = self.admin().await;
        admin
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"create function public.reject_runtime_ddl() returns event_trigger
                       language plpgsql as $$
                       begin
                           if session_user = '{role}' then
                               raise exception 'runtime role issued DDL: %', tg_tag;
                           end if;
                       end
                       $$;
                       create event trigger reject_runtime_ddl on ddl_command_start
                           execute function public.reject_runtime_ddl();"#,
                role = self.role
            ))))
            .await
            .unwrap();
        admin.close().await.unwrap();
    }

    async fn start(&self, startup: SchemaStartup) -> anyhow::Result<PgPool> {
        database::connect(&self.runtime_url, self.backend, startup).await
    }

    async fn drop(self) {
        let mut server = PgConnection::connect(&self.server_url).await.unwrap();
        server
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"drop database if exists "{}" with (force)"#,
                self.name
            ))))
            .await
            .unwrap();
        server
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"drop role if exists "{}""#,
                self.role
            ))))
            .await
            .unwrap();
        server.close().await.unwrap();
    }
}

fn server_url() -> Option<String> {
    let url = env::var("COMPANY_CONTEXT_TEST_DATABASE_URL").ok();
    if url.is_none() {
        eprintln!("skipping: set COMPANY_CONTEXT_TEST_DATABASE_URL to a Postgres superuser URL");
    }
    url
}

fn ada() -> PrincipalIdentity {
    PrincipalIdentity {
        principal_id: 1,
        principal_foreign_id: Some("ada".to_owned()),
        role_ids: vec![1],
        role_foreign_ids: vec!["eng".to_owned()],
        ..Default::default()
    }
}

fn request(body: Value) -> DocumentRequest {
    serde_json::from_value(body).unwrap()
}

async fn privilege(admin: &mut PgConnection, sql: &str) -> bool {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(admin)
        .await
        .unwrap()
}

/// Log output captured from the current thread.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn message(error: anyhow::Error) -> String {
    format!("{error:#}")
}

#[tokio::test]
async fn runtime_role_without_create_starts_against_a_migrated_database() {
    let Some(server_url) = server_url() else {
        return;
    };
    let fixture = Fixture::create(&server_url, "premigrated").await;
    fixture.migrate().await;
    fixture.grant_runtime_privileges().await;

    // Schemas the pg_search extension installs grant CREATE to PUBLIC, so
    // every role could create in them. A least-privilege setup revokes that.
    // Nothing the service owns or queues through is open that way.
    let revoked = fixture.revoke_public_create().await;
    for schema in [
        "company_context_system",
        "company_context_data",
        "absurd",
        "public",
    ] {
        assert!(!revoked.iter().any(|revoked| revoked == schema), "{schema}");
    }

    // The role may not create anything anywhere in the database: not in the
    // database itself, and not in any schema, the ones the service uses
    // included.
    let role = &fixture.role;
    let mut admin = fixture.admin().await;
    for check in [
        format!("select has_database_privilege('{role}', current_database(), 'CREATE')"),
        format!("select has_database_privilege('{role}', current_database(), 'TEMPORARY')"),
    ] {
        assert!(!privilege(&mut admin, &check).await, "{check}");
    }
    let creatable: Vec<String> = sqlx::query_scalar(
        "select nspname::text from pg_namespace
         where has_schema_privilege($1, oid, 'CREATE') order by 1",
    )
    .bind(role)
    .fetch_all(&mut admin)
    .await
    .unwrap();
    assert!(
        creatable.is_empty(),
        "the runtime role may create in schemas {creatable:?}"
    );
    admin.close().await.unwrap();

    // Migrating on start, the behavior before verify-only starts, fails for
    // this role even though nothing is left to migrate.
    let error = fixture
        .start(SchemaStartup::Migrate)
        .await
        .expect_err("a role without CREATE cannot migrate on start");
    assert!(message(error).contains("permission denied"));

    fixture.reject_runtime_ddl().await;

    // Cold start.
    let pool = fixture.start(SchemaStartup::VerifyOnly).await.unwrap();
    assert!(database::ready(&pool).await);
    pool.close().await;

    // Restart against the same database.
    let pool = fixture.start(SchemaStartup::VerifyOnly).await.unwrap();

    // Every queue takes, hands out and completes work.
    for queue in QUEUES {
        let client = Client::from_pool_with_options(
            pool.clone(),
            ClientOptions {
                pool: Some(pool.clone()),
                queue_name: queue.to_owned(),
                ..ClientOptions::default()
            },
        )
        .unwrap();
        client
            .spawn(
                "premigrated.check",
                json!({}),
                SpawnOptions {
                    queue: Some(queue.to_owned()),
                    ..SpawnOptions::default()
                },
            )
            .await
            .unwrap();
        let claimed = client
            .claim_tasks(WorkBatchOptions {
                batch_size: 1,
                ..WorkBatchOptions::default()
            })
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1, "{queue}");
        sqlx::query("select absurd.complete_run($1, $2::uuid, '{}'::jsonb)")
            .bind(queue)
            .bind(&claimed[0].run_id)
            .execute(&pool)
            .await
            .unwrap();
    }
    sampler::queue_samples(&pool).await.unwrap();
    sampler::item_samples(&pool).await.unwrap();

    // The custom documents API writes, the projection publishes, a reader
    // change reaches the published chunks through its trigger, and the query
    // API reads as the query role.
    let (embeddings, embeddings_server) = fake_embeddings().await;
    let created = custom_documents_api::create(
        &pool,
        &ada(),
        "memory",
        &request(json!({ "body": "Ada prefers Neovim" })),
    )
    .await
    .unwrap();
    let id = created.external_id.clone();
    project(&pool, &embeddings, 6000).await.unwrap();
    custom_documents_api::replace(
        &pool,
        &ada(),
        "memory",
        &id,
        &request(json!({ "body": "Ada prefers Neovim", "readers": ["public"] })),
    )
    .await
    .unwrap();
    project(&pool, &embeddings, 6000).await.unwrap();
    let document = query::document(&pool, &ada(), &format!("custom:memory:{id}:000000"))
        .await
        .unwrap()
        .expect("the projected document is readable");
    assert_eq!(document.text, "Ada prefers Neovim");
    embeddings_server.abort();
    pool.close().await;

    // The event trigger is live: it rejects the runtime role's DDL, so the
    // verify-only starts above issued none.
    let error = message(fixture.start(SchemaStartup::Migrate).await.unwrap_err());
    assert!(error.contains("runtime role issued DDL"), "{error}");
    let mut runtime = PgConnection::connect(&fixture.runtime_url).await.unwrap();
    let error = runtime
        .execute("create temporary table probe (id int)")
        .await
        .expect_err("the runtime role may not create a temporary table");
    assert!(
        error.to_string().contains("runtime role issued DDL"),
        "{error}"
    );
    runtime.close().await.unwrap();

    fixture.drop().await;
}

#[tokio::test]
async fn verify_only_start_refuses_a_schema_that_is_behind() {
    let Some(server_url) = server_url() else {
        return;
    };
    let fixture = Fixture::create(&server_url, "behind").await;
    fixture.reject_runtime_ddl().await;

    // Never migrated.
    let error = message(fixture.start(SchemaStartup::VerifyOnly).await.unwrap_err());
    assert!(error.contains("no migration history"), "{error}");
    assert!(
        error.contains("run `centaur-company-context migrate`"),
        "{error}"
    );

    fixture.migrate().await;
    fixture.grant_runtime_privileges().await;
    fixture
        .start(SchemaStartup::VerifyOnly)
        .await
        .unwrap()
        .close()
        .await;

    let migrations: Vec<_> = fixture.backend.migrator().iter().collect();
    let newest = migrations.last().unwrap();
    let first = migrations.first().unwrap();
    let mut admin = fixture.admin().await;

    // The newest migration is not applied.
    let (checksum, execution_time): (Vec<u8>, i64) = sqlx::query_as(
        "delete from company_context_system._sqlx_migrations where version = $1
         returning checksum, execution_time",
    )
    .bind(newest.version)
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let error = message(fixture.start(SchemaStartup::VerifyOnly).await.unwrap_err());
    assert!(
        error.contains(&format!(
            "missing 1 migration(s), the first {} ({})",
            newest.version, newest.description
        )),
        "{error}"
    );
    sqlx::query(
        "insert into company_context_system._sqlx_migrations
             (version, description, success, checksum, execution_time)
         values ($1, $2, true, $3, $4)",
    )
    .bind(newest.version)
    .bind(newest.description.as_ref())
    .bind(&checksum)
    .bind(execution_time)
    .execute(&mut admin)
    .await
    .unwrap();

    // A migration was applied with other contents.
    sqlx::query(
        "update company_context_system._sqlx_migrations set checksum = '\\x00' where version = $1",
    )
    .bind(first.version)
    .execute(&mut admin)
    .await
    .unwrap();
    let error = message(fixture.start(SchemaStartup::VerifyOnly).await.unwrap_err());
    assert!(
        error.contains(&format!(
            "migration {} ({}) was applied with different contents",
            first.version, first.description
        )),
        "{error}"
    );
    sqlx::query(
        "update company_context_system._sqlx_migrations set checksum = $1, success = false
         where version = $2",
    )
    .bind(first.checksum.as_ref())
    .bind(first.version)
    .execute(&mut admin)
    .await
    .unwrap();
    let error = message(fixture.start(SchemaStartup::VerifyOnly).await.unwrap_err());
    assert!(
        error.contains(&format!("migration {} ", first.version))
            && error.contains("recorded as failed"),
        "{error}"
    );
    sqlx::query(
        "update company_context_system._sqlx_migrations set success = true where version = $1",
    )
    .bind(first.version)
    .execute(&mut admin)
    .await
    .unwrap();
    fixture
        .start(SchemaStartup::VerifyOnly)
        .await
        .unwrap()
        .close()
        .await;

    // A queue is missing.
    let missing = QUEUES[2];
    sqlx::query("select absurd.drop_queue($1)")
        .bind(missing)
        .execute(&mut admin)
        .await
        .unwrap();
    let error = message(fixture.start(SchemaStartup::VerifyOnly).await.unwrap_err());
    assert!(
        error.contains(&format!("queue {missing} does not exist")),
        "{error}"
    );
    admin.close().await.unwrap();

    // `migrate` puts it back, and the role starts again.
    fixture.migrate().await;
    fixture.grant_runtime_privileges().await;
    fixture
        .start(SchemaStartup::VerifyOnly)
        .await
        .unwrap()
        .close()
        .await;

    fixture.drop().await;
}

#[tokio::test]
async fn verify_only_start_accepts_and_reports_a_schema_that_is_ahead() {
    let Some(server_url) = server_url() else {
        return;
    };
    let fixture = Fixture::create(&server_url, "ahead").await;
    fixture.migrate().await;
    fixture.grant_runtime_privileges().await;
    fixture.reject_runtime_ddl().await;

    // Current: nothing to report.
    let mut runtime = PgConnection::connect(&fixture.runtime_url).await.unwrap();
    assert_eq!(
        database::verify(&mut runtime, fixture.backend)
            .await
            .unwrap(),
        None
    );

    // A newer version applied two migrations this build does not carry.
    let newest = fixture.backend.migrator().iter().last().unwrap().version;
    let unknown = [newest + 1, newest + 1000];
    let mut admin = fixture.admin().await;
    for version in unknown {
        sqlx::query(
            "insert into company_context_system._sqlx_migrations
                 (version, description, success, checksum, execution_time)
             values ($1, 'from a newer version', true, '\\x00', 0)",
        )
        .bind(version)
        .execute(&mut admin)
        .await
        .unwrap();
    }
    admin.close().await.unwrap();

    assert_eq!(
        database::verify(&mut runtime, fixture.backend)
            .await
            .unwrap(),
        Some(UnknownMigrations {
            count: 2,
            highest_version: unknown[1],
        })
    );
    runtime.close().await.unwrap();

    // The service still starts, and says how far ahead the database is.
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let pool = {
        let _guard = tracing::subscriber::set_default(subscriber);
        fixture.start(SchemaStartup::VerifyOnly).await.unwrap()
    };
    assert!(database::ready(&pool).await);
    pool.close().await;
    let logs = logs.text();
    assert!(
        logs.contains("WARN")
            && logs.contains(&format!(
                "has 2 applied migration(s) this build does not carry, the highest {}",
                unknown[1]
            )),
        "{logs}"
    );

    fixture.drop().await;
}

#[tokio::test]
async fn migrate_on_start_still_migrates_and_creates_the_queues() {
    let Some(server_url) = server_url() else {
        return;
    };
    let fixture = Fixture::create(&server_url, "default").await;
    {
        let _guard = MIGRATIONS.lock().await;
        // Cold start and restart, as a role that may create objects.
        for _ in 0..2 {
            database::connect(&fixture.admin_url, fixture.backend, SchemaStartup::Migrate)
                .await
                .unwrap()
                .close()
                .await;
        }
    }
    let pool = database::connect(
        &fixture.admin_url,
        fixture.backend,
        SchemaStartup::VerifyOnly,
    )
    .await
    .unwrap();
    let queues: Vec<String> = sqlx::query_scalar(
        "select queue_name from absurd.queues where queue_name like 'company_context%' order by 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut expected: Vec<String> = QUEUES.iter().map(|queue| (*queue).to_owned()).collect();
    expected.sort();
    assert_eq!(queues, expected);
    pool.close().await;

    // Without the absurd schema, migrating names the step that installs it.
    let mut admin = fixture.admin().await;
    admin.execute("drop schema absurd cascade").await.unwrap();
    admin.close().await.unwrap();
    let error = message(
        database::connect(&fixture.admin_url, fixture.backend, SchemaStartup::Migrate)
            .await
            .unwrap_err(),
    );
    assert!(error.contains("the absurd schema is missing"), "{error}");

    fixture.drop().await;
}
