//! Operator-supplied migrations, independent of the upstream version sequence.
//! SQL is trusted deployment configuration, never request input.
use std::{borrow::Cow, collections::BTreeSet};

use serde::Deserialize;
use sqlx::{
    AssertSqlSafe, Connection, PgConnection, SqlSafeStr,
    migrate::{Migrate, Migration, MigrationType, Migrator},
};

use crate::SessionStoreError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bundle {
    pub namespace: String,
    pub migrations: Vec<Entry>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub version: i64,
    pub description: String,
    pub sql: String,
    pub legacy_version: Option<i64>,
}

fn invalid(message: impl Into<String>) -> SessionStoreError {
    SessionStoreError::ExtensionMigration(message.into())
}

impl Entry {
    fn migration(&self) -> Migration {
        Migration::new(
            self.version,
            Cow::Owned(self.description.clone()),
            MigrationType::Simple,
            AssertSqlSafe(self.sql.clone()).into_sql_str(),
            false,
        )
    }
}

impl Bundle {
    pub fn from_env() -> Result<Option<Self>, SessionStoreError> {
        match std::env::var("SESSION_EXTENSION_MIGRATIONS") {
            Ok(value) => Self::parse(&value).map(Some),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(invalid("SESSION_EXTENSION_MIGRATIONS is not UTF-8")),
        }
    }

    pub fn parse(value: &str) -> Result<Self, SessionStoreError> {
        let bundle: Self = serde_json::from_str(value)
            .map_err(|_| invalid("invalid extension migration bundle"))?;
        if bundle.namespace.is_empty()
            || !bundle
                .namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(invalid("invalid extension migration namespace"));
        }
        let mut versions = BTreeSet::new();
        let mut legacy = BTreeSet::new();
        let mut previous = 0;
        for entry in &bundle.migrations {
            if entry.version <= previous
                || !versions.insert(entry.version)
                || entry.description.is_empty()
                || entry.sql.trim().is_empty()
            {
                return Err(invalid(
                    "extension migrations must have positive increasing versions and nonempty descriptions and SQL",
                ));
            }
            if let Some(version) = entry.legacy_version
                && (version <= 0 || !legacy.insert(version))
            {
                return Err(invalid("duplicate or invalid legacy migration version"));
            }
            previous = entry.version;
        }
        Ok(bundle)
    }
}

/// Check, without changing anything, that every migration in `bundle` is
/// recorded in the extension ledger with the contents it carries.
pub(crate) async fn verify(
    conn: &mut PgConnection,
    bundle: Option<&Bundle>,
) -> Result<(), SessionStoreError> {
    let Some(bundle) = bundle else {
        return Ok(());
    };
    if bundle.migrations.is_empty() {
        return Ok(());
    }
    let tracked: bool =
        sqlx::query_scalar("SELECT to_regclass('schema_migrations_extensions') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    let applied: Vec<(i64, String, Vec<u8>)> = if tracked {
        sqlx::query_as(
            "SELECT version, description, checksum FROM schema_migrations_extensions WHERE namespace=$1",
        )
        .bind(&bundle.namespace)
        .fetch_all(&mut *conn)
        .await?
    } else {
        Vec::new()
    };
    for entry in &bundle.migrations {
        let recorded = applied
            .iter()
            .find(|(version, _, _)| *version == entry.version);
        match recorded {
            None => {
                return Err(SessionStoreError::SchemaNotCurrent(format!(
                    "extension migration {}/{} is not applied; run `centaur-api-server migrate` before starting this version",
                    bundle.namespace, entry.version
                )));
            }
            Some((_, description, checksum))
                if *description != entry.description
                    || checksum.as_slice() != entry.migration().checksum.as_ref() =>
            {
                return Err(invalid(format!(
                    "missing or changed extension migration {}/{}",
                    bundle.namespace, entry.version
                )));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// Hold SQLx's own advisory lock across adoption, upstream migrations and
/// extension application. Concurrent new API replicas cannot interleave them.
/// An old binary must be stopped during the one-time legacy adoption rollout.
pub(crate) async fn run(
    conn: &mut PgConnection,
    mut core: Migrator,
    bundle: Option<&Bundle>,
) -> Result<(), SessionStoreError> {
    // Adoption reads and edits SQLx's ledger by its default name.
    if core.table_name != Migrator::DEFAULT.table_name {
        return Err(invalid(format!(
            "extension migrations expect the SQLx ledger _sqlx_migrations, not {}",
            core.table_name
        )));
    }
    conn.lock().await?;
    core.set_locking(false);
    let result = run_locked(conn, core, bundle).await;
    let unlocked = conn.unlock().await;
    result?;
    unlocked?;
    Ok(())
}

async fn run_locked(
    conn: &mut PgConnection,
    core: Migrator,
    bundle: Option<&Bundle>,
) -> Result<(), SessionStoreError> {
    let mut tx = conn.begin().await?;
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS schema_migrations_extensions (
        namespace text NOT NULL, version bigint NOT NULL, description text NOT NULL,
        checksum bytea NOT NULL, installed_on timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (namespace, version))",
    )
    .execute(&mut *tx)
    .await?;
    let applied: Vec<(String, i64, String, Vec<u8>)> = sqlx::query_as(
        "SELECT namespace, version, description, checksum FROM schema_migrations_extensions ORDER BY namespace, version"
    ).fetch_all(&mut *tx).await?;
    for (namespace, version, description, checksum) in &applied {
        let entry = bundle
            .filter(|b| b.namespace == *namespace)
            .and_then(|b| b.migrations.iter().find(|e| e.version == *version));
        if !entry.is_some_and(|e| {
            e.description == *description && e.migration().checksum.as_ref() == checksum
        }) {
            return Err(invalid(format!(
                "missing or changed extension migration {namespace}/{version}"
            )));
        }
    }
    let tracked: bool = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
        .fetch_one(&mut *tx)
        .await?;
    if let Some(bundle) = bundle {
        // Validate every legacy record before committing any ledger transfer.
        for entry in &bundle.migrations {
            let Some(old) = entry.legacy_version.filter(|_| tracked) else {
                continue;
            };
            let row: Option<(String, Vec<u8>, bool)> = sqlx::query_as(
                "SELECT description, checksum, success FROM _sqlx_migrations WHERE version=$1",
            )
            .bind(old)
            .fetch_optional(&mut *tx)
            .await?;
            let Some((description, checksum, success)) = row else {
                continue;
            };
            let migration = entry.migration();
            if success
                && description == entry.description
                && checksum == migration.checksum.as_ref()
            {
                // Never remove a migration still embedded in this binary.
                if core
                    .iter()
                    .any(|m| m.version == old && m.checksum.as_ref() == checksum)
                {
                    return Err(invalid(format!(
                        "legacy migration {old} is still in the upstream migration set"
                    )));
                }
                sqlx::query("INSERT INTO schema_migrations_extensions(namespace,version,description,checksum,installed_on)
                    SELECT $1,$2,description,checksum,installed_on FROM _sqlx_migrations WHERE version=$3
                    ON CONFLICT (namespace,version) DO NOTHING")
                    .bind(&bundle.namespace).bind(entry.version).bind(old).execute(&mut *tx).await?;
                sqlx::query("DELETE FROM _sqlx_migrations WHERE version=$1")
                    .bind(old)
                    .execute(&mut *tx)
                    .await?;
            } else if !success
                || !core
                    .iter()
                    .any(|m| m.version == old && m.checksum.as_ref() == checksum)
            {
                return Err(invalid(format!(
                    "unexpected legacy migration {old}; refusing adoption"
                )));
            }
        }
    }
    tx.commit().await?;
    core.run(&mut *conn).await?;
    if let Some(bundle) = bundle {
        for entry in &bundle.migrations {
            let mut tx = conn.begin().await?;
            let installed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_migrations_extensions WHERE namespace=$1 AND version=$2)")
                .bind(&bundle.namespace).bind(entry.version).fetch_one(&mut *tx).await?;
            if !installed {
                // SAFETY (SQL): trusted deployment configuration, never request input.
                sqlx::raw_sql(AssertSqlSafe(entry.sql.as_str()))
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO schema_migrations_extensions(namespace,version,description,checksum) VALUES($1,$2,$3,$4)")
                    .bind(&bundle.namespace).bind(entry.version).bind(&entry.description).bind(entry.migration().checksum.as_ref())
                    .execute(&mut *tx).await?;
            }
            tx.commit().await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle() -> Bundle {
        Bundle::parse(r#"{"namespace":"test","migrations":[{"version":202611110001,"description":"extension table","sql":"CREATE TABLE extension_data (id int); INSERT INTO extension_data VALUES (42);","legacy_version":61}]}"#).unwrap()
    }

    fn core(reuse_version: bool) -> Migrator {
        let version = if reuse_version { 61 } else { 1 };
        Migrator {
            migrations: Cow::Owned(vec![Migration::new(
                version,
                Cow::Borrowed("upstream table"),
                MigrationType::Simple,
                "CREATE TABLE upstream_data (id int);".into_sql_str(),
                false,
            )]),
            ..Migrator::DEFAULT
        }
    }

    async fn database() -> Option<(PgConnection, String)> {
        let url = std::env::var("SESSION_EXTENSION_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
            .or_else(|_| std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
            .ok()?;
        let mut conn = PgConnection::connect(&url).await.unwrap();
        let schema = format!("extension_test_{}", uuid::Uuid::new_v4().simple());
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE SCHEMA {schema}; SET search_path TO {schema}"
        )))
        .execute(&mut conn)
        .await
        .unwrap();
        Some((conn, schema))
    }

    async fn cleanup(mut conn: PgConnection, schema: String) {
        sqlx::raw_sql(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    async fn legacy(conn: &mut PgConnection, bundle: &Bundle) {
        conn.ensure_migrations_table(&Migrator::DEFAULT.table_name)
            .await
            .unwrap();
        let e = &bundle.migrations[0];
        sqlx::raw_sql(AssertSqlSafe(e.sql.as_str()))
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO _sqlx_migrations(version,description,checksum,success,execution_time,installed_on) VALUES(61,$1,$2,true,0,'2026-01-01Z')")
            .bind(&e.description).bind(e.migration().checksum.as_ref()).execute(conn).await.unwrap();
    }

    #[test]
    fn rejects_duplicate_versions_and_invalid_bundles() {
        for input in [
            r#"{"namespace":"","migrations":[]}"#,
            r#"{"namespace":"ok","migrations":[],"typo":true}"#,
            r#"{"namespace":"ok","migrations":[{"version":0,"description":"x","sql":"select 1"}]}"#,
        ] {
            assert!(Bundle::parse(input).is_err());
        }
        let mut value = serde_json::to_value(serde_json::from_str::<serde_json::Value>(r#"{"namespace":"ok","migrations":[{"version":1,"description":"x","sql":"select 1"}]}"#).unwrap()).unwrap();
        let entry = value["migrations"][0].clone();
        value["migrations"].as_array_mut().unwrap().push(entry);
        assert!(Bundle::parse(&value.to_string()).is_err());
    }

    #[tokio::test]
    async fn fresh_install_and_rerun_keep_ledgers_independent() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let bundle = bundle();
        run(&mut conn, core(true), Some(&bundle)).await.unwrap();
        run(&mut conn, core(true), Some(&bundle)).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM extension_data")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT version FROM _sqlx_migrations")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            61
        );
        cleanup(conn, schema).await;
    }

    #[tokio::test]
    async fn adoption_preserves_data_and_time_then_upstream_reuses_version() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let bundle = bundle();
        legacy(&mut conn, &bundle).await;
        run(&mut conn, core(true), Some(&bundle)).await.unwrap();
        // The extension SQL is deliberately non-idempotent: replay would fail.
        run(&mut conn, core(true), Some(&bundle)).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT id FROM extension_data")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            42
        );
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT installed_on='2026-01-01Z'::timestamptz FROM schema_migrations_extensions"
            )
            .fetch_one(&mut conn)
            .await
            .unwrap()
        );
        cleanup(conn, schema).await;
    }

    #[tokio::test]
    async fn changed_or_missing_extensions_fail_before_upstream_ddl() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let mut bundle = bundle();
        run(&mut conn, core(false), Some(&bundle)).await.unwrap();
        assert!(run(&mut conn, core(true), None).await.is_err());
        bundle.migrations[0].sql.push_str(" SELECT 1;");
        assert!(run(&mut conn, core(true), Some(&bundle)).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT max(version) FROM _sqlx_migrations")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            1
        );
        cleanup(conn, schema).await;
    }

    #[tokio::test]
    async fn corrupt_legacy_checksum_is_not_adopted() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let bundle = bundle();
        legacy(&mut conn, &bundle).await;
        sqlx::query("UPDATE _sqlx_migrations SET checksum='bad'::bytea")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(run(&mut conn, core(true), Some(&bundle)).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM _sqlx_migrations WHERE version=61")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            1
        );
        cleanup(conn, schema).await;
    }

    #[tokio::test]
    async fn failed_extension_rolls_back_ddl_and_can_retry() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let mut bundle = bundle();
        bundle.migrations[0].sql.push_str(" SELECT 1/0;");
        assert!(run(&mut conn, core(false), Some(&bundle)).await.is_err());
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT to_regclass('extension_data') IS NULL")
                .fetch_one(&mut conn)
                .await
                .unwrap()
        );
        run(&mut conn, core(false), Some(&self::bundle()))
            .await
            .unwrap();
        cleanup(conn, schema).await;
    }
    // Optional operator bundle check against the complete upstream schema.
    // Uses a new database: never applies migrations to the supplied admin DB.
    #[tokio::test]
    async fn operator_bundle_fresh_install_and_legacy_upgrade() {
        let Ok(path) = std::env::var("SESSION_EXTENSION_TEST_BUNDLE") else {
            return;
        };
        let bundle = Bundle::parse(&std::fs::read_to_string(path).unwrap()).unwrap();
        let url = std::env::var("SESSION_EXTENSION_TEST_DATABASE_URL").unwrap();
        let mut admin = PgConnection::connect(&url).await.unwrap();
        let name = format!("extension_bundle_{}", uuid::Uuid::new_v4().simple());
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut admin)
            .await
            .unwrap();
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let mut conn = PgConnection::connect_with(&options.database(&name))
            .await
            .unwrap();
        let migrations = crate::migration_list(crate::TextSearchBackend::Postgres);
        let make_core = || Migrator {
            migrations: Cow::Owned(migrations.clone()),
            ..Migrator::DEFAULT
        };
        run(&mut conn, make_core(), Some(&bundle)).await.unwrap();
        // Simulate the previously deployed binary's ledger, without changing DDL.
        for entry in &bundle.migrations {
            if let Some(old) = entry.legacy_version {
                sqlx::query("INSERT INTO _sqlx_migrations(version,description,checksum,success,execution_time,installed_on) SELECT $1,description,checksum,true,0,installed_on FROM schema_migrations_extensions WHERE namespace=$2 AND version=$3")
                    .bind(old).bind(&bundle.namespace).bind(entry.version).execute(&mut conn).await.unwrap();
            }
        }
        sqlx::query("DELETE FROM schema_migrations_extensions")
            .execute(&mut conn)
            .await
            .unwrap();
        run(&mut conn, make_core(), Some(&bundle)).await.unwrap();
        run(&mut conn, make_core(), Some(&bundle)).await.unwrap();
        conn.close().await.unwrap();
        sqlx::raw_sql(AssertSqlSafe(format!("DROP DATABASE {name}")))
            .execute(&mut admin)
            .await
            .unwrap();
    }
    /// A deployment that once carried its own migrations at session versions
    /// 61 to 63, which upstream later reused (0061_hand_boxes and
    /// 0062_session_as_of). Adoption moves the deployment's rows aside by
    /// checksum, upstream's 61 and 62 then apply, and a fresh database with
    /// the same bundle ends in the same state. Uses new databases on the
    /// server, with the complete upstream migration set.
    #[tokio::test]
    async fn deployment_rows_at_reused_upstream_versions_move_aside() {
        let Ok(url) = std::env::var("SESSION_EXTENSION_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
        else {
            return;
        };
        let upstream = crate::migration_list(crate::TextSearchBackend::Postgres);
        let reused: Vec<&Migration> = upstream
            .iter()
            .filter(|migration| (61..=63).contains(&migration.version))
            .collect();
        assert!(
            reused.iter().any(|migration| migration.version == 61),
            "this test models upstream reusing version 61"
        );
        let core = || Migrator {
            migrations: Cow::Owned(upstream.clone()),
            ..Migrator::DEFAULT
        };
        let before_reuse = || Migrator {
            migrations: Cow::Owned(
                upstream
                    .iter()
                    .filter(|migration| migration.version < 61)
                    .cloned()
                    .collect(),
            ),
            ..Migrator::DEFAULT
        };
        let bundle = Bundle::parse(
            &serde_json::json!({
                "namespace": "deployment",
                "migrations": (61..=63).map(|legacy: i64| serde_json::json!({
                    "version": 202611110000_i64 + legacy,
                    "description": format!("deployment table {legacy}"),
                    "sql": format!(
                        "CREATE TABLE deployment_data_{legacy} (id int); \
                         INSERT INTO deployment_data_{legacy} VALUES ({legacy});"
                    ),
                    "legacy_version": legacy,
                })).collect::<Vec<_>>(),
            })
            .to_string(),
        )
        .unwrap();

        let mut admin = PgConnection::connect(&url).await.unwrap();
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let mut databases = Vec::new();
        let mut database = async |label: &str| {
            let name = format!("extension_{label}_{}", uuid::Uuid::new_v4().simple());
            sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
                .execute(&mut admin)
                .await
                .unwrap();
            databases.push(name.clone());
            PgConnection::connect_with(&options.clone().database(&name))
                .await
                .unwrap()
        };
        let ledger = async |conn: &mut PgConnection| -> Vec<(i64, Vec<u8>)> {
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations WHERE version >= 61 ORDER BY version")
                .fetch_all(conn)
                .await
                .unwrap()
        };
        let extensions = async |conn: &mut PgConnection| -> Vec<i64> {
            sqlx::query_scalar("SELECT version FROM schema_migrations_extensions ORDER BY version")
                .fetch_all(conn)
                .await
                .unwrap()
        };
        let upstream_ledger: Vec<(i64, Vec<u8>)> = reused
            .iter()
            .map(|migration| (migration.version, migration.checksum.to_vec()))
            .collect();

        // The old deployment: upstream through 60, then its own 61 to 63
        // recorded in SQLx's ledger.
        let mut old = database("legacy").await;
        before_reuse().run(&mut old).await.unwrap();
        for entry in &bundle.migrations {
            let version = entry.legacy_version.unwrap();
            sqlx::raw_sql(AssertSqlSafe(entry.sql.as_str()))
                .execute(&mut old)
                .await
                .unwrap();
            sqlx::query("INSERT INTO _sqlx_migrations(version,description,checksum,success,execution_time,installed_on) VALUES($1,$2,$3,true,0,now())")
                .bind(version)
                .bind(&entry.description)
                .bind(entry.migration().checksum.as_ref())
                .execute(&mut old)
                .await
                .unwrap();
        }

        // Without the bundle the reused versions are refused, and nothing moves.
        assert!(run(&mut old, core(), None).await.is_err());
        assert_eq!(ledger(&mut old).await.len(), 3);
        assert!(extensions(&mut old).await.is_empty());

        // With it, the deployment's rows move to the extension ledger and
        // upstream's own 61 and 62 apply; a rerun changes nothing.
        run(&mut old, core(), Some(&bundle)).await.unwrap();
        run(&mut old, core(), Some(&bundle)).await.unwrap();
        assert_eq!(ledger(&mut old).await, upstream_ledger);
        assert_eq!(
            extensions(&mut old).await,
            vec![202611110061, 202611110062, 202611110063]
        );
        verify(&mut old, Some(&bundle)).await.unwrap();
        for legacy in 61..=63 {
            let id: i32 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT id FROM deployment_data_{legacy}"
            )))
            .fetch_one(&mut old)
            .await
            .unwrap();
            assert_eq!(id, legacy);
        }
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT to_regclass('hand_boxes') IS NOT NULL")
                .fetch_one(&mut old)
                .await
                .unwrap()
        );
        old.close().await.unwrap();

        // A fresh database with the same bundle ends in the same state.
        let mut fresh = database("fresh").await;
        run(&mut fresh, core(), Some(&bundle)).await.unwrap();
        run(&mut fresh, core(), Some(&bundle)).await.unwrap();
        assert_eq!(ledger(&mut fresh).await, upstream_ledger);
        assert_eq!(
            extensions(&mut fresh).await,
            vec![202611110061, 202611110062, 202611110063]
        );
        verify(&mut fresh, Some(&bundle)).await.unwrap();
        fresh.close().await.unwrap();

        for name in databases {
            sqlx::raw_sql(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
                .execute(&mut admin)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn concurrent_replicas_apply_extensions_once() {
        let Some((mut first, schema)) = database().await else {
            return;
        };
        let url = std::env::var("SESSION_EXTENSION_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
            .or_else(|_| std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
            .unwrap();
        let mut second = PgConnection::connect(&url).await.unwrap();
        sqlx::raw_sql(AssertSqlSafe(format!("SET search_path TO {schema}")))
            .execute(&mut second)
            .await
            .unwrap();
        let mut bundle = bundle();
        bundle.migrations[0].sql.push_str(" SELECT pg_sleep(0.05);");
        let (a, b) = tokio::join!(
            run(&mut first, core(true), Some(&bundle)),
            run(&mut second, core(true), Some(&bundle)),
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM extension_data")
                .fetch_one(&mut first)
                .await
                .unwrap(),
            1
        );
        second.close().await.unwrap();
        cleanup(first, schema).await;
    }

    #[tokio::test]
    async fn failed_upstream_after_adoption_resumes_without_replaying_extension() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let bundle = bundle();
        legacy(&mut conn, &bundle).await;
        let broken = Migrator {
            migrations: Cow::Owned(vec![Migration::new(
                1,
                Cow::Borrowed("broken"),
                MigrationType::Simple,
                "SELECT 1/0;".into_sql_str(),
                false,
            )]),
            ..Migrator::DEFAULT
        };
        assert!(run(&mut conn, broken, Some(&bundle)).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM schema_migrations_extensions")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            1
        );
        run(&mut conn, core(true), Some(&bundle)).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT id FROM extension_data")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            42
        );
        cleanup(conn, schema).await;
    }

    /// Provider failover reads and writes `provider_health`, which no
    /// upstream migration creates: a deployment that turns failover on
    /// supplies it as an extension migration. Without the table the store's
    /// queries fail with an error (callers log it and treat every provider as
    /// healthy); with the extension applied they work, and a verify-only start
    /// accepts the database.
    #[tokio::test]
    async fn provider_health_extension_supplies_the_failover_table() {
        let Some((mut conn, schema)) = database().await else {
            return;
        };
        let url = std::env::var("SESSION_EXTENSION_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
            .or_else(|_| std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
            .unwrap();
        let options = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .options([("search_path", schema.as_str())]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let store = crate::PgSessionStore::new(pool.clone());
        let codex = crate::HarnessType::Codex;

        assert!(store.exhausted_providers().await.is_err());
        assert!(store.provider_exhausted_until(&codex).await.is_err());

        let bundle = Bundle::parse(
            &serde_json::json!({
                "namespace": "deployment",
                "migrations": [{
                    "version": 202612010001_i64,
                    "description": "provider health",
                    "sql": "CREATE TABLE IF NOT EXISTS provider_health (\
                        harness text PRIMARY KEY, exhausted_until timestamptz NOT NULL, \
                        last_signal_at timestamptz NOT NULL DEFAULT now(), \
                        detail text NOT NULL DEFAULT '', \
                        remaining_percent double precision, \
                        remaining_checked_at timestamptz);"
                }]
            })
            .to_string(),
        )
        .unwrap();
        assert!(verify(&mut conn, Some(&bundle)).await.is_err());
        run(&mut conn, core(false), Some(&bundle)).await.unwrap();
        verify(&mut conn, Some(&bundle)).await.unwrap();

        let until = std::time::SystemTime::now() + std::time::Duration::from_secs(600);
        store
            .mark_provider_exhausted(&codex, until, "quota")
            .await
            .unwrap();
        let exhausted = store.exhausted_providers().await.unwrap();
        assert_eq!(exhausted.len(), 1);
        assert_eq!(exhausted[0].0, codex.to_string());
        assert!(
            store
                .provider_exhausted_until(&codex)
                .await
                .unwrap()
                .is_some()
        );
        store
            .record_provider_remaining(&codex, Some(42.0))
            .await
            .unwrap();
        assert_eq!(
            store
                .provider_remaining(std::time::Duration::from_secs(60))
                .await
                .unwrap(),
            vec![(codex.to_string(), 42.0)]
        );
        assert!(store.clear_provider_exhausted(&codex, "ok").await.unwrap());
        assert!(store.exhausted_providers().await.unwrap().is_empty());

        pool.close().await;
        cleanup(conn, schema).await;
    }
}
