//! The schema work api-rs does before it serves.
//!
//! By default api-rs migrates on start: the Console schema and the workflow
//! queues always, the session schema when `RUN_MIGRATIONS` is set. That needs a
//! role that may create objects. A deployment that migrates in a separate step
//! (`centaur-api-server migrate`) and runs the server as a least-privilege role
//! sets `API_RS_MIGRATE_ON_START=false`: the server then issues no DDL, only
//! checks that every schema is current, and refuses to start when one is
//! behind.

use centaur_session_sqlx::{PgSessionStore, SessionStoreError, TextSearchBackend};
use centaur_workflows::{WorkflowRuntimeError, create_workflow_queues, verify_workflow_queues};
use sqlx::PgPool;
use thiserror::Error;

/// What api-rs does with its schemas when it starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaStartup {
    /// Apply pending migrations. The Console schema and the workflow queues
    /// are always migrated; the session schema only when `session` is set.
    Migrate { session: bool },
    /// Create nothing. Fail when any schema is behind this build.
    VerifyOnly,
}

#[derive(Debug, Error)]
pub enum SchemaStartupError {
    #[error(transparent)]
    Session(#[from] SessionStoreError),
    #[error(transparent)]
    Console(#[from] centaur_console_db::SetupError),
    #[error(transparent)]
    WorkflowQueues(#[from] WorkflowRuntimeError),
}

/// Bring the schemas api-rs uses up to date, or check that they are, as
/// `startup` says. `console` is the Console's writable pool, when configured.
pub async fn prepare_schemas(
    startup: SchemaStartup,
    store: &PgSessionStore,
    text_search: TextSearchBackend,
    console: Option<&PgPool>,
) -> Result<(), SchemaStartupError> {
    match startup {
        SchemaStartup::Migrate { session } => {
            if session {
                store.run_migrations(text_search).await?;
            }
            create_workflow_queues(store.pool()).await?;
            if let Some(console) = console {
                centaur_console_db::migrate(console).await?;
            }
        }
        SchemaStartup::VerifyOnly => {
            store.verify_migrations(text_search).await?;
            verify_workflow_queues(store.pool()).await?;
            if let Some(console) = console {
                centaur_console_db::verify_migrations(console).await?;
            }
        }
    }
    Ok(())
}
