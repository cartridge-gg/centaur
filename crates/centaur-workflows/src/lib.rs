use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    future::Future,
    str::FromStr,
    sync::{Arc, OnceLock, RwLock},
    time::Duration,
};

use absurd::{
    AwaitEventOptions, Client, ClientOptions, CreateQueueOptions, RetryKind, RetryStrategy,
    SpawnOptions, StepHandle, TaskContext, TaskRegistrationOptions, TaskResultState,
    TaskTerminalOutcome, Worker, WorkerOptions,
};
use centaur_iron_control::{IronControlClient, IronControlError, PrincipalInput, slugify};
use centaur_sandbox_core::{SandboxError, SandboxId, SandboxIoParts, SandboxSpec};
use centaur_session_core::{HarnessType, MessageRole, SessionMessageInput, ThreadKey};
use centaur_session_runtime::{
    ExecuteSessionInput, HarnessConflictPolicy, HarnessSelection, SESSION_OUTPUT_LINE_EVENT,
    SandboxRuntime, SessionRuntime, SessionRuntimeError,
};
use centaur_session_sqlx::PgSessionStore;
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use cron::Schedule;
use futures_util::{StreamExt, TryStreamExt, pin_mut, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use thiserror::Error;
use time::OffsetDateTime;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
    task::JoinHandle,
};
use tracing::{info, warn};

mod host_sandbox_reaper;
pub mod slack_button_feedback;
pub mod slack_buttons;

/// Resolves a named Slack bot identifier (`bot_...` OID or slug) to its
/// decrypted Slack bot token so workflows can send or update Slack messages
/// as a specific bot.
#[async_trait::async_trait]
pub trait SlackBotTokenResolver: Send + Sync {
    async fn resolve_bot_token(&self, bot_id: &str) -> Result<String, WorkflowRuntimeError>;
}

pub const WORKFLOW_QUEUE: &str = "centaur_workflows";
pub const WORKFLOW_SCHEDULE_QUEUE: &str = "centaur_workflow_schedules";
pub const WORKFLOW_TASK: &str = "centaur.workflow";
pub const WORKFLOW_SCHEDULE_TASK: &str = "centaur.workflow.schedule_tick";
const WORKFLOW_TOOL_API_URL_ENV: &str = "WORKFLOW_TOOL_API_URL";
/// Upper bound on one discovery request.
const WORKFLOW_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(150);
const WORKFLOW_STARTUP_DISCOVERY_INITIAL_DELAY: Duration = Duration::from_secs(2);
const WORKFLOW_STARTUP_DISCOVERY_MAX_DELAY: Duration = Duration::from_secs(30);
const DEFAULT_AGENT_IDLE_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_AGENT_MAX_DURATION_MS: u64 = 30 * 60 * 1_000;
const AGENT_TURN_BUSY_POLL_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_AGENT_BATCH_CONCURRENCY: usize = 4;
const MAX_AGENT_BATCH_CONCURRENCY: usize = 16;
const MAX_AGENT_BATCH_SIZE: usize = 32;
const MAX_AGENT_BATCH_NAME_BYTES: usize = 128;
/// Longest host call key that ids carry as written. A longer one is carried
/// as its digest, which keeps a long step name from making an id too large to
/// index.
const MAX_PYTHON_CALL_KEY_BYTES: usize = 128;
const WORKFLOW_HOST_CLAIM_EXTENSION: Duration = Duration::from_secs(5 * 60);
const WORKFLOW_HOST_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
const WORKFLOW_HOST_ERROR_STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
/// Checkpoint of the failed host sandbox starts of a run since its host last
/// started.
const HOST_START_RETRY_CHECKPOINT: &str = "$host_start.retry";
const HOST_START_RETRY_BASE_DELAY: Duration = Duration::from_secs(30);
const HOST_START_RETRY_MAX_DELAY: Duration = Duration::from_secs(15 * 60);
/// How long a run waits for a host sandbox, from its first failed start. After
/// that a failed start fails the run and spends an attempt.
const HOST_START_RETRY_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
const WORKFLOW_RECONCILE_INTERVAL_SECS_ENV: &str = "WORKFLOW_RECONCILE_INTERVAL_SECS";
const DEFAULT_WORKFLOW_RECONCILE_INTERVAL_SECS: u64 = 60;
const WORKFLOW_ENABLE_MODE_ENV: &str = "WORKFLOW_ENABLE_MODE";
const WORKFLOW_ALLOWED_NAMES_ENV: &str = "WORKFLOW_ALLOWED_NAMES";
const MAX_LIST_RUNS_LIMIT: i64 = 1_000;
/// How many consecutive reconcile passes a workflow must be missing from
/// discovery before its active tasks are cancelled. 0 disables reaping.
const WORKFLOW_REAP_REMOVED_AFTER_TICKS_ENV: &str = "WORKFLOW_REAP_REMOVED_AFTER_TICKS";
const DEFAULT_WORKFLOW_REAP_REMOVED_AFTER_TICKS: u32 = 3;
const ABSURD_TERMINAL_TASK_STATES: &str = "('completed', 'failed', 'cancelled')";

pub fn python_workflow_event_name(event_type: &str, correlation_id: &str) -> String {
    // JSON string encoding is unambiguous even when either component contains a delimiter.
    format!(
        "python:{}",
        serde_json::to_string(&(event_type, correlation_id))
            .expect("serializing two strings cannot fail")
    )
}

/// Per-queue worker concurrency. The defaults preserve historical behavior; each
/// can be overridden via its env var to scale a queue independently (e.g. raise
/// the standard queue when webhook/agent workflows back up). A value that is
/// unset, empty, non-numeric, or zero falls back to the default (absurd also
/// clamps zero to one, since a queue at concurrency zero would never drain).
const WORKFLOW_WORKER_CONCURRENCY_ENV: &str = "WORKFLOW_WORKER_CONCURRENCY";
const DEFAULT_WORKFLOW_WORKER_CONCURRENCY: usize = 4;
const WORKFLOW_SCHEDULE_WORKER_CONCURRENCY_ENV: &str = "WORKFLOW_SCHEDULE_WORKER_CONCURRENCY";
const DEFAULT_WORKFLOW_SCHEDULE_WORKER_CONCURRENCY: usize = 1;

struct WorkflowTaskHeartbeatGuard {
    task: JoinHandle<()>,
}

impl Drop for WorkflowTaskHeartbeatGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
pub struct WorkflowRuntime {
    inner: Arc<WorkflowRuntimeInner>,
}

struct WorkflowRuntimeInner {
    client: Client,
    worker: Worker,
    schedule_worker: Worker,
    webhook_registry: Arc<RwLock<BTreeMap<String, RegisteredWorkflowWebhook>>>,
    schedule_registry: Arc<RwLock<BTreeMap<String, RegisteredWorkflowSchedule>>>,
    starter_registry: Arc<RwLock<WorkflowStarters>>,
    default_harness: HarnessType,
    sandbox_startable: Arc<RwLock<BTreeSet<String>>>,
    workflow_names: Arc<RwLock<BTreeSet<String>>>,
}

/// API caller classes each workflow allows to start it, from
/// `WORKFLOW_STARTERS`. Workflows without a declaration are absent.
type WorkflowStarters = BTreeMap<String, BTreeSet<String>>;

#[derive(Clone, Debug, Eq, PartialEq)]
struct WorkflowEnablement {
    mode: WorkflowEnableMode,
    allowed_names: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkflowEnableMode {
    All,
    Allowlist,
}

impl WorkflowEnablement {
    fn all() -> Self {
        Self {
            mode: WorkflowEnableMode::All,
            allowed_names: BTreeSet::new(),
        }
    }

    fn allowlist(raw_allowed_names: &str) -> Self {
        Self {
            mode: WorkflowEnableMode::Allowlist,
            allowed_names: parse_workflow_allowed_names(raw_allowed_names),
        }
    }

    fn from_env() -> Result<Self, WorkflowRuntimeError> {
        let raw_mode = env::var(WORKFLOW_ENABLE_MODE_ENV).unwrap_or_default();
        let mode = raw_mode.trim();
        if mode.is_empty() || mode.eq_ignore_ascii_case("all") {
            return Ok(Self::all());
        }
        if mode.eq_ignore_ascii_case("allowlist") {
            return Ok(Self::allowlist(
                &env::var(WORKFLOW_ALLOWED_NAMES_ENV).unwrap_or_default(),
            ));
        }
        Err(WorkflowRuntimeError::BadRequest(format!(
            "{WORKFLOW_ENABLE_MODE_ENV} must be \"all\" or \"allowlist\", got {mode:?}"
        )))
    }

    fn is_enabled(&self, workflow_name: &str) -> bool {
        match self.mode {
            WorkflowEnableMode::All => true,
            WorkflowEnableMode::Allowlist => self.allowed_names.contains(workflow_name.trim()),
        }
    }

    fn ensure_enabled(&self, workflow_name: &str) -> Result<(), WorkflowRuntimeError> {
        if self.is_enabled(workflow_name) {
            return Ok(());
        }
        Err(WorkflowRuntimeError::Disabled(format!(
            "workflow {workflow_name:?} is disabled by {WORKFLOW_ENABLE_MODE_ENV}"
        )))
    }

    fn filter_metadata(&self, metadata: &mut PythonWorkflowMetadata) {
        if self.mode == WorkflowEnableMode::All {
            return;
        }
        metadata
            .workflow_names
            .retain(|workflow_name| self.is_enabled(workflow_name));
        metadata
            .webhooks
            .retain(|webhook| self.is_enabled(&webhook.workflow_name));
        metadata.schedules.retain(|schedule| {
            schedule
                .get("workflow_name")
                .and_then(Value::as_str)
                .is_some_and(|workflow_name| self.is_enabled(workflow_name))
        });
        metadata
            .principals
            .retain(|workflow_name, _| self.is_enabled(workflow_name));
        metadata
            .starters
            .retain(|workflow_name, _| self.is_enabled(workflow_name));
        metadata
            .sandbox_startable
            .retain(|workflow_name| self.is_enabled(workflow_name));
    }
}

fn parse_workflow_allowed_names(raw: &str) -> BTreeSet<String> {
    raw.split(|ch: char| ch == ',' || ch.is_whitespace())
        .filter_map(|name| {
            let name = name.trim();
            (!name.is_empty()).then(|| name.to_owned())
        })
        .collect()
}

#[derive(Clone)]
pub struct WorkflowHostSandboxRuntime {
    runtime: SandboxRuntime,
    spec: SandboxSpec,
    workflow_principals: Arc<RwLock<WorkflowPrincipalAssignments>>,
}

#[derive(Clone, Default)]
struct WorkflowPrincipalAssignments {
    required: BTreeSet<String>,
    registered: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum WorkflowPrincipalDeclaration {
    Managed,
    Existing(String),
}

impl WorkflowPrincipalAssignments {
    fn principal_for_workflow(
        &self,
        workflow_name: &str,
    ) -> Result<Option<String>, WorkflowRuntimeError> {
        if let Some(principal) = self.registered.get(workflow_name) {
            return Ok(Some(principal.clone()));
        }
        if self.required.contains(workflow_name) {
            return Err(WorkflowRuntimeError::Internal(format!(
                "workflow {workflow_name} declares WORKFLOW_PRINCIPAL but no scoped principal is registered"
            )));
        }
        Ok(None)
    }
}

impl WorkflowHostSandboxRuntime {
    pub fn new(runtime: SandboxRuntime, spec: SandboxSpec) -> Self {
        Self {
            runtime,
            spec,
            workflow_principals: Arc::new(RwLock::new(WorkflowPrincipalAssignments::default())),
        }
    }

    fn update_workflow_principals(
        &self,
        registered: BTreeMap<String, String>,
        required: BTreeSet<String>,
    ) {
        let mut current = self
            .workflow_principals
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *current = WorkflowPrincipalAssignments {
            required,
            registered,
        };
    }

    fn spec_for_workflow(&self, workflow_name: &str) -> Result<SandboxSpec, WorkflowRuntimeError> {
        let mut spec = self.spec.clone();
        let principal = {
            let assignments = self
                .workflow_principals
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            assignments.principal_for_workflow(workflow_name)?
        };
        if let Some(principal) = principal {
            spec.iron_control_principal = Some(principal);
        }
        Ok(spec)
    }
}

/// Client for the workflow discovery service (`workflow-host serve`).
/// Discovery imports every enabled workflow module, which runs its top-level
/// code, so it happens in that service and never in the API process.
#[derive(Clone)]
pub struct WorkflowDiscoveryClient {
    discover_url: String,
    workflow_dirs: String,
    env: BTreeMap<String, String>,
    http: reqwest::Client,
}

impl WorkflowDiscoveryClient {
    /// `workflow_dirs` and `env` are the `WORKFLOW_DIRS` and passthrough env
    /// run sandboxes get, so discovery imports the same workflows with the same
    /// config.
    pub fn new(base_url: &str, workflow_dirs: &str, env: BTreeMap<String, String>) -> Self {
        Self {
            discover_url: format!("{}/discover", base_url.trim_end_matches('/')),
            workflow_dirs: workflow_dirs.to_owned(),
            env,
            http: reqwest::Client::new(),
        }
    }

    async fn discover(&self) -> Result<PythonWorkflowMetadata, WorkflowRuntimeError> {
        let response = self
            .http
            .post(&self.discover_url)
            .timeout(WORKFLOW_DISCOVERY_TIMEOUT)
            .json(&json!({ "workflow_dirs": self.workflow_dirs, "env": self.env }))
            .send()
            .await
            .map_err(|error| {
                WorkflowRuntimeError::Internal(format!(
                    "workflow discovery request to {} failed: {error}",
                    self.discover_url
                ))
            })?;
        let status = response.status();
        let body: Value = response.json().await.map_err(|error| {
            WorkflowRuntimeError::Internal(format!(
                "workflow discovery returned status {status} with an unreadable body: {error}"
            ))
        })?;
        if !status.is_success() {
            let field = |name: &str| body.get(name).and_then(Value::as_str).unwrap_or("");
            return Err(WorkflowRuntimeError::Internal(format!(
                "Python workflow discovery error (status {status}): {}\n{}",
                field("error"),
                field("traceback"),
            )));
        }
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(body)?;
        let mut metadata = metadata_from_discovery_payload(payload);
        WorkflowEnablement::from_env()?.filter_metadata(&mut metadata);
        Ok(metadata)
    }
}

#[derive(Clone)]
pub struct WorkflowPrincipalRegistrar {
    client: IronControlClient,
}

impl WorkflowPrincipalRegistrar {
    pub fn new(client: IronControlClient) -> Self {
        Self { client }
    }

    /// Resolves each declared principal independently. A workflow whose
    /// principal cannot be resolved is omitted, so it fails closed when run
    /// while other workflows and api-rs startup proceed; the periodic
    /// metadata reconciler retries it.
    async fn register_workflow_principals(
        &self,
        principals: &BTreeMap<String, WorkflowPrincipalDeclaration>,
    ) -> BTreeMap<String, String> {
        let mut registered = BTreeMap::new();
        for (workflow_name, declaration) in principals {
            let result = match declaration {
                WorkflowPrincipalDeclaration::Managed => {
                    let foreign_id = canonical_workflow_principal_foreign_id(workflow_name);
                    self.client
                        .upsert_principal(&PrincipalInput {
                            foreign_id,
                            name: format!("Workflow {workflow_name}"),
                            labels: workflow_principal_labels(workflow_name),
                            kind: Some("workflow".to_owned()),
                            slack_user_id: None,
                            slack_channel_id: None,
                            slack_team_id: None,
                            slack_email: None,
                        })
                        .await
                }
                WorkflowPrincipalDeclaration::Existing(reference) => {
                    self.client.get_principal(reference).await
                }
            };
            match result {
                Ok(record) => {
                    registered.insert(workflow_name.clone(), record.id);
                }
                Err(error) => warn!(
                    workflow_name,
                    %error,
                    "failed to resolve workflow principal; workflow runs will fail until it resolves"
                ),
            }
        }
        registered
    }
}

fn canonical_workflow_principal_foreign_id(workflow_name: &str) -> String {
    format!("workflow-{}", slugify(workflow_name))
}

fn workflow_principal_labels(workflow_name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("managed-by".to_owned(), "centaur".to_owned()),
        ("workflow_name".to_owned(), workflow_name.to_owned()),
    ])
}

/// Who started a run, as `api-rs` authenticated the request. The Python host
/// exposes it as `ctx.caller`. It never comes from the request body, so a
/// workflow can trust it, for example to check that a sandbox acts only on its
/// own sessions.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorkflowCaller {
    /// The caller class: `admin`, `ingress`, `console`, `principal`, or
    /// `api_client`.
    pub class: String,
    /// The API client id (`acl_...`) when the class is `api_client`.
    pub identity: String,
    /// The principal OID when the caller is a principal token (a sandbox).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CreateWorkflowRunRequest {
    pub workflow_name: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub harness_type: Option<HarnessType>,
    #[serde(default)]
    pub max_attempts: Option<i32>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CreateWorkflowRunResponse {
    pub ok: bool,
    pub run_id: String,
    pub initial_run_id: String,
    pub task_id: String,
    pub status: String,
    pub created: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WorkflowRun {
    pub run_id: String,
    pub initial_run_id: String,
    pub task_id: String,
    pub workflow_name: String,
    pub status: String,
    pub input: Value,
    pub result: Option<Value>,
    pub failure: Option<Value>,
    pub attempts: i32,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
    /// Who started the run, when api-rs authenticated the request
    /// (`create_run_as`). A principal or an API client may read the runs it
    /// started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<WorkflowCaller>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RegisteredWorkflowWebhook {
    pub workflow_name: String,
    pub source_path: String,
    pub spec: WorkflowWebhookSpec,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WorkflowWebhookSpec {
    pub slug: String,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub auth: WorkflowWebhookAuth,
    #[serde(default)]
    pub trigger_key: Option<WorkflowWebhookTriggerKey>,
    #[serde(default = "default_webhook_methods")]
    pub allowed_methods: Vec<String>,
    #[serde(default = "default_webhook_content_types")]
    pub allowed_content_types: Vec<String>,
    /// Optional edge pre-filter. When set, the API evaluates it against the
    /// parsed event (headers + JSON body) and only creates a workflow run when
    /// it matches. This keeps org-wide webhooks from spawning a sandbox per event.
    #[serde(default)]
    pub filter: Option<WebhookFilter>,
}

/// A declarative webhook pre-filter, evaluated in-process before a run is
/// created. A node is either a boolean combinator (`any`/`all`) or a leaf that
/// reads a `header` or a dot-path into the JSON `body` and applies `op`
/// (`equals` | `in` | `contains` | `prefix`).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WebhookFilter {
    #[serde(default)]
    pub any: Option<Vec<WebhookFilter>>,
    #[serde(default)]
    pub all: Option<Vec<WebhookFilter>>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub op: Option<String>,
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub values: Option<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[derive(Default)]
pub enum WorkflowWebhookAuth {
    #[default]
    None,
    Hmac {
        secret_ref: String,
        #[serde(default = "default_signature_header")]
        signature_header: String,
        #[serde(default = "default_hmac_algorithm")]
        algorithm: String,
        #[serde(default = "default_signature_prefix")]
        signature_prefix: String,
        #[serde(default = "default_hmac_encoding")]
        encoding: String,
    },
    Github {
        secret_ref: String,
    },
    StandardWebhooks {
        secret_ref: String,
    },
    Bearer {
        secret_ref: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkflowWebhookTriggerKey {
    Header { header: String },
    Static { value: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WorkflowTaskInput {
    workflow_name: String,
    input: Value,
    #[serde(deserialize_with = "deserialize_task_harness_type")]
    harness_type: HarnessType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    slack_button_feedback: Option<slack_button_feedback::ButtonFeedback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    caller: Option<WorkflowCaller>,
}

/// Decodes a durable task's harness. Tasks queued before the nanocodex harness
/// was removed resume on Codex, as their sessions do (see
/// `LEGACY_NANOCODEX_HARNESS` in centaur-session-sqlx).
fn deserialize_task_harness_type<'de, D>(deserializer: D) -> Result<HarnessType, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value == "nanocodex" {
        return Ok(HarnessType::Codex);
    }
    HarnessType::from_str(&value).map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ScheduleTickInput {
    schedule_id: String,
    scheduled_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spec_fingerprint: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RegisteredWorkflowSchedule {
    pub schedule_id: String,
    pub workflow_name: String,
    pub source_path: String,
    pub kind: WorkflowScheduleKind,
    #[serde(default)]
    pub timezone: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub no_delivery: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkflowScheduleKind {
    Interval { interval_seconds: u64 },
    Cron { cron: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WorkflowResult {
    workflow_name: String,
    run_id: String,
    task_id: String,
    steps: Vec<String>,
    output: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AgentTurnResult {
    thread_key: String,
    execution_id: String,
    status: String,
    output_lines: Vec<String>,
    result_text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ToolResult {
    tool: String,
    method: String,
    output: Value,
}

fn list_runs_limit(limit: i64) -> i64 {
    limit.clamp(1, MAX_LIST_RUNS_LIMIT)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct SlackPostResult {
    channel: String,
    ts: String,
}

/// How [`WorkflowRuntime`] treats its Absurd queues when it starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueSetup {
    /// Create the queues and their tables if they are missing. Needs a role
    /// that may create tables in the `absurd` schema.
    Create,
    /// Check that the queues exist and create nothing, for a role that may
    /// not create objects; see [`verify_workflow_queues`].
    Verify,
}

/// The Absurd queues the workflow runtime uses.
pub const WORKFLOW_QUEUES: [&str; 2] = [WORKFLOW_QUEUE, WORKFLOW_SCHEDULE_QUEUE];

/// Per-queue tables `absurd.ensure_queue_tables` creates for an unpartitioned
/// queue.
const QUEUE_TABLE_PREFIXES: [&str; 5] = ["t_", "r_", "c_", "e_", "w_"];

/// Create the workflow runtime's Absurd queues and their tables. Idempotent;
/// part of the migration step, since it issues DDL.
pub async fn create_workflow_queues(pool: &sqlx::PgPool) -> Result<(), WorkflowRuntimeError> {
    for queue in WORKFLOW_QUEUES {
        let client = Client::from_pool_with_options(
            pool.clone(),
            ClientOptions {
                queue_name: queue.to_owned(),
                ..ClientOptions::default()
            },
        )?;
        client
            .create_queue(Some(queue), CreateQueueOptions::default())
            .await?;
    }
    Ok(())
}

/// Check, without changing anything, that every workflow queue and its tables
/// exist. Fails with [`WorkflowRuntimeError::QueuesNotReady`] otherwise.
pub async fn verify_workflow_queues(pool: &sqlx::PgPool) -> Result<(), WorkflowRuntimeError> {
    let schema: bool = sqlx::query_scalar("select to_regclass('absurd.queues') is not null")
        .fetch_one(pool)
        .await?;
    if !schema {
        return Err(WorkflowRuntimeError::QueuesNotReady(
            "the absurd schema is missing; run `centaur-api-server migrate` first".to_owned(),
        ));
    }
    for queue in WORKFLOW_QUEUES {
        let registered: bool =
            sqlx::query_scalar("select exists (select 1 from absurd.queues where queue_name = $1)")
                .bind(queue)
                .fetch_one(pool)
                .await?;
        if !registered {
            return Err(WorkflowRuntimeError::QueuesNotReady(format!(
                "workflow queue {queue} does not exist; run `centaur-api-server migrate` first"
            )));
        }
        for prefix in QUEUE_TABLE_PREFIXES {
            let table = format!("absurd.{prefix}{queue}");
            let present: bool = sqlx::query_scalar("select to_regclass($1) is not null")
                .bind(&table)
                .fetch_one(pool)
                .await?;
            if !present {
                return Err(WorkflowRuntimeError::QueuesNotReady(format!(
                    "workflow queue table {table} is missing; run `centaur-api-server migrate` first"
                )));
            }
        }
    }
    Ok(())
}

impl WorkflowRuntime {
    pub async fn new(
        store: PgSessionStore,
        session_runtime: SessionRuntime,
        workflow_host_sandbox: WorkflowHostSandboxRuntime,
        workflow_discovery: WorkflowDiscoveryClient,
        workflow_principal_registrar: WorkflowPrincipalRegistrar,
        slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
    ) -> Result<Self, WorkflowRuntimeError> {
        Self::new_with_queue_setup(
            store,
            session_runtime,
            workflow_host_sandbox,
            workflow_discovery,
            workflow_principal_registrar,
            slack_bot_token_resolver,
            QueueSetup::Create,
        )
        .await
    }

    /// [`WorkflowRuntime::new`], choosing whether the queues are created or
    /// only checked.
    pub async fn new_with_queue_setup(
        store: PgSessionStore,
        session_runtime: SessionRuntime,
        workflow_host_sandbox: WorkflowHostSandboxRuntime,
        workflow_discovery: WorkflowDiscoveryClient,
        workflow_principal_registrar: WorkflowPrincipalRegistrar,
        slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
        queue_setup: QueueSetup,
    ) -> Result<Self, WorkflowRuntimeError> {
        match queue_setup {
            QueueSetup::Create => create_workflow_queues(store.pool()).await?,
            QueueSetup::Verify => verify_workflow_queues(store.pool()).await?,
        }
        let client = Client::from_pool_with_options(
            store.pool().clone(),
            ClientOptions {
                queue_name: WORKFLOW_QUEUE.to_owned(),
                ..ClientOptions::default()
            },
        )?;
        let schedule_client = Client::from_pool_with_options(
            store.pool().clone(),
            ClientOptions {
                queue_name: WORKFLOW_SCHEDULE_QUEUE.to_owned(),
                ..ClientOptions::default()
            },
        )?;
        let workflow_client = client.clone();

        let discovery = discover_python_workflow_metadata_at_startup(&workflow_discovery).await;
        let enablement = WorkflowEnablement::from_env()?;
        reconcile_workflow_principals(
            &workflow_host_sandbox,
            &workflow_principal_registrar,
            &discovery,
            &enablement,
        )
        .await;
        let schedule_registry = Arc::new(RwLock::new(build_schedule_registry(
            &discovery,
            &enablement,
        )?));
        let webhook_registry = Arc::new(RwLock::new(build_webhook_registry(
            &discovery,
            &enablement,
        )?));
        let starter_registry = Arc::new(RwLock::new(discovery.starters.clone()));
        let sandbox_startable = Arc::new(RwLock::new(build_sandbox_startable(
            &discovery,
            &enablement,
        )));
        let workflow_names = Arc::new(RwLock::new(build_workflow_names(&discovery, &enablement)));

        let task_session_runtime = session_runtime.clone();
        let task_workflow_host_sandbox = workflow_host_sandbox.clone();
        let task_workflow_client = workflow_client.clone();
        let task_slack_bot_token_resolver = slack_bot_token_resolver.clone();
        client.register_task(WORKFLOW_TASK, move |input: WorkflowTaskInput, ctx| {
            let session_runtime = task_session_runtime.clone();
            let workflow_host_sandbox = task_workflow_host_sandbox.clone();
            let workflow_client = task_workflow_client.clone();
            let slack_bot_token_resolver = task_slack_bot_token_resolver.clone();
            async move {
                run_centaur_workflow(
                    input,
                    ctx,
                    session_runtime,
                    workflow_host_sandbox,
                    workflow_client,
                    slack_bot_token_resolver,
                )
                .await
            }
        })?;
        let default_harness = session_runtime.default_harness();
        let schedule_default_harness = default_harness.clone();
        let schedule_tick_client = schedule_client.clone();
        let workflow_client_for_schedule = workflow_client.clone();
        let schedule_registry_for_task = schedule_registry.clone();
        schedule_client.register_task_with(
            TaskRegistrationOptions::new(WORKFLOW_SCHEDULE_TASK),
            move |input: ScheduleTickInput, ctx| {
                let schedule_client = schedule_tick_client.clone();
                let workflow_client = workflow_client_for_schedule.clone();
                let schedules = schedule_registry_for_task.clone();
                let default_harness = schedule_default_harness.clone();
                async move {
                    run_schedule_tick(
                        input,
                        ctx,
                        schedule_client,
                        workflow_client,
                        schedules,
                        default_harness,
                    )
                    .await
                }
            },
        )?;
        let startup_schedules = schedule_registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        reconcile_schedules(&schedule_client, &startup_schedules).await?;

        let terminal_outcome_hook = Arc::new(record_terminal_workflow_outcome);
        let worker = client.start_worker(WorkerOptions {
            worker_id: Some("centaur-api-rs-workflow-worker".to_owned()),
            on_task_terminal: Some(terminal_outcome_hook.clone()),
            concurrency: worker_concurrency(
                WORKFLOW_WORKER_CONCURRENCY_ENV,
                DEFAULT_WORKFLOW_WORKER_CONCURRENCY,
            ),
            on_error: Some(Arc::new(|error| {
                warn!(%error, "absurd workflow worker error");
            })),
            ..WorkerOptions::default()
        });
        let schedule_worker = schedule_client.start_worker(WorkerOptions {
            worker_id: Some("centaur-api-rs-workflow-schedule-worker".to_owned()),
            concurrency: worker_concurrency(
                WORKFLOW_SCHEDULE_WORKER_CONCURRENCY_ENV,
                DEFAULT_WORKFLOW_SCHEDULE_WORKER_CONCURRENCY,
            ),
            on_error: Some(Arc::new(|error| {
                warn!(%error, "absurd workflow schedule worker error");
            })),
            ..WorkerOptions::default()
        });
        info!(
            queue = WORKFLOW_QUEUE,
            task = WORKFLOW_TASK,
            "started absurd workflow worker"
        );
        info!(
            queue = WORKFLOW_SCHEDULE_QUEUE,
            task = WORKFLOW_SCHEDULE_TASK,
            "started absurd workflow schedule worker"
        );

        host_sandbox_reaper::spawn(client.clone(), workflow_host_sandbox.runtime.clone());
        if let Some(interval) = workflow_reconcile_interval() {
            spawn_workflow_metadata_reconciler(
                schedule_client.clone(),
                workflow_client,
                WorkflowMetadataRegistries {
                    webhooks: webhook_registry.clone(),
                    schedules: schedule_registry.clone(),
                    starters: starter_registry.clone(),
                    sandbox_startable: sandbox_startable.clone(),
                    workflow_names: workflow_names.clone(),
                },
                workflow_host_sandbox.clone(),
                workflow_discovery,
                workflow_principal_registrar,
                interval,
            );
        }

        Ok(Self {
            inner: Arc::new(WorkflowRuntimeInner {
                client,
                worker,
                schedule_worker,
                webhook_registry,
                schedule_registry,
                starter_registry,
                default_harness,
                sandbox_startable,
                workflow_names,
            }),
        })
    }

    /// Stops claiming workflow runs and schedule ticks before process exit.
    /// Claimed runs keep going until the process exits. A run claimed later
    /// would lose its worker within seconds, hold its claim until it expires,
    /// and leave its host sandbox behind.
    pub fn stop_claiming(&self) {
        self.inner.worker.stop_claiming();
        self.inner.schedule_worker.stop_claiming();
    }

    pub async fn create_run(
        &self,
        request: CreateWorkflowRunRequest,
    ) -> Result<CreateWorkflowRunResponse, WorkflowRuntimeError> {
        self.spawn_run(request, None, None).await
    }

    /// `create_run` for an authenticated API caller: the run's Python context
    /// gets `caller` as `ctx.caller`.
    pub async fn create_run_as(
        &self,
        request: CreateWorkflowRunRequest,
        caller: WorkflowCaller,
    ) -> Result<CreateWorkflowRunResponse, WorkflowRuntimeError> {
        self.spawn_run(request, None, Some(caller)).await
    }

    pub async fn create_button_run(
        &self,
        request: CreateWorkflowRunRequest,
        feedback: Option<slack_button_feedback::ButtonFeedback>,
    ) -> Result<CreateWorkflowRunResponse, WorkflowRuntimeError> {
        self.spawn_run(request, feedback, None).await
    }

    /// Whether a workflow declares `SANDBOX_STARTABLE = True`, so a principal
    /// token without `workflows_write` may start it. Refreshed with the rest
    /// of the discovery metadata.
    pub fn is_sandbox_startable(&self, workflow_name: &str) -> bool {
        self.inner
            .sandbox_startable
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(workflow_name.trim())
    }

    /// The names of the enabled workflows that discovery found, in sorted
    /// order. Refreshed with the rest of the discovery metadata.
    pub fn workflow_names(&self) -> Vec<String> {
        self.inner
            .workflow_names
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    async fn spawn_run(
        &self,
        request: CreateWorkflowRunRequest,
        feedback: Option<slack_button_feedback::ButtonFeedback>,
        caller: Option<WorkflowCaller>,
    ) -> Result<CreateWorkflowRunResponse, WorkflowRuntimeError> {
        let workflow_name = request.workflow_name.trim();
        if workflow_name.is_empty() {
            return Err(WorkflowRuntimeError::BadRequest(
                "workflow_name must not be empty".to_owned(),
            ));
        }
        WorkflowEnablement::from_env()?.ensure_enabled(workflow_name)?;
        let spawn = self
            .inner
            .client
            .spawn(
                WORKFLOW_TASK,
                WorkflowTaskInput {
                    workflow_name: workflow_name.to_owned(),
                    input: request.input,
                    harness_type: request
                        .harness_type
                        .unwrap_or_else(|| self.inner.default_harness.clone()),
                    slack_button_feedback: feedback,
                    caller,
                },
                SpawnOptions {
                    max_attempts: request.max_attempts,
                    idempotency_key: request.idempotency_key,
                    ..SpawnOptions::default()
                },
            )
            .await?;
        let initial_run_id = self.initial_run_id(&spawn.task_id).await?;
        Ok(CreateWorkflowRunResponse {
            ok: true,
            run_id: spawn.run_id,
            initial_run_id,
            task_id: spawn.task_id,
            status: "queued".to_owned(),
            created: spawn.created,
        })
    }

    pub async fn initial_run_id(&self, task_id: &str) -> Result<String, WorkflowRuntimeError> {
        let (_, run_table) = absurd_queue_tables(WORKFLOW_QUEUE)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            select run_id::text as run_id
            from {run_table}
            where task_id = $1::uuid
            order by attempt, run_id
            limit 1
            "#,
        )))
        .bind(task_id)
        .fetch_optional(self.inner.client.pool())
        .await?;
        row.map(|row| row.try_get("run_id"))
            .transpose()?
            .ok_or_else(|| WorkflowRuntimeError::NotFound(task_id.to_owned()))
    }

    pub async fn list_runs(
        &self,
        limit: i64,
        workflow_name: Option<&str>,
    ) -> Result<Vec<WorkflowRun>, WorkflowRuntimeError> {
        let limit = list_runs_limit(limit);
        let mut runs = Vec::new();
        runs.extend(
            self.list_runs_for_queue(WORKFLOW_QUEUE, limit, workflow_name)
                .await?,
        );
        runs.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then(b.task_id.cmp(&a.task_id))
        });
        runs.truncate(limit as usize);
        Ok(runs)
    }

    async fn list_runs_for_queue(
        &self,
        queue_name: &str,
        limit: i64,
        workflow_name: Option<&str>,
    ) -> Result<Vec<WorkflowRun>, WorkflowRuntimeError> {
        let (task_table, run_table) = absurd_queue_tables(queue_name)?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            select
                r.run_id::text as run_id,
                (
                    select initial.run_id::text
                    from {run_table} initial
                    where initial.task_id = t.task_id
                    order by initial.attempt, initial.run_id
                    limit 1
                ) as initial_run_id,
                t.task_id::text as task_id,
                t.task_name,
                t.params,
                t.state,
                t.attempts,
                t.completed_payload,
                r.failure_reason,
                t.enqueue_at as created_at,
                greatest(t.enqueue_at, coalesce(r.available_at, t.enqueue_at)) as updated_at
            from {task_table} t
            join {run_table} r on r.run_id = t.last_attempt_run
            where (
                $2::text is null
                or coalesce(t.params->>'workflow_name', '{WORKFLOW_TASK}') = $2
            )
            order by t.enqueue_at desc, t.task_id desc
            limit $1
            "#,
        )))
        .bind(limit)
        .bind(workflow_name)
        .fetch_all(self.inner.client.pool())
        .await?;

        rows.into_iter().map(workflow_run_from_row).collect()
    }

    pub async fn get_run(&self, run_id: &str) -> Result<WorkflowRun, WorkflowRuntimeError> {
        self.get_run_for_queue(WORKFLOW_QUEUE, run_id)
            .await?
            .ok_or_else(|| WorkflowRuntimeError::NotFound(run_id.to_owned()))
    }

    async fn get_run_for_queue(
        &self,
        queue_name: &str,
        run_id: &str,
    ) -> Result<Option<WorkflowRun>, WorkflowRuntimeError> {
        let (task_table, run_table) = absurd_queue_tables(queue_name)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            select
                r.run_id::text as run_id,
                (
                    select initial.run_id::text
                    from {run_table} initial
                    where initial.task_id = t.task_id
                    order by initial.attempt, initial.run_id
                    limit 1
                ) as initial_run_id,
                t.task_id::text as task_id,
                t.task_name,
                t.params,
                t.state,
                t.attempts,
                t.completed_payload,
                r.failure_reason,
                t.enqueue_at as created_at,
                greatest(t.enqueue_at, coalesce(r.available_at, t.enqueue_at)) as updated_at
            from {run_table} r
            join {task_table} t on t.task_id = r.task_id
            where r.run_id = $1::uuid
            "#,
        )))
        .bind(run_id)
        .fetch_optional(self.inner.client.pool())
        .await?;
        row.map(workflow_run_from_row).transpose()
    }

    pub async fn cancel_run(&self, run_id: &str) -> Result<(), WorkflowRuntimeError> {
        let run = self.get_run(run_id).await?;
        self.inner.client.cancel_task(&run.task_id, None).await?;
        Ok(())
    }

    pub async fn emit_event(
        &self,
        event_name: &str,
        payload: Value,
    ) -> Result<(), WorkflowRuntimeError> {
        self.inner
            .client
            .emit_event(event_name, payload, Some(WORKFLOW_QUEUE))
            .await?;
        Ok(())
    }

    pub fn get_webhook(&self, slug: &str) -> Option<RegisteredWorkflowWebhook> {
        self.inner
            .webhook_registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(slug)
            .cloned()
    }

    pub fn list_webhooks(&self) -> Vec<RegisteredWorkflowWebhook> {
        self.inner
            .webhook_registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// API caller classes allowed to start `workflow_name`, or `None` when the
    /// workflow does not restrict who may start it.
    pub fn workflow_starters(&self, workflow_name: &str) -> Option<BTreeSet<String>> {
        self.inner
            .starter_registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(workflow_name.trim())
            .cloned()
    }

    pub fn list_schedules(&self) -> Vec<RegisteredWorkflowSchedule> {
        self.inner
            .schedule_registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect()
    }
}

fn absurd_queue_tables(
    queue_name: &str,
) -> Result<(&'static str, &'static str), WorkflowRuntimeError> {
    match queue_name {
        WORKFLOW_QUEUE => Ok(("absurd.t_centaur_workflows", "absurd.r_centaur_workflows")),
        WORKFLOW_SCHEDULE_QUEUE => Ok((
            "absurd.t_centaur_workflow_schedules",
            "absurd.r_centaur_workflow_schedules",
        )),
        other => Err(WorkflowRuntimeError::Internal(format!(
            "unknown workflow queue {other:?}"
        ))),
    }
}

/// The enabled workflows that declare `SANDBOX_STARTABLE = True`.
fn build_sandbox_startable(
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) -> BTreeSet<String> {
    discovery
        .sandbox_startable
        .iter()
        .filter(|workflow_name| enablement.is_enabled(workflow_name))
        .cloned()
        .collect()
}

/// The names of the enabled workflows.
fn build_workflow_names(
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) -> BTreeSet<String> {
    discovery
        .workflow_names
        .iter()
        .filter(|workflow_name| enablement.is_enabled(workflow_name))
        .cloned()
        .collect()
}

/// Replaces the names of the enabled workflows with those of a new discovery.
fn replace_workflow_names(
    registry: &RwLock<BTreeSet<String>>,
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) {
    *registry
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
        build_workflow_names(discovery, enablement);
}

fn build_webhook_registry(
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) -> Result<BTreeMap<String, RegisteredWorkflowWebhook>, WorkflowRuntimeError> {
    let mut registry = BTreeMap::new();
    for webhook in discovery.webhooks.clone() {
        if !enablement.is_enabled(&webhook.workflow_name) {
            continue;
        }
        insert_webhook(&mut registry, webhook)?;
    }
    for webhook in default_workflow_webhooks() {
        if !enablement.is_enabled(&webhook.workflow_name) {
            continue;
        }
        insert_webhook_if_absent(&mut registry, webhook)?;
    }
    if let Ok(raw) = env::var("WORKFLOW_WEBHOOKS_JSON") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let webhooks: Vec<RegisteredWorkflowWebhook> = serde_json::from_str(trimmed)?;
            for webhook in webhooks {
                if !enablement.is_enabled(&webhook.workflow_name) {
                    continue;
                }
                insert_webhook_replace(&mut registry, webhook)?;
            }
        }
    }
    Ok(registry)
}

fn build_schedule_registry(
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) -> Result<BTreeMap<String, RegisteredWorkflowSchedule>, WorkflowRuntimeError> {
    let mut registry = BTreeMap::new();
    for schedule in &discovery.schedules {
        let schedule = normalize_schedule(schedule.clone())?;
        if !enablement.is_enabled(&schedule.workflow_name) {
            continue;
        }
        if registry
            .insert(schedule.schedule_id.clone(), schedule.clone())
            .is_some()
        {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "duplicate workflow schedule_id {:?}",
                schedule.schedule_id
            )));
        }
    }
    Ok(registry)
}

fn insert_webhook(
    registry: &mut BTreeMap<String, RegisteredWorkflowWebhook>,
    mut webhook: RegisteredWorkflowWebhook,
) -> Result<(), WorkflowRuntimeError> {
    normalize_webhook(&mut webhook)?;
    let slug = webhook.spec.slug.clone();
    if registry.insert(slug.clone(), webhook).is_some() {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "duplicate workflow webhook slug {slug:?}"
        )));
    }
    Ok(())
}

fn insert_webhook_if_absent(
    registry: &mut BTreeMap<String, RegisteredWorkflowWebhook>,
    mut webhook: RegisteredWorkflowWebhook,
) -> Result<(), WorkflowRuntimeError> {
    normalize_webhook(&mut webhook)?;
    registry.entry(webhook.spec.slug.clone()).or_insert(webhook);
    Ok(())
}

fn insert_webhook_replace(
    registry: &mut BTreeMap<String, RegisteredWorkflowWebhook>,
    mut webhook: RegisteredWorkflowWebhook,
) -> Result<(), WorkflowRuntimeError> {
    normalize_webhook(&mut webhook)?;
    registry.insert(webhook.spec.slug.clone(), webhook);
    Ok(())
}

fn normalize_webhook(webhook: &mut RegisteredWorkflowWebhook) -> Result<(), WorkflowRuntimeError> {
    if webhook.workflow_name.trim().is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(
            "workflow webhook workflow_name must not be empty".to_owned(),
        ));
    }
    if !valid_webhook_slug(&webhook.spec.slug) {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "invalid workflow webhook slug {:?}",
            webhook.spec.slug
        )));
    }
    webhook.spec.allowed_methods = webhook
        .spec
        .allowed_methods
        .iter()
        .map(|method| method.trim().to_ascii_uppercase())
        .collect();
    if webhook.spec.allowed_methods.is_empty()
        || webhook
            .spec
            .allowed_methods
            .iter()
            .any(|method| method.is_empty() || !method.chars().all(|ch| ch.is_ascii_alphabetic()))
    {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "workflow webhook {:?} has invalid allowed_methods",
            webhook.spec.slug
        )));
    }
    webhook.spec.allowed_content_types = webhook
        .spec
        .allowed_content_types
        .iter()
        .map(|content_type| content_type.trim().to_ascii_lowercase())
        .collect();
    if webhook.spec.allowed_content_types.is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "workflow webhook {:?} must allow at least one content type",
            webhook.spec.slug
        )));
    }
    match &webhook.spec.auth {
        WorkflowWebhookAuth::None => {}
        WorkflowWebhookAuth::Hmac {
            secret_ref,
            signature_header,
            algorithm,
            encoding,
            ..
        } => {
            if secret_ref.trim().is_empty() || signature_header.trim().is_empty() {
                return Err(WorkflowRuntimeError::BadRequest(format!(
                    "workflow webhook {:?} hmac auth requires secret_ref and signature_header",
                    webhook.spec.slug
                )));
            }
            if algorithm != "sha256" {
                return Err(WorkflowRuntimeError::BadRequest(
                    "only sha256 webhook HMAC auth is supported".to_owned(),
                ));
            }
            if !matches!(encoding.as_str(), "hex" | "base64") {
                return Err(WorkflowRuntimeError::BadRequest(
                    "webhook HMAC encoding must be hex or base64".to_owned(),
                ));
            }
        }
        WorkflowWebhookAuth::Github { secret_ref }
        | WorkflowWebhookAuth::StandardWebhooks { secret_ref }
        | WorkflowWebhookAuth::Bearer { secret_ref } => {
            if secret_ref.trim().is_empty() {
                return Err(WorkflowRuntimeError::BadRequest(format!(
                    "workflow webhook {:?} auth requires secret_ref",
                    webhook.spec.slug
                )));
            }
        }
    }
    if let Some(filter) = &mut webhook.spec.filter {
        normalize_webhook_filter(&webhook.spec.slug, filter)?;
    }
    Ok(())
}

fn normalize_webhook_filter(
    slug: &str,
    filter: &mut WebhookFilter,
) -> Result<(), WorkflowRuntimeError> {
    normalize_webhook_filter_node(slug, filter, "filter")
}

fn normalize_webhook_filter_node(
    slug: &str,
    filter: &mut WebhookFilter,
    path: &str,
) -> Result<(), WorkflowRuntimeError> {
    let has_any = filter.any.is_some();
    let has_all = filter.all.is_some();
    let has_leaf = filter.source.is_some()
        || filter.key.is_some()
        || filter.op.is_some()
        || filter.value.is_some()
        || filter.values.is_some();
    if usize::from(has_any) + usize::from(has_all) + usize::from(has_leaf) != 1 {
        return Err(invalid_webhook_filter(
            slug,
            path,
            "node must be exactly one of any, all, or a leaf predicate",
        ));
    }

    if let Some(any) = &mut filter.any {
        if any.is_empty() {
            return Err(invalid_webhook_filter(slug, path, "any must not be empty"));
        }
        for (index, child) in any.iter_mut().enumerate() {
            normalize_webhook_filter_node(slug, child, &format!("{path}.any[{index}]"))?;
        }
        return Ok(());
    }
    if let Some(all) = &mut filter.all {
        if all.is_empty() {
            return Err(invalid_webhook_filter(slug, path, "all must not be empty"));
        }
        for (index, child) in all.iter_mut().enumerate() {
            normalize_webhook_filter_node(slug, child, &format!("{path}.all[{index}]"))?;
        }
        return Ok(());
    }

    let source = normalize_required_filter_string(&mut filter.source)
        .ok_or_else(|| invalid_webhook_filter(slug, path, "leaf requires source"))?;
    let key = normalize_required_filter_string(&mut filter.key)
        .ok_or_else(|| invalid_webhook_filter(slug, path, "leaf requires key"))?;
    let op = normalize_required_filter_string(&mut filter.op)
        .ok_or_else(|| invalid_webhook_filter(slug, path, "leaf requires op"))?;
    filter.source = Some(source.to_ascii_lowercase());
    filter.op = Some(op.to_ascii_lowercase());
    let source = filter.source.as_deref().unwrap_or_default();
    let op = filter.op.as_deref().unwrap_or_default();
    if !matches!(source, "header" | "body") {
        return Err(invalid_webhook_filter(
            slug,
            path,
            "source must be header or body",
        ));
    }
    if source == "body" && key.split('.').any(|part| part.trim().is_empty()) {
        return Err(invalid_webhook_filter(
            slug,
            path,
            "body key must be a non-empty dot path",
        ));
    }
    match op {
        "equals" | "contains" | "prefix" => {
            if filter.values.is_some() {
                return Err(invalid_webhook_filter(
                    slug,
                    path,
                    "values is only valid with op in",
                ));
            }
            normalize_required_filter_string(&mut filter.value).ok_or_else(|| {
                invalid_webhook_filter(slug, path, "op requires a non-empty value")
            })?;
        }
        "in" => {
            if filter.value.is_some() {
                return Err(invalid_webhook_filter(
                    slug,
                    path,
                    "value is not valid with op in",
                ));
            }
            let Some(values) = &mut filter.values else {
                return Err(invalid_webhook_filter(
                    slug,
                    path,
                    "op in requires non-empty values",
                ));
            };
            for value in values.iter_mut() {
                *value = value.trim().to_owned();
            }
            if values.is_empty() || values.iter().any(String::is_empty) {
                return Err(invalid_webhook_filter(
                    slug,
                    path,
                    "op in requires non-empty values",
                ));
            }
        }
        _ => {
            return Err(invalid_webhook_filter(
                slug,
                path,
                "op must be equals, in, contains, or prefix",
            ));
        }
    }
    Ok(())
}

fn normalize_required_filter_string(value: &mut Option<String>) -> Option<String> {
    let normalized = value.as_ref()?.trim().to_owned();
    if normalized.is_empty() {
        return None;
    }
    *value = Some(normalized.clone());
    Some(normalized)
}

fn invalid_webhook_filter(slug: &str, path: &str, reason: &str) -> WorkflowRuntimeError {
    WorkflowRuntimeError::BadRequest(format!(
        "workflow webhook {slug:?} has invalid filter at {path}: {reason}"
    ))
}

fn valid_webhook_slug(slug: &str) -> bool {
    let mut chars = slug.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if slug.len() > 128 || !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return false;
    }
    slug.chars()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '.' | '_' | '-'))
}

fn normalize_schedule(raw: Value) -> Result<RegisteredWorkflowSchedule, WorkflowRuntimeError> {
    let object = raw.as_object().ok_or_else(|| {
        WorkflowRuntimeError::BadRequest("workflow SCHEDULE must be an object".to_owned())
    })?;
    let workflow_name = object
        .get("workflow_name")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest("workflow SCHEDULE missing workflow_name".to_owned())
        })?
        .trim()
        .to_owned();
    let schedule_id = object
        .get("schedule_id")
        .and_then(Value::as_str)
        .unwrap_or(&workflow_name)
        .trim()
        .to_owned();
    if !valid_webhook_slug(&schedule_id) {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "invalid workflow schedule_id {schedule_id:?}"
        )));
    }
    let enabled = schedule_bool(object.get("enabled"), true);
    let no_delivery = schedule_bool(object.get("no_delivery"), false);
    let timezone = object
        .get("timezone")
        .and_then(Value::as_str)
        .unwrap_or("America/Los_Angeles")
        .trim()
        .to_owned();
    let kind = if let Some(cron) = object.get("cron").and_then(Value::as_str) {
        let cron = cron.trim().to_owned();
        if cron.is_empty() {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "workflow schedule {schedule_id:?} has empty cron"
            )));
        }
        WorkflowScheduleKind::Cron { cron }
    } else if let Some(interval_seconds) = object.get("interval_seconds").and_then(Value::as_u64) {
        if interval_seconds == 0 {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "workflow schedule {schedule_id:?} interval_seconds must be > 0"
            )));
        }
        WorkflowScheduleKind::Interval { interval_seconds }
    } else {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "workflow schedule {schedule_id:?} must have cron or interval_seconds"
        )));
    };
    let input = workflow_schedule_input(&workflow_name, object, no_delivery);
    Ok(RegisteredWorkflowSchedule {
        schedule_id,
        workflow_name,
        source_path: object
            .get("source_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        kind,
        timezone,
        input,
        enabled,
        no_delivery,
    })
}

fn schedule_bool(value: Option<&Value>, default: bool) -> bool {
    match value {
        Some(Value::Bool(value)) => *value,
        Some(Value::String(value)) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Some(Value::Number(value)) => value.as_i64().unwrap_or(1) != 0,
        Some(Value::Null) | None => default,
        _ => default,
    }
}

fn workflow_schedule_input(
    workflow_name: &str,
    object: &serde_json::Map<String, Value>,
    no_delivery: bool,
) -> Value {
    let mut input = object
        .get("input")
        .cloned()
        .unwrap_or_else(|| json!({}))
        .as_object()
        .cloned()
        .unwrap_or_default();
    let metadata = input
        .entry("metadata")
        .or_insert_with(|| json!({}))
        .as_object_mut();
    if let Some(metadata) = metadata {
        metadata.insert("source".to_owned(), json!("workflow_schedule"));
        metadata.insert("workflow_name".to_owned(), json!(workflow_name));
        metadata.insert("no_delivery".to_owned(), json!(no_delivery));
    }
    if let Some(thread_key) = object.get("thread_key").and_then(Value::as_str)
        && !thread_key.trim().is_empty()
    {
        input.insert("thread_key".to_owned(), json!(thread_key.trim()));
        if !input.contains_key("delivery")
            && let Some((channel, thread_ts)) = split_slack_thread_key(thread_key.trim())
        {
            input.insert(
                "delivery".to_owned(),
                json!({
                    "platform": "slack",
                    "channel": channel,
                    "thread_ts": thread_ts,
                }),
            );
        }
    }
    if let Some(slack_channel) = object.get("slack_channel").and_then(Value::as_str) {
        let slack_channel = slack_channel.trim().trim_start_matches('#');
        if !slack_channel.is_empty() && !input.contains_key("delivery") {
            input.insert(
                "delivery".to_owned(),
                json!({
                    "platform": "slack",
                    "channel": slack_channel,
                }),
            );
        }
    }
    Value::Object(input)
}

fn split_slack_thread_key(thread_key: &str) -> Option<(&str, &str)> {
    let parts = thread_key.split(':').collect::<Vec<_>>();
    match parts.as_slice() {
        [channel, thread_ts] if !channel.is_empty() && !thread_ts.is_empty() => {
            Some((channel, thread_ts))
        }
        ["slack", channel, thread_ts] if !channel.is_empty() && !thread_ts.is_empty() => {
            Some((channel, thread_ts))
        }
        _ => None,
    }
}

fn default_workflow_webhooks() -> Vec<RegisteredWorkflowWebhook> {
    vec![
        RegisteredWorkflowWebhook {
            workflow_name: "github_issue_triage".to_owned(),
            source_path: "workflows/github_issue_triage.py".to_owned(),
            spec: WorkflowWebhookSpec {
                slug: "github-issue-triage".to_owned(),
                provider: Some("github".to_owned()),
                auth: WorkflowWebhookAuth::Github {
                    secret_ref: "GITHUB_WEBHOOK_SECRET".to_owned(),
                },
                trigger_key: Some(WorkflowWebhookTriggerKey::Header {
                    header: "X-GitHub-Delivery".to_owned(),
                }),
                allowed_methods: vec!["POST".to_owned()],
                allowed_content_types: vec![
                    "application/json".to_owned(),
                    "application/x-www-form-urlencoded".to_owned(),
                ],
                filter: None,
            },
        },
        RegisteredWorkflowWebhook {
            workflow_name: "consensus_ci_triage".to_owned(),
            source_path: "centaur-tempo/workflows/consensus_ci_triage.py".to_owned(),
            spec: WorkflowWebhookSpec {
                slug: "github-consensus-ci-triage".to_owned(),
                provider: Some("github".to_owned()),
                auth: WorkflowWebhookAuth::Github {
                    secret_ref: "GITHUB_WEBHOOK_SECRET".to_owned(),
                },
                trigger_key: Some(WorkflowWebhookTriggerKey::Header {
                    header: "X-GitHub-Delivery".to_owned(),
                }),
                allowed_methods: vec!["POST".to_owned()],
                allowed_content_types: vec![
                    "application/json".to_owned(),
                    "application/x-www-form-urlencoded".to_owned(),
                ],
                filter: None,
            },
        },
        RegisteredWorkflowWebhook {
            workflow_name: "trivy_vulnerability_intake".to_owned(),
            source_path: "centaur-tempo/workflows/trivy_vulnerability_intake.py".to_owned(),
            spec: WorkflowWebhookSpec {
                slug: "trivy-vulnerability-intake".to_owned(),
                provider: Some("alertmanager".to_owned()),
                auth: WorkflowWebhookAuth::Bearer {
                    secret_ref: "TRIVY_INTAKE_WEBHOOK_TOKEN".to_owned(),
                },
                trigger_key: None,
                allowed_methods: vec!["POST".to_owned()],
                allowed_content_types: vec!["application/json".to_owned()],
                filter: None,
            },
        },
    ]
}

fn default_webhook_methods() -> Vec<String> {
    vec!["POST".to_owned()]
}

fn default_webhook_content_types() -> Vec<String> {
    vec!["application/json".to_owned()]
}

fn default_signature_header() -> String {
    "X-Webhook-Signature".to_owned()
}

fn default_signature_prefix() -> String {
    "sha256=".to_owned()
}

fn default_hmac_algorithm() -> String {
    "sha256".to_owned()
}

fn default_hmac_encoding() -> String {
    "hex".to_owned()
}

#[derive(Debug, Deserialize)]
struct PythonWorkflowDiscovery {
    workflow_name: String,
    source_path: String,
    #[serde(default)]
    webhooks: Vec<RegisteredWorkflowWebhook>,
    #[serde(default)]
    schedule: Option<Value>,
    #[serde(default)]
    principal: Option<PythonWorkflowPrincipal>,
    #[serde(default)]
    starters: Option<BTreeSet<String>>,
    #[serde(default)]
    sandbox_startable: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum PythonWorkflowPrincipal {
    Enabled(bool),
    Reference(String),
}

#[derive(Debug, Deserialize)]
struct PythonWorkflowDiscoveryPayload {
    workflows: Vec<PythonWorkflowDiscovery>,
}

#[derive(Debug, Default)]
struct PythonWorkflowMetadata {
    webhooks: Vec<RegisteredWorkflowWebhook>,
    schedules: Vec<Value>,
    workflow_names: BTreeSet<String>,
    principals: BTreeMap<String, WorkflowPrincipalDeclaration>,
    starters: WorkflowStarters,
    sandbox_startable: BTreeSet<String>,
}

fn metadata_from_discovery_payload(
    payload: PythonWorkflowDiscoveryPayload,
) -> PythonWorkflowMetadata {
    let mut metadata = PythonWorkflowMetadata::default();
    for workflow in payload.workflows {
        metadata
            .workflow_names
            .insert(workflow.workflow_name.clone());
        if workflow.sandbox_startable {
            metadata
                .sandbox_startable
                .insert(workflow.workflow_name.clone());
        }
        metadata.webhooks.extend(workflow.webhooks);
        if let Some(starters) = workflow.starters {
            metadata
                .starters
                .insert(workflow.workflow_name.clone(), starters);
        }
        if let Some(mut schedule) = workflow.schedule {
            if let Some(object) = schedule.as_object_mut() {
                object
                    .entry("workflow_name".to_owned())
                    .or_insert_with(|| json!(workflow.workflow_name));
                object
                    .entry("source_path".to_owned())
                    .or_insert_with(|| json!(workflow.source_path));
            }
            metadata.schedules.push(schedule);
        }
        match workflow.principal {
            Some(PythonWorkflowPrincipal::Enabled(true)) => {
                metadata.principals.insert(
                    workflow.workflow_name,
                    WorkflowPrincipalDeclaration::Managed,
                );
            }
            Some(PythonWorkflowPrincipal::Reference(reference)) if !reference.trim().is_empty() => {
                metadata.principals.insert(
                    workflow.workflow_name,
                    WorkflowPrincipalDeclaration::Existing(reference.trim().to_owned()),
                );
            }
            _ => {}
        }
    }
    metadata
}

async fn reconcile_workflow_principals(
    sandbox: &WorkflowHostSandboxRuntime,
    registrar: &WorkflowPrincipalRegistrar,
    discovery: &PythonWorkflowMetadata,
    enablement: &WorkflowEnablement,
) {
    let mut principals = discovery.principals.clone();
    principals.retain(|workflow_name, _| enablement.is_enabled(workflow_name));
    let required = principals.keys().cloned().collect();
    let registered = registrar.register_workflow_principals(&principals).await;
    sandbox.update_workflow_principals(registered, required);
}

/// Waits for the first successful discovery. Until it succeeds api-rs is not
/// ready, so no run starts against an empty registry, which would treat every
/// workflow as unrestricted by `WORKFLOW_STARTERS`.
async fn discover_python_workflow_metadata_at_startup(
    discovery: &WorkflowDiscoveryClient,
) -> PythonWorkflowMetadata {
    let mut delay = WORKFLOW_STARTUP_DISCOVERY_INITIAL_DELAY;
    loop {
        match discovery.discover().await {
            Ok(metadata) => return metadata,
            Err(error) => {
                warn!(%error, retry_in_secs = delay.as_secs(), "workflow discovery failed at startup; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(WORKFLOW_STARTUP_DISCOVERY_MAX_DELAY);
            }
        }
    }
}

async fn reconcile_schedules(
    client: &Client,
    schedules: &BTreeMap<String, RegisteredWorkflowSchedule>,
) -> Result<(), WorkflowRuntimeError> {
    for schedule in schedules.values() {
        if !schedule.enabled {
            let cancelled = cancel_inactive_schedule_ticks(client, &schedule.schedule_id).await?;
            if cancelled > 0 {
                info!(
                    schedule_id = %schedule.schedule_id,
                    workflow_name = %schedule.workflow_name,
                    cancelled,
                    "cancelled pending schedule ticks for disabled workflow schedule"
                );
            }
            continue;
        }
        let outcome = ensure_schedule_tick(client, schedule, None).await?;
        info!(
            schedule_id = %schedule.schedule_id,
            workflow_name = %schedule.workflow_name,
            next_run_at = %outcome.next_run_at.to_rfc3339(),
            spawned = outcome.spawned,
            cancelled = outcome.cancelled,
            "reconciled absurd workflow schedule"
        );
    }
    Ok(())
}

fn workflow_reconcile_interval() -> Option<Duration> {
    let seconds = env::var(WORKFLOW_RECONCILE_INTERVAL_SECS_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_WORKFLOW_RECONCILE_INTERVAL_SECS);
    (seconds > 0).then(|| Duration::from_secs(seconds))
}

/// Resolve a worker concurrency from `env_name`, falling back to `default` when
/// the value is unset, empty, non-numeric, or zero.
fn worker_concurrency(env_name: &str, default: usize) -> usize {
    parse_worker_concurrency(env::var(env_name).ok().as_deref(), default)
}

/// Pure parse for [`worker_concurrency`], split out so it is testable without
/// mutating process environment.
fn parse_worker_concurrency(raw: Option<&str>, default: usize) -> usize {
    raw.and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

/// The discovery-derived registries that the metadata reconciler refreshes
/// together on every pass.
#[derive(Clone)]
struct WorkflowMetadataRegistries {
    webhooks: Arc<RwLock<BTreeMap<String, RegisteredWorkflowWebhook>>>,
    schedules: Arc<RwLock<BTreeMap<String, RegisteredWorkflowSchedule>>>,
    starters: Arc<RwLock<WorkflowStarters>>,
    sandbox_startable: Arc<RwLock<BTreeSet<String>>>,
    workflow_names: Arc<RwLock<BTreeSet<String>>>,
}

fn spawn_workflow_metadata_reconciler(
    schedule_client: Client,
    workflow_client: Client,
    registries: WorkflowMetadataRegistries,
    workflow_host_sandbox: WorkflowHostSandboxRuntime,
    workflow_discovery: WorkflowDiscoveryClient,
    workflow_principal_registrar: WorkflowPrincipalRegistrar,
    interval: Duration,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        let mut reaper = RemovedWorkflowReaper::from_env();
        let mut queue_metrics = WorkflowQueueMetricsRecorder::default();
        // Startup discovery already ran; wait one full period before refreshing.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            match reconcile_workflow_metadata_once(
                &schedule_client,
                &registries,
                &workflow_host_sandbox,
                &workflow_discovery,
                &workflow_principal_registrar,
            )
            .await
            {
                Ok((metadata, schedules)) => {
                    if let Err(error) = record_workflow_queue_metrics(
                        &mut queue_metrics,
                        [(WORKFLOW_QUEUE, &workflow_client)],
                        &metadata.workflow_names,
                    )
                    .await
                    {
                        warn!(%error, "failed to record workflow queue metrics");
                    }
                    if let Err(error) = reaper
                        .reap(&workflow_client, &schedule_client, &metadata, &schedules)
                        .await
                    {
                        warn!(%error, "failed to reap removed workflow tasks");
                    }
                }
                Err(error) => warn!(%error, "failed to reconcile workflow metadata"),
            }
        }
    });
}

async fn reconcile_workflow_metadata_once(
    schedule_client: &Client,
    registries: &WorkflowMetadataRegistries,
    workflow_host_sandbox: &WorkflowHostSandboxRuntime,
    workflow_discovery: &WorkflowDiscoveryClient,
    workflow_principal_registrar: &WorkflowPrincipalRegistrar,
) -> Result<
    (
        PythonWorkflowMetadata,
        BTreeMap<String, RegisteredWorkflowSchedule>,
    ),
    WorkflowRuntimeError,
> {
    let enablement = WorkflowEnablement::from_env()?;
    let discovery = workflow_discovery.discover().await?;
    let next_webhooks = build_webhook_registry(&discovery, &enablement)?;
    let next_schedules = build_schedule_registry(&discovery, &enablement)?;
    reconcile_workflow_principals(
        workflow_host_sandbox,
        workflow_principal_registrar,
        &discovery,
        &enablement,
    )
    .await;
    {
        let mut webhooks = registries
            .webhooks
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *webhooks = next_webhooks;
    }
    {
        let mut schedules = registries
            .schedules
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *schedules = next_schedules.clone();
    }
    {
        let mut starters = registries
            .starters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *starters = discovery.starters.clone();
    }
    {
        let mut startable = registries
            .sandbox_startable
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *startable = build_sandbox_startable(&discovery, &enablement);
    }
    replace_workflow_names(&registries.workflow_names, &discovery, &enablement);
    reconcile_schedules(schedule_client, &next_schedules).await?;
    info!(
        webhook_count = discovery.webhooks.len(),
        schedule_count = discovery.schedules.len(),
        "reconciled workflow metadata"
    );
    Ok((discovery, next_schedules))
}

/// Cancels queued/running runs and pending schedule ticks that reference a
/// workflow which is no longer discoverable on disk. Without this, runs of a
/// deleted workflow keep retrying (each attempt spawning a sandbox that fails
/// with `unknown workflow_name`) and an interrupted run can sit in `running`
/// forever once its claim lapses.
struct RemovedWorkflowReaper {
    threshold: u32,
    workflow_miss_counts: BTreeMap<String, u32>,
    schedule_miss_counts: BTreeMap<String, u32>,
}

#[derive(Default)]
struct WorkflowQueueMetricsRecorder {
    seen_queue_states: BTreeSet<(String, String)>,
    seen_workflow_states: BTreeSet<(String, String, String)>,
}

struct WorkflowQueueMetricRow {
    queue_name: String,
    workflow_name: String,
    state: String,
    task_count: i64,
    oldest_age_seconds: f64,
}

const WORKFLOW_QUEUE_METRIC_STATES: &[&str] = &["pending", "running", "sleeping"];

async fn record_workflow_queue_metrics(
    recorder: &mut WorkflowQueueMetricsRecorder,
    queues: [(&str, &Client); 1],
    workflow_names: &BTreeSet<String>,
) -> Result<(), WorkflowRuntimeError> {
    let mut rows = Vec::new();
    for (queue_name, client) in queues {
        for state in WORKFLOW_QUEUE_METRIC_STATES {
            recorder
                .seen_queue_states
                .insert((queue_name.to_owned(), (*state).to_owned()));
        }
        rows.extend(fetch_workflow_queue_metric_rows(client, queue_name).await?);
    }

    for workflow_name in workflow_names {
        for state in WORKFLOW_QUEUE_METRIC_STATES {
            recorder.seen_workflow_states.insert((
                WORKFLOW_QUEUE.to_owned(),
                (*state).to_owned(),
                workflow_name.clone(),
            ));
        }
    }

    for row in &rows {
        recorder
            .seen_queue_states
            .insert((row.queue_name.clone(), row.state.clone()));
        recorder.seen_workflow_states.insert((
            row.queue_name.clone(),
            row.state.clone(),
            row.workflow_name.clone(),
        ));
    }

    for (queue_name, state) in &recorder.seen_queue_states {
        centaur_telemetry::set_workflow_queue_tasks(queue_name, state, 0.0);
        centaur_telemetry::set_workflow_queue_oldest_task_age_seconds(queue_name, state, 0.0);
    }
    for (queue_name, state, workflow_name) in &recorder.seen_workflow_states {
        centaur_telemetry::set_workflow_queue_tasks_by_workflow(
            queue_name,
            state,
            workflow_name,
            0.0,
        );
        centaur_telemetry::set_workflow_queue_oldest_task_age_by_workflow_seconds(
            queue_name,
            state,
            workflow_name,
            0.0,
        );
    }

    let mut queue_totals: BTreeMap<(String, String), (i64, f64)> = BTreeMap::new();
    for row in rows {
        let total = queue_totals
            .entry((row.queue_name.clone(), row.state.clone()))
            .or_insert((0, 0.0));
        total.0 += row.task_count;
        total.1 = total.1.max(row.oldest_age_seconds);

        centaur_telemetry::set_workflow_queue_tasks_by_workflow(
            &row.queue_name,
            &row.state,
            &row.workflow_name,
            row.task_count as f64,
        );
        centaur_telemetry::set_workflow_queue_oldest_task_age_by_workflow_seconds(
            &row.queue_name,
            &row.state,
            &row.workflow_name,
            row.oldest_age_seconds,
        );
    }

    for ((queue_name, state), (task_count, oldest_age_seconds)) in queue_totals {
        centaur_telemetry::set_workflow_queue_tasks(&queue_name, &state, task_count as f64);
        centaur_telemetry::set_workflow_queue_oldest_task_age_seconds(
            &queue_name,
            &state,
            oldest_age_seconds,
        );
    }

    Ok(())
}

async fn fetch_workflow_queue_metric_rows(
    client: &Client,
    queue_name: &str,
) -> Result<Vec<WorkflowQueueMetricRow>, WorkflowRuntimeError> {
    let (task_table, _) = absurd_queue_tables(queue_name)?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select
            coalesce(nullif(t.params->>'workflow_name', ''), 'unknown') as workflow_name,
            t.state,
            count(*)::bigint as task_count,
            coalesce(
                extract(
                    epoch from now() - min(
                        case
                            when t.state = 'running'
                                then coalesce(t.first_started_at, t.enqueue_at)
                            else t.enqueue_at
                        end
                    )
                ),
                0
            )::float8 as oldest_age_seconds
        from {task_table} t
        where t.task_name = $1
          and t.state not in {ABSURD_TERMINAL_TASK_STATES}
        group by 1, 2
        "#,
    )))
    .bind(WORKFLOW_TASK)
    .fetch_all(client.pool())
    .await?;

    rows.into_iter()
        .map(|row| {
            Ok(WorkflowQueueMetricRow {
                queue_name: queue_name.to_owned(),
                workflow_name: row.try_get("workflow_name")?,
                state: row.try_get("state")?,
                task_count: row.try_get("task_count")?,
                oldest_age_seconds: row.try_get("oldest_age_seconds")?,
            })
        })
        .collect()
}

impl RemovedWorkflowReaper {
    fn from_env() -> Self {
        let threshold = env::var(WORKFLOW_REAP_REMOVED_AFTER_TICKS_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<u32>().ok())
            .unwrap_or(DEFAULT_WORKFLOW_REAP_REMOVED_AFTER_TICKS);
        Self {
            threshold,
            workflow_miss_counts: BTreeMap::new(),
            schedule_miss_counts: BTreeMap::new(),
        }
    }

    async fn reap(
        &mut self,
        workflow_client: &Client,
        schedule_client: &Client,
        metadata: &PythonWorkflowMetadata,
        schedules: &BTreeMap<String, RegisteredWorkflowSchedule>,
    ) -> Result<(), WorkflowRuntimeError> {
        if self.threshold == 0 {
            return Ok(());
        }
        // An empty discovery result almost certainly means WORKFLOW_DIRS is
        // missing or broken; never treat that as "every workflow was deleted".
        if metadata.workflow_names.is_empty() {
            warn!("workflow discovery returned no workflows; skipping removed-workflow reaping");
            return Ok(());
        }

        let mut active_runs = Vec::new();
        for (queue_name, client) in [(WORKFLOW_QUEUE, workflow_client)] {
            for (task_id, name) in
                fetch_active_named_tasks(client, queue_name, WORKFLOW_TASK, "workflow_name").await?
            {
                active_runs.push((queue_name, task_id, name));
            }
        }
        let run_keyed = active_runs
            .iter()
            .map(|(queue, task_id, name)| (format!("{queue}:{task_id}"), name.clone()))
            .collect::<Vec<_>>();
        let stale_runs = select_stale_cancellations(
            &run_keyed,
            &metadata.workflow_names,
            &mut self.workflow_miss_counts,
            self.threshold,
        );
        for key in &stale_runs {
            let Some((queue_name, task_id)) = key.split_once(':') else {
                continue;
            };
            if let Err(error) = workflow_client.cancel_task(task_id, Some(queue_name)).await {
                warn!(%error, queue_name, task_id, "failed to cancel run of removed workflow");
            } else {
                info!(queue_name, task_id, "cancelled run of removed workflow");
            }
        }

        let known_schedule_ids = schedules.keys().cloned().collect::<BTreeSet<_>>();
        let active_ticks = fetch_active_named_tasks(
            schedule_client,
            WORKFLOW_SCHEDULE_QUEUE,
            WORKFLOW_SCHEDULE_TASK,
            "schedule_id",
        )
        .await?;
        let stale_ticks = select_stale_cancellations(
            &active_ticks,
            &known_schedule_ids,
            &mut self.schedule_miss_counts,
            self.threshold,
        );
        for task_id in &stale_ticks {
            if let Err(error) = schedule_client
                .cancel_task(task_id, Some(WORKFLOW_SCHEDULE_QUEUE))
                .await
            {
                warn!(%error, task_id, "failed to cancel schedule tick of removed workflow");
            } else {
                info!(task_id, "cancelled schedule tick of removed workflow");
            }
        }

        if !stale_runs.is_empty() || !stale_ticks.is_empty() {
            info!(
                cancelled_runs = stale_runs.len(),
                cancelled_schedule_ticks = stale_ticks.len(),
                "reaped tasks referencing removed workflows"
            );
        }
        Ok(())
    }
}

/// Returns `(task_id, name)` for every non-terminal task in the queue, where
/// `name` is extracted from the task params (`workflow_name` for runs,
/// `schedule_id` for schedule ticks). Tasks without the field are skipped.
async fn fetch_active_named_tasks(
    client: &Client,
    queue_name: &str,
    task_name: &str,
    params_name_field: &str,
) -> Result<Vec<(String, String)>, WorkflowRuntimeError> {
    let (task_table, _) = absurd_queue_tables(queue_name)?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select t.task_id::text as task_id, t.params->>'{params_name_field}' as name
        from {task_table} t
        where t.task_name = $1
          and t.state not in {ABSURD_TERMINAL_TASK_STATES}
        "#,
    )))
    .bind(task_name)
    .fetch_all(client.pool())
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let task_id: String = row.try_get("task_id").ok()?;
            let name: Option<String> = row.try_get("name").ok()?;
            Some((task_id, name?))
        })
        .collect())
}

/// Counts consecutive reconcile passes in which each referenced name was
/// absent from `known_names`, and returns the task ids whose name has been
/// missing for at least `threshold` passes. Counters for names that are known
/// again, or no longer referenced by any active task, are dropped.
fn select_stale_cancellations(
    active_tasks: &[(String, String)],
    known_names: &BTreeSet<String>,
    miss_counts: &mut BTreeMap<String, u32>,
    threshold: u32,
) -> Vec<String> {
    let mut active_by_name: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (task_id, name) in active_tasks {
        active_by_name
            .entry(name.as_str())
            .or_default()
            .push(task_id.as_str());
    }
    let mut cancellations = Vec::new();
    let mut next_counts = BTreeMap::new();
    for (name, task_ids) in active_by_name {
        if known_names.contains(name) {
            continue;
        }
        let count = miss_counts
            .get(name)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        if count >= threshold {
            cancellations.extend(task_ids.iter().map(|id| (*id).to_owned()));
        }
        next_counts.insert(name.to_owned(), count);
    }
    *miss_counts = next_counts;
    cancellations
}

async fn run_schedule_tick(
    input: ScheduleTickInput,
    ctx: TaskContext,
    schedule_client: Client,
    workflow_client: Client,
    schedules: Arc<RwLock<BTreeMap<String, RegisteredWorkflowSchedule>>>,
    default_harness: HarnessType,
) -> Result<Value, absurd::Error> {
    ctx.sleep_until("schedule_tick", input.scheduled_at).await?;
    let schedule = match schedules
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&input.schedule_id)
        .cloned()
    {
        Some(schedule) if schedule.enabled => schedule,
        Some(schedule) => {
            info!(
                schedule_id = %schedule.schedule_id,
                "skipping disabled workflow schedule tick"
            );
            return Ok(json!({
                "schedule_id": schedule.schedule_id,
                "scheduled_at": input.scheduled_at.to_rfc3339(),
                "skipped": true,
                "reason": "disabled",
            }));
        }
        None => {
            info!(
                schedule_id = %input.schedule_id,
                "skipping removed workflow schedule tick"
            );
            return Ok(json!({
                "schedule_id": input.schedule_id,
                "scheduled_at": input.scheduled_at.to_rfc3339(),
                "skipped": true,
                "reason": "removed",
            }));
        }
    };
    if is_stale_woken_schedule_tick(&schedule, &input).map_err(absurd_error)? {
        let outcome = ensure_schedule_tick(&schedule_client, &schedule, Some(ctx.task_id()))
            .await
            .map_err(absurd_error)?;
        info!(
            schedule_id = %schedule.schedule_id,
            workflow_name = %schedule.workflow_name,
            scheduled_at = %input.scheduled_at.to_rfc3339(),
            next_run_at = %outcome.next_run_at.to_rfc3339(),
            spawned = outcome.spawned,
            cancelled = outcome.cancelled,
            "skipping stale workflow schedule tick after schedule change"
        );
        return Ok(json!({
            "schedule_id": schedule.schedule_id,
            "workflow_name": schedule.workflow_name,
            "scheduled_at": input.scheduled_at.to_rfc3339(),
            "skipped": true,
            "reason": "schedule_changed",
            "next_run_at": outcome.next_run_at.to_rfc3339(),
        }));
    }
    let fire_key = format!(
        "schedule:{}:{}",
        schedule.schedule_id,
        input.scheduled_at.to_rfc3339()
    );
    let target_client = &workflow_client;
    let workflow_spawn = target_client
        .spawn(
            WORKFLOW_TASK,
            WorkflowTaskInput {
                workflow_name: schedule.workflow_name.clone(),
                input: schedule.input.clone(),
                harness_type: default_harness,
                slack_button_feedback: None,
                caller: None,
            },
            SpawnOptions {
                idempotency_key: Some(fire_key.clone()),
                ..SpawnOptions::default()
            },
        )
        .await?;
    let next_run_at = next_schedule_time_after_tick(&schedule, input.scheduled_at, Utc::now())
        .map_err(absurd_error)?;
    spawn_schedule_tick(&schedule_client, &schedule, next_run_at)
        .await
        .map_err(absurd_error)?;
    Ok(json!({
        "schedule_id": schedule.schedule_id,
        "workflow_name": schedule.workflow_name,
        "scheduled_at": input.scheduled_at.to_rfc3339(),
        "fire_key": fire_key,
        "workflow_task_id": workflow_spawn.task_id,
        "workflow_run_id": workflow_spawn.run_id,
        "workflow_created": workflow_spawn.created,
        "next_run_at": next_run_at.to_rfc3339(),
    }))
}

const MAX_CANCELLED_TICK_REPLACEMENTS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ScheduleTickReconcileOutcome {
    spawned: bool,
    cancelled: usize,
    next_run_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ActiveScheduleTick {
    task_id: String,
    state: String,
    scheduled_at: Option<DateTime<Utc>>,
    spec_fingerprint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScheduleTickReconcilePlan {
    cancel_task_ids: Vec<String>,
    spawn_new_tick: bool,
}

fn schedule_spec_fingerprint(schedule: &RegisteredWorkflowSchedule) -> String {
    let canonical = match &schedule.kind {
        WorkflowScheduleKind::Cron { cron } => {
            let normalized = normalize_cron_expression(cron)
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_ascii_uppercase();
            format!("cron:{}:{normalized}", schedule.timezone.trim())
        }
        WorkflowScheduleKind::Interval { interval_seconds } => {
            format!("interval:{interval_seconds}")
        }
    };
    sha256_hex(&canonical)[..16].to_owned()
}

fn schedule_tick_idempotency_key(
    schedule_id: &str,
    spec_fingerprint: &str,
    scheduled_at: DateTime<Utc>,
    after_task_id: Option<&str>,
) -> String {
    let base = format!(
        "schedule-tick:{schedule_id}:{spec_fingerprint}:{}",
        scheduled_at.to_rfc3339()
    );
    match after_task_id {
        Some(task_id) => format!("{base}:after:{task_id}"),
        None => base,
    }
}

fn cron_matches_timestamp(
    schedule: &RegisteredWorkflowSchedule,
    timestamp: DateTime<Utc>,
) -> Result<bool, WorkflowRuntimeError> {
    let before = timestamp - chrono::Duration::seconds(1);
    Ok(next_schedule_time(schedule, before)? == timestamp)
}

fn is_stale_woken_schedule_tick(
    schedule: &RegisteredWorkflowSchedule,
    input: &ScheduleTickInput,
) -> Result<bool, WorkflowRuntimeError> {
    if let Some(fingerprint) = input.spec_fingerprint.as_deref() {
        return Ok(fingerprint != schedule_spec_fingerprint(schedule));
    }
    match &schedule.kind {
        WorkflowScheduleKind::Cron { .. } => {
            Ok(!cron_matches_timestamp(schedule, input.scheduled_at)?)
        }
        WorkflowScheduleKind::Interval { .. } => Ok(false),
    }
}

fn is_compatible_active_tick(
    schedule: &RegisteredWorkflowSchedule,
    expected_fingerprint: &str,
    next_run_at: DateTime<Utc>,
    now: DateTime<Utc>,
    tick: &ActiveScheduleTick,
) -> Result<bool, WorkflowRuntimeError> {
    if let Some(fingerprint) = tick.spec_fingerprint.as_deref() {
        return Ok(fingerprint == expected_fingerprint);
    }
    let Some(scheduled_at) = tick.scheduled_at else {
        return Ok(false);
    };
    match &schedule.kind {
        WorkflowScheduleKind::Cron { .. } => {
            if scheduled_at == next_run_at {
                Ok(true)
            } else if scheduled_at <= now {
                cron_matches_timestamp(schedule, scheduled_at)
            } else {
                Ok(false)
            }
        }
        WorkflowScheduleKind::Interval { interval_seconds } => {
            let max_scheduled_at = now
                + chrono::Duration::from_std(Duration::from_secs(*interval_seconds)).map_err(
                    |error| {
                        WorkflowRuntimeError::BadRequest(format!(
                            "invalid interval for schedule {:?}: {error}",
                            schedule.schedule_id
                        ))
                    },
                )?;
            Ok(scheduled_at <= max_scheduled_at)
        }
    }
}

fn plan_schedule_tick_reconciliation(
    schedule: &RegisteredWorkflowSchedule,
    active_ticks: &[ActiveScheduleTick],
    next_run_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<ScheduleTickReconcilePlan, WorkflowRuntimeError> {
    if active_ticks.iter().any(|tick| tick.state == "running") {
        return Ok(ScheduleTickReconcilePlan {
            cancel_task_ids: Vec::new(),
            spawn_new_tick: false,
        });
    }
    let expected_fingerprint = schedule_spec_fingerprint(schedule);
    let mut has_compatible = false;
    let mut cancel_task_ids = Vec::new();
    for tick in active_ticks {
        if is_compatible_active_tick(schedule, &expected_fingerprint, next_run_at, now, tick)? {
            has_compatible = true;
        } else {
            cancel_task_ids.push(tick.task_id.clone());
        }
    }
    Ok(ScheduleTickReconcilePlan {
        cancel_task_ids,
        spawn_new_tick: !has_compatible,
    })
}

async fn acquire_schedule_reconcile_lock(
    client: &Client,
    schedule_id: &str,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, WorkflowRuntimeError> {
    let mut tx = client.pool().begin().await?;
    sqlx::query(
        "select pg_advisory_xact_lock(hashtextextended('centaur:workflow-schedule:' || $1, 0))",
    )
    .bind(schedule_id)
    .execute(&mut *tx)
    .await?;
    Ok(tx)
}

async fn ensure_schedule_tick(
    client: &Client,
    schedule: &RegisteredWorkflowSchedule,
    exclude_task_id: Option<&str>,
) -> Result<ScheduleTickReconcileOutcome, WorkflowRuntimeError> {
    let lock_tx = acquire_schedule_reconcile_lock(client, &schedule.schedule_id).await?;
    let now = Utc::now();
    let scheduled_at = next_schedule_time(schedule, now)?;
    let active_ticks =
        fetch_active_schedule_ticks(client, &schedule.schedule_id, exclude_task_id).await?;
    let plan = plan_schedule_tick_reconciliation(schedule, &active_ticks, scheduled_at, now)?;
    for task_id in &plan.cancel_task_ids {
        client
            .cancel_task(task_id, Some(WORKFLOW_SCHEDULE_QUEUE))
            .await?;
    }
    if plan.spawn_new_tick {
        spawn_schedule_tick(client, schedule, scheduled_at).await?;
    }
    lock_tx.commit().await?;
    Ok(ScheduleTickReconcileOutcome {
        spawned: plan.spawn_new_tick,
        cancelled: plan.cancel_task_ids.len(),
        next_run_at: scheduled_at,
    })
}

async fn cancel_inactive_schedule_ticks(
    client: &Client,
    schedule_id: &str,
) -> Result<usize, WorkflowRuntimeError> {
    let lock_tx = acquire_schedule_reconcile_lock(client, schedule_id).await?;
    let active_ticks = fetch_active_schedule_ticks(client, schedule_id, None).await?;
    let mut cancelled = 0;
    for tick in active_ticks {
        if tick.state == "running" {
            continue;
        }
        client
            .cancel_task(&tick.task_id, Some(WORKFLOW_SCHEDULE_QUEUE))
            .await?;
        cancelled += 1;
    }
    lock_tx.commit().await?;
    Ok(cancelled)
}

async fn fetch_active_schedule_ticks(
    client: &Client,
    schedule_id: &str,
    exclude_task_id: Option<&str>,
) -> Result<Vec<ActiveScheduleTick>, WorkflowRuntimeError> {
    let (task_table, _) = absurd_queue_tables(WORKFLOW_SCHEDULE_QUEUE)?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select
            t.task_id::text as task_id,
            t.state as state,
            t.params->>'scheduled_at' as scheduled_at,
            t.params->>'spec_fingerprint' as spec_fingerprint
        from {task_table} t
        where t.task_name = $1
          and t.params->>'schedule_id' = $2
          and t.state not in {ABSURD_TERMINAL_TASK_STATES}
          and ($3::text is null or t.task_id::text <> $3)
        order by t.task_id asc
        "#,
    )))
    .bind(WORKFLOW_SCHEDULE_TASK)
    .bind(schedule_id)
    .bind(exclude_task_id)
    .fetch_all(client.pool())
    .await?;
    rows.into_iter()
        .map(|row| {
            let task_id: String = row.try_get("task_id")?;
            let state: String = row.try_get("state")?;
            let scheduled_at_raw: Option<String> = row.try_get("scheduled_at")?;
            let scheduled_at = scheduled_at_raw.as_deref().and_then(|raw| {
                DateTime::parse_from_rfc3339(raw)
                    .ok()
                    .map(|dt| dt.with_timezone(&Utc))
            });
            let spec_fingerprint: Option<String> = row.try_get("spec_fingerprint")?;
            Ok(ActiveScheduleTick {
                task_id,
                state,
                scheduled_at,
                spec_fingerprint,
            })
        })
        .collect()
}

async fn is_schedule_tick_cancelled(
    client: &Client,
    task_id: &str,
) -> Result<bool, WorkflowRuntimeError> {
    let (task_table, _) = absurd_queue_tables(WORKFLOW_SCHEDULE_QUEUE)?;
    let state: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"
        select t.state
        from {task_table} t
        where t.task_id = $1::uuid
        limit 1
        "#,
    )))
    .bind(task_id)
    .fetch_optional(client.pool())
    .await?;
    Ok(state.as_deref() == Some("cancelled"))
}

async fn spawn_schedule_tick(
    client: &Client,
    schedule: &RegisteredWorkflowSchedule,
    scheduled_at: DateTime<Utc>,
) -> Result<(), WorkflowRuntimeError> {
    let spec_fingerprint = schedule_spec_fingerprint(schedule);
    let mut after_task_id: Option<String> = None;
    for _ in 0..=MAX_CANCELLED_TICK_REPLACEMENTS {
        let idempotency_key = schedule_tick_idempotency_key(
            &schedule.schedule_id,
            &spec_fingerprint,
            scheduled_at,
            after_task_id.as_deref(),
        );
        let spawned = client
            .spawn(
                WORKFLOW_SCHEDULE_TASK,
                ScheduleTickInput {
                    schedule_id: schedule.schedule_id.clone(),
                    scheduled_at,
                    spec_fingerprint: Some(spec_fingerprint.clone()),
                },
                SpawnOptions {
                    idempotency_key: Some(idempotency_key),
                    max_attempts: Some(10),
                    retry_strategy: Some(RetryStrategy {
                        kind: RetryKind::Fixed,
                        base_seconds: Some(30.0),
                        factor: None,
                        max_seconds: None,
                    }),
                    ..SpawnOptions::default()
                },
            )
            .await?;
        if spawned.created || !is_schedule_tick_cancelled(client, &spawned.task_id).await? {
            return Ok(());
        }
        after_task_id = Some(spawned.task_id);
    }
    Err(WorkflowRuntimeError::Internal(format!(
        "exhausted cancelled schedule tick replacement keys for {:?} at {}",
        schedule.schedule_id,
        scheduled_at.to_rfc3339()
    )))
}

fn next_schedule_time_after_tick(
    schedule: &RegisteredWorkflowSchedule,
    scheduled_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, WorkflowRuntimeError> {
    match &schedule.kind {
        WorkflowScheduleKind::Interval { interval_seconds } => {
            if *interval_seconds == 0 {
                return Err(WorkflowRuntimeError::BadRequest(format!(
                    "invalid interval for schedule {:?}: interval_seconds must be > 0",
                    schedule.schedule_id
                )));
            }
            let interval = chrono::Duration::from_std(Duration::from_secs(*interval_seconds))
                .map_err(|error| {
                    WorkflowRuntimeError::BadRequest(format!(
                        "invalid interval for schedule {:?}: {error}",
                        schedule.schedule_id
                    ))
                })?;
            let mut next = scheduled_at + interval;
            if next <= now {
                let elapsed =
                    u64::try_from(now.signed_duration_since(scheduled_at).num_seconds().max(0))
                        .unwrap_or(0);
                let missed_intervals = (elapsed / *interval_seconds).saturating_add(1);
                let skipped = chrono::Duration::from_std(Duration::from_secs(
                    interval_seconds.saturating_mul(missed_intervals),
                ))
                .map_err(|error| {
                    WorkflowRuntimeError::BadRequest(format!(
                        "invalid interval for schedule {:?}: {error}",
                        schedule.schedule_id
                    ))
                })?;
                next = scheduled_at + skipped;
            }
            Ok(next)
        }
        WorkflowScheduleKind::Cron { .. } => next_schedule_time(schedule, now),
    }
}

fn next_schedule_time(
    schedule: &RegisteredWorkflowSchedule,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, WorkflowRuntimeError> {
    match &schedule.kind {
        WorkflowScheduleKind::Interval { interval_seconds } => Ok(after
            + chrono::Duration::from_std(Duration::from_secs(*interval_seconds)).map_err(
                |error| {
                    WorkflowRuntimeError::BadRequest(format!(
                        "invalid interval for schedule {:?}: {error}",
                        schedule.schedule_id
                    ))
                },
            )?),
        WorkflowScheduleKind::Cron { cron } => {
            let timezone = schedule.timezone.parse::<Tz>().map_err(|error| {
                WorkflowRuntimeError::BadRequest(format!(
                    "invalid timezone {:?} for schedule {:?}: {error}",
                    schedule.timezone, schedule.schedule_id
                ))
            })?;
            let normalized_cron = normalize_cron_expression(cron);
            let parsed = Schedule::from_str(&normalized_cron).map_err(|error| {
                WorkflowRuntimeError::BadRequest(format!(
                    "invalid cron {:?} for schedule {:?}: {error}",
                    cron, schedule.schedule_id
                ))
            })?;
            parsed
                .after(&after.with_timezone(&timezone))
                .next()
                .map(|next| next.with_timezone(&Utc))
                .ok_or_else(|| {
                    WorkflowRuntimeError::BadRequest(format!(
                        "cron {:?} for schedule {:?} produced no next run",
                        cron, schedule.schedule_id
                    ))
                })
        }
    }
}

/// Prepends a seconds field so five-field crontab-style expressions parse with the
/// `cron` crate. Note the crate's day-of-week numbering is Quartz-style (1 = Sunday,
/// 7 = Saturday; 0 rejected), NOT Unix crontab — schedules should use day names
/// (`MON-FRI`) to avoid firing on the wrong days.
fn normalize_cron_expression(expr: &str) -> String {
    let fields = expr.split_whitespace().collect::<Vec<_>>();
    if fields.len() == 5 {
        format!("0 {expr}")
    } else {
        expr.to_owned()
    }
}

fn terminal_workflow_metric(outcome: &TaskTerminalOutcome) -> Option<(&str, &str, &'static str)> {
    if outcome.task_name != WORKFLOW_TASK {
        return None;
    }
    let workflow_name = outcome
        .params
        .get("workflow_name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or("unknown");
    let status = match outcome.state {
        TaskResultState::Completed => "completed",
        TaskResultState::Failed => "failed",
        TaskResultState::Cancelled => "cancelled",
        TaskResultState::Pending | TaskResultState::Running | TaskResultState::Sleeping => {
            return None;
        }
    };
    Some((&outcome.queue_name, workflow_name, status))
}

fn record_terminal_workflow_outcome(outcome: TaskTerminalOutcome) {
    if let Some((queue_name, workflow_name, status)) = terminal_workflow_metric(&outcome) {
        centaur_telemetry::record_workflow_run(queue_name, workflow_name, status);
        if matches!(outcome.state, TaskResultState::Failed) {
            warn!(
                workflow_name,
                task_id = %outcome.task_id,
                "workflow task failed: no attempt is left"
            );
        }
    }
}

async fn run_centaur_workflow(
    mut input: WorkflowTaskInput,
    ctx: TaskContext,
    session_runtime: SessionRuntime,
    workflow_host_sandbox: WorkflowHostSandboxRuntime,
    workflow_client: Client,
    slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
) -> absurd::Result<WorkflowResult> {
    let mut cleanup_guard =
        WorkflowSandboxCleanupGuard::new(session_runtime.clone(), ctx.run_id().to_owned());
    let failure_ctx = ctx.clone();
    let workflow_name = input.workflow_name.clone();
    let feedback = input.slack_button_feedback.take();
    let feedback_bot_id = feedback
        .as_ref()
        .and_then(|feedback| feedback.bot_id().map(ToOwned::to_owned));
    let feedback_resolver = slack_bot_token_resolver.clone();
    let result = slack_button_feedback::run(
        feedback,
        &ctx.clone(),
        move |message| {
            let bot_id = feedback_bot_id.clone();
            let resolver = feedback_resolver.clone();
            async move {
                send_slack_request(
                    "chat.update",
                    message,
                    bot_id.as_deref(),
                    resolver.as_deref(),
                )
                .await
            }
        },
        |feedback| {
            input.slack_button_feedback = feedback;
            run_centaur_workflow_inner(
                input,
                ctx,
                session_runtime,
                workflow_host_sandbox,
                workflow_client,
                slack_bot_token_resolver,
            )
        },
    )
    .await;
    if let Some(reason) = workflow_cleanup_reason(&result) {
        cleanup_guard.cleanup(reason).await;
    } else {
        cleanup_guard.disarm();
    }
    // A retry runs under a new run id, so name the task with the run that
    // failed: the ids are how the two are found in the logs.
    if let Err(error) = &result
        && !matches!(error, absurd::Error::Suspend | absurd::Error::Cancelled)
    {
        warn!(
            workflow_name,
            task_id = failure_ctx.task_id(),
            run_id = failure_ctx.run_id(),
            attempt = failure_ctx.attempt(),
            %error,
            "workflow run failed"
        );
    }
    result
}

fn workflow_cleanup_reason(result: &absurd::Result<WorkflowResult>) -> Option<&'static str> {
    match result {
        Ok(_) => Some("workflow_completed"),
        Err(absurd::Error::Suspend) => None,
        Err(absurd::Error::Cancelled) => Some("workflow_cancelled"),
        Err(_) => Some("workflow_failed"),
    }
}

async fn run_centaur_workflow_inner(
    input: WorkflowTaskInput,
    ctx: TaskContext,
    session_runtime: SessionRuntime,
    workflow_host_sandbox: WorkflowHostSandboxRuntime,
    workflow_client: Client,
    slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
) -> absurd::Result<WorkflowResult> {
    let _heartbeat_guard = start_workflow_task_heartbeat(ctx.clone())
        .await
        .map_err(absurd_error)?;
    WorkflowEnablement::from_env()
        .and_then(|enablement| enablement.ensure_enabled(&input.workflow_name))
        .map_err(absurd_error)?;
    match input.workflow_name.as_str() {
        "echo" => {
            let output = ctx
                .step("echo", || async {
                    Ok(json!({
                        "echo": input.input,
                        "task_id": ctx.task_id(),
                        "run_id": ctx.run_id(),
                    }))
                })
                .await?;
            Ok(WorkflowResult {
                workflow_name: input.workflow_name,
                run_id: ctx.run_id().to_owned(),
                task_id: ctx.task_id().to_owned(),
                steps: vec!["echo".to_owned()],
                output,
            })
        }
        "sleep_echo" => {
            let sleep_ms = input
                .input
                .get("sleep_ms")
                .and_then(Value::as_u64)
                .unwrap_or(250);
            ctx.sleep_for("sleep", Duration::from_millis(sleep_ms))
                .await?;
            let output = ctx
                .step("echo_after_sleep", || async { Ok(input.input.clone()) })
                .await?;
            Ok(WorkflowResult {
                workflow_name: input.workflow_name,
                run_id: ctx.run_id().to_owned(),
                task_id: ctx.task_id().to_owned(),
                steps: vec!["sleep".to_owned(), "echo_after_sleep".to_owned()],
                output,
            })
        }
        "tool_and_slack" => {
            let slack_channel = input
                .input
                .get("slack_channel")
                .and_then(Value::as_str)
                .unwrap_or("#centaur-ai-zygis")
                .to_owned();
            let note = input
                .input
                .get("note")
                .and_then(Value::as_str)
                .unwrap_or("Absurd workflow POC")
                .to_owned();
            let tool = ctx
                .step("tool:time.now", || async { Ok(run_time_now_tool()) })
                .await?;
            let slack = ctx
                .step("slack:post_result", || {
                    let slack_channel = slack_channel.clone();
                    let client_msg_id = ctx.task_id().to_owned();
                    let note = note.clone();
                    let tool = tool.clone();
                    async move {
                        post_tool_result_to_slack(&slack_channel, &client_msg_id, &note, &tool)
                            .await
                            .map_err(absurd_error)
                    }
                })
                .await?;
            Ok(WorkflowResult {
                workflow_name: input.workflow_name,
                run_id: ctx.run_id().to_owned(),
                task_id: ctx.task_id().to_owned(),
                steps: vec!["tool:time.now".to_owned(), "slack:post_result".to_owned()],
                output: json!({
                    "tool": tool,
                    "slack": slack,
                }),
            })
        }
        _ => {
            let workflow_name = input.workflow_name.clone();
            let output = run_python_workflow_host(
                input,
                ctx.clone(),
                session_runtime,
                workflow_host_sandbox,
                workflow_client,
                slack_bot_token_resolver,
            )
            .await
            .map_err(absurd_error)?;
            Ok(WorkflowResult {
                workflow_name,
                run_id: ctx.run_id().to_owned(),
                task_id: ctx.task_id().to_owned(),
                steps: vec!["python_host".to_owned()],
                output,
            })
        }
    }
}

struct WorkflowSandboxCleanupGuard {
    session_runtime: Option<SessionRuntime>,
    workflow_run_id: String,
}

impl WorkflowSandboxCleanupGuard {
    fn new(session_runtime: SessionRuntime, workflow_run_id: String) -> Self {
        Self {
            session_runtime: Some(session_runtime),
            workflow_run_id,
        }
    }

    fn disarm(&mut self) {
        self.session_runtime = None;
    }

    async fn cleanup(&mut self, reason: &'static str) {
        let Some(session_runtime) = self.session_runtime.as_ref().cloned() else {
            return;
        };
        if let Err(error) = session_runtime
            .stop_workflow_owned_sandboxes(&self.workflow_run_id, reason)
            .await
        {
            warn!(
                workflow_run_id = %self.workflow_run_id,
                reason,
                %error,
                "failed to clean up workflow-owned sandboxes"
            );
            return;
        }
        self.session_runtime = None;
    }
}

impl Drop for WorkflowSandboxCleanupGuard {
    fn drop(&mut self) {
        let Some(session_runtime) = self.session_runtime.take() else {
            return;
        };
        let workflow_run_id = self.workflow_run_id.clone();
        tokio::spawn(async move {
            if let Err(error) = session_runtime
                .stop_workflow_owned_sandboxes(&workflow_run_id, "workflow_cancelled_or_dropped")
                .await
            {
                warn!(
                    workflow_run_id,
                    %error,
                    "failed to clean up dropped workflow-owned sandboxes"
                );
            }
        });
    }
}

async fn run_python_workflow_host(
    input: WorkflowTaskInput,
    ctx: TaskContext,
    session_runtime: SessionRuntime,
    workflow_host_sandbox: WorkflowHostSandboxRuntime,
    workflow_client: Client,
    slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
) -> Result<Value, WorkflowRuntimeError> {
    run_python_workflow_host_in_sandbox(
        input,
        ctx,
        session_runtime,
        workflow_host_sandbox,
        workflow_client,
        slack_bot_token_resolver,
    )
    .await
}

async fn start_workflow_task_heartbeat(
    ctx: TaskContext,
) -> Result<WorkflowTaskHeartbeatGuard, WorkflowRuntimeError> {
    ctx.heartbeat(Some(WORKFLOW_HOST_CLAIM_EXTENSION)).await?;
    let task = tokio::spawn(async move {
        loop {
            tokio::time::sleep(WORKFLOW_HOST_HEARTBEAT_INTERVAL).await;
            if let Err(error) = ctx.heartbeat(Some(WORKFLOW_HOST_CLAIM_EXTENSION)).await {
                warn!(%error, "failed to extend workflow task claim");
            }
        }
    });
    Ok(WorkflowTaskHeartbeatGuard { task })
}

async fn run_python_workflow_host_in_sandbox(
    input: WorkflowTaskInput,
    ctx: TaskContext,
    session_runtime: SessionRuntime,
    sandbox: WorkflowHostSandboxRuntime,
    workflow_client: Client,
    slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
) -> Result<Value, WorkflowRuntimeError> {
    let mut spec = sandbox.spec_for_workflow(&input.workflow_name)?;
    spec.env
        .retain(|entry| entry.name != "CENTAUR_JWT_SIGNING_SECRET");
    spec = spec
        .label(host_sandbox_reaper::WORKFLOW_RUN_ID_LABEL, ctx.run_id())
        // Also mask inheritance from the development-only local process backend.
        .env("CENTAUR_JWT_SIGNING_SECRET", "")
        .env("WORKFLOW_RUN_ID", ctx.run_id())
        .env("WORKFLOW_TASK_ID", ctx.task_id())
        .env("WORKFLOW_NAME", input.workflow_name.clone());
    let (sandbox_id, io) =
        start_workflow_host_sandbox(&sandbox.runtime, spec, &ctx, &input.workflow_name).await?;
    let mut stdin = io.stdin;
    let stderr_task = tokio::spawn(async move {
        let _guard = io.guard;
        let mut lines = BufReader::new(io.stderr).lines();
        let mut collected = Vec::new();
        while let Ok(Some(line)) = lines.next_line().await {
            collected.push(line);
        }
        collected.join("\n")
    });
    let result = run_python_workflow_host_protocol(
        input,
        ctx,
        session_runtime,
        workflow_client,
        slack_bot_token_resolver,
        &mut stdin,
        io.stdout,
        stderr_task,
    )
    .await;
    drop(stdin);
    if let Err(error) = sandbox.runtime.stop_sandbox(&sandbox_id).await {
        warn!(sandbox_id = %sandbox_id.as_str(), %error, "failed to stop workflow host sandbox");
    }
    result
}

/// The failed host sandbox starts of a run since its host last started.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct HostStartRetry {
    failures: u32,
    first_failed_at: DateTime<Utc>,
}

/// What a run does after its host sandbox did not start.
#[derive(Debug, PartialEq)]
enum HostStartFailure {
    /// Sleep until `wake_at`, then start the host again in the same run.
    Retry {
        retry: HostStartRetry,
        wake_at: DateTime<Utc>,
    },
    /// Fail the run: it has waited for a host for the whole retry window.
    GiveUp { retry: HostStartRetry },
}

fn host_start_retry_delay(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    HOST_START_RETRY_BASE_DELAY
        .saturating_mul(1 << doublings)
        .min(HOST_START_RETRY_MAX_DELAY)
}

fn plan_host_start_failure(
    previous: Option<HostStartRetry>,
    now: DateTime<Utc>,
) -> HostStartFailure {
    let retry = match previous {
        Some(previous) => HostStartRetry {
            failures: previous.failures.saturating_add(1),
            first_failed_at: previous.first_failed_at,
        },
        None => HostStartRetry {
            failures: 1,
            first_failed_at: now,
        },
    };
    let waited = (now - retry.first_failed_at).to_std().unwrap_or_default();
    if waited >= HOST_START_RETRY_WINDOW {
        return HostStartFailure::GiveUp { retry };
    }
    let wake_at = now + host_start_retry_delay(retry.failures);
    HostStartFailure::Retry { retry, wake_at }
}

/// Whether the same spec can start a host sandbox later: the sandbox backend
/// refused or lost this start, and the spec is not what it refused.
fn host_start_can_be_retried(error: &SessionRuntimeError) -> bool {
    match error {
        SessionRuntimeError::Sandbox(error) => !matches!(
            error,
            SandboxError::InvalidSpec(_) | SandboxError::Unsupported { .. }
        ),
        _ => false,
    }
}

async fn read_host_start_retry(ctx: &TaskContext) -> Option<HostStartRetry> {
    match ctx.begin_step::<Value>(HOST_START_RETRY_CHECKPOINT).await {
        Ok(handle) => handle
            .state
            .and_then(|state| serde_json::from_value(state).ok()),
        Err(error) => {
            warn!(
                task_id = ctx.task_id(),
                run_id = ctx.run_id(),
                %error,
                "failed to read the host start retry checkpoint"
            );
            None
        }
    }
}

async fn write_host_start_retry(
    ctx: &TaskContext,
    retry: Option<&HostStartRetry>,
) -> absurd::Result<()> {
    let handle = StepHandle::<Value> {
        name: HOST_START_RETRY_CHECKPOINT.to_owned(),
        checkpoint_name: HOST_START_RETRY_CHECKPOINT.to_owned(),
        done: false,
        state: None,
    };
    ctx.complete_step(handle, serde_json::to_value(retry)?)
        .await?;
    Ok(())
}

/// Starts the host sandbox of a run.
///
/// A start that the sandbox backend refuses or loses puts the run back to
/// sleep with a backoff, under the same run id, instead of failing it. A
/// failed run spends one of the task's attempts, so a task that wakes while
/// no sandbox can start would spend them all and end before the outage does.
/// After [`HOST_START_RETRY_WINDOW`] without a host the failure is returned
/// and the run fails as any other.
async fn start_workflow_host_sandbox(
    runtime: &SandboxRuntime,
    spec: SandboxSpec,
    ctx: &TaskContext,
    workflow_name: &str,
) -> Result<(SandboxId, SandboxIoParts), WorkflowRuntimeError> {
    let previous = read_host_start_retry(ctx).await;
    let error = match runtime.create_running_io(spec).await {
        Ok(started) => {
            if previous.is_some()
                && let Err(error) = write_host_start_retry(ctx, None).await
            {
                // A count that stays only shortens the next retry window.
                warn!(
                    workflow_name,
                    task_id = ctx.task_id(),
                    run_id = ctx.run_id(),
                    %error,
                    "failed to clear the host start retry checkpoint"
                );
            }
            return Ok(started);
        }
        Err(error) => error,
    };
    if !host_start_can_be_retried(&error) {
        return Err(error.into());
    }
    match plan_host_start_failure(previous, Utc::now()) {
        HostStartFailure::GiveUp { retry } => {
            tracing::error!(
                workflow_name,
                task_id = ctx.task_id(),
                run_id = ctx.run_id(),
                failures = retry.failures,
                first_failed_at = %retry.first_failed_at.to_rfc3339(),
                %error,
                "workflow host sandbox did not start within the retry window; failing the run"
            );
            Err(error.into())
        }
        HostStartFailure::Retry { retry, wake_at } => {
            write_host_start_retry(ctx, Some(&retry)).await?;
            ctx.defer_until(wake_at).await?;
            warn!(
                workflow_name,
                task_id = ctx.task_id(),
                run_id = ctx.run_id(),
                failures = retry.failures,
                wake_at = %wake_at.to_rfc3339(),
                %error,
                "workflow host sandbox did not start; the run sleeps and starts it again"
            );
            Err(WorkflowRuntimeError::Suspend)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_python_workflow_host_protocol<W, R>(
    input: WorkflowTaskInput,
    ctx: TaskContext,
    session_runtime: SessionRuntime,
    workflow_client: Client,
    slack_bot_token_resolver: Option<Arc<dyn SlackBotTokenResolver>>,
    stdin: &mut W,
    stdout: R,
    stderr_task: JoinHandle<String>,
) -> Result<Value, WorkflowRuntimeError>
where
    W: AsyncWrite + Unpin,
    R: AsyncRead + Send + Unpin + 'static,
{
    write_host_message(
        stdin,
        &json!({
            "type": "workflow.start",
            "run_id": ctx.run_id(),
            "task_id": ctx.task_id(),
            "workflow_name": input.workflow_name,
            "input": input.input,
            "caller": input.caller,
        }),
    )
    .await?;

    let mut lines = HostStdoutLines::spawn(stdout);
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let message: Value = serde_json::from_str(&line)?;
        match message.get("type").and_then(Value::as_str) {
            Some("workflow.result") => {
                return Ok(message.get("result").cloned().unwrap_or(Value::Null));
            }
            Some("workflow.error") | Some("host.error") => {
                return Err(python_workflow_host_structured_error(
                    "Python workflow host error",
                    &message,
                    stderr_task,
                )
                .await);
            }
            Some("ctx.log") => {
                let workflow_log = message
                    .get("message")
                    .and_then(|value| value.as_str())
                    .unwrap_or("workflow_log");
                info!(
                    workflow_log = %workflow_log,
                    fields = %message.get("fields").cloned().unwrap_or_else(|| json!({})),
                    task_id = ctx.task_id(),
                    run_id = ctx.run_id(),
                    "python workflow log"
                );
            }
            Some("ctx.metric") => {
                record_python_workflow_metric(&message);
            }
            Some(message_type) if message_type.starts_with("ctx.") => {
                let response = handle_python_context_request(
                    &message,
                    &ctx,
                    &session_runtime,
                    &input,
                    &workflow_client,
                    slack_bot_token_resolver.as_deref(),
                )
                .await?;
                write_host_message(stdin, &response).await?;
            }
            other => {
                return Err(WorkflowRuntimeError::Internal(format!(
                    "unexpected Python workflow host message type {other:?}: {message}"
                )));
            }
        }
    }

    let stderr = stderr_task.await.unwrap_or_default();
    Err(WorkflowRuntimeError::Internal(format!(
        "Python workflow host exited before workflow.result: stderr={stderr}"
    )))
}

async fn python_workflow_host_structured_error(
    prefix: &str,
    message: &Value,
    mut stderr_task: JoinHandle<String>,
) -> WorkflowRuntimeError {
    let stderr = match tokio::time::timeout(
        WORKFLOW_HOST_ERROR_STDERR_DRAIN_TIMEOUT,
        &mut stderr_task,
    )
    .await
    {
        Ok(Ok(stderr)) => stderr,
        Ok(Err(_)) => String::new(),
        Err(_) => {
            stderr_task.abort();
            let _ = stderr_task.await;
            String::new()
        }
    };

    let mut detail = format!(
        "{prefix}: {}",
        message
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
    );
    if let Some(traceback) = message
        .get("traceback")
        .and_then(Value::as_str)
        .filter(|traceback| !traceback.is_empty())
    {
        detail.push_str("\ntraceback:\n");
        detail.push_str(traceback);
    }
    if !stderr.is_empty() {
        detail.push_str("\nstderr:\n");
        detail.push_str(&stderr);
    }
    WorkflowRuntimeError::Internal(detail)
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum PythonWorkflowMetricKind {
    Counter,
    Gauge,
    Histogram,
}

#[derive(Debug, Clone, PartialEq)]
struct PythonWorkflowMetric {
    kind: PythonWorkflowMetricKind,
    name: String,
    value: f64,
    labels: Vec<(String, String)>,
}

fn record_python_workflow_metric(message: &Value) {
    let metric = match parse_python_workflow_metric(message) {
        Ok(metric) => metric,
        Err(error) => {
            warn!(%error, message = %message, "ignored invalid Python workflow metric");
            return;
        }
    };

    match metric.kind {
        PythonWorkflowMetricKind::Counter => {
            if metric.value > 0.0 && metric.value.fract() == 0.0 {
                centaur_telemetry::record_workflow_counter(
                    &metric.name,
                    &metric.labels,
                    metric.value as u64,
                );
            } else {
                warn!(
                    metric = %metric.name,
                    value = metric.value,
                    "ignored invalid Python workflow counter value"
                );
            }
        }
        PythonWorkflowMetricKind::Gauge => {
            centaur_telemetry::set_workflow_gauge(&metric.name, &metric.labels, metric.value);
        }
        PythonWorkflowMetricKind::Histogram => {
            centaur_telemetry::record_workflow_histogram(
                &metric.name,
                &metric.labels,
                metric.value,
            );
        }
    }
}

fn parse_python_workflow_metric(message: &Value) -> Result<PythonWorkflowMetric, String> {
    let kind = match message.get("kind").and_then(Value::as_str) {
        Some("counter") => PythonWorkflowMetricKind::Counter,
        Some("gauge") => PythonWorkflowMetricKind::Gauge,
        Some("histogram") => PythonWorkflowMetricKind::Histogram,
        other => return Err(format!("unsupported metric kind {other:?}")),
    };
    let name = message
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| is_valid_prometheus_name(name))
        .ok_or_else(|| "metric name missing or invalid".to_owned())?
        .to_owned();
    let value = message
        .get("value")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .ok_or_else(|| "metric value missing or invalid".to_owned())?;
    let labels = message
        .get("labels")
        .and_then(Value::as_object)
        .map(|labels| {
            labels
                .iter()
                .filter(|(key, _)| is_valid_prometheus_name(key))
                .map(|(key, value)| {
                    (
                        key.to_owned(),
                        value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    Ok(PythonWorkflowMetric {
        kind,
        name,
        value,
        labels,
    })
}

fn is_valid_prometheus_name(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) if first == '_' || first.is_ascii_alphabetic() => {}
        _ => return false,
    }
    chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

async fn handle_python_context_request(
    message: &Value,
    ctx: &TaskContext,
    session_runtime: &SessionRuntime,
    input: &WorkflowTaskInput,
    workflow_client: &Client,
    slack_bot_token_resolver: Option<&dyn SlackBotTokenResolver>,
) -> Result<Value, WorkflowRuntimeError> {
    let request_id = message
        .get("request_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let result = match message.get("type").and_then(Value::as_str) {
        Some("ctx.step.get") => {
            let step = message
                .get("step")
                .and_then(Value::as_str)
                .unwrap_or("step");
            match ctx.begin_step::<Value>(step).await {
                Ok(handle) if handle.done => Ok(json!({
                    "done": true,
                    "checkpoint_name": handle.checkpoint_name,
                    "value": handle.state.unwrap_or(Value::Null),
                })),
                Ok(handle) => Ok(json!({
                    "done": false,
                    "checkpoint_name": handle.checkpoint_name,
                })),
                Err(error) => Err(error.to_string()),
            }
        }
        Some("ctx.step.put") => {
            let checkpoint_name = message
                .get("checkpoint_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let value = message.get("value").cloned().unwrap_or(Value::Null);
            if checkpoint_name.is_empty() {
                Err("ctx.step.put missing checkpoint_name".to_owned())
            } else {
                let handle = StepHandle::<Value> {
                    name: checkpoint_name.clone(),
                    checkpoint_name,
                    done: false,
                    state: None,
                };
                match ctx.complete_step(handle, value).await {
                    Ok(value) => Ok(value),
                    Err(error) => Err(error.to_string()),
                }
            }
        }
        Some("ctx.sleep") => {
            let step = message
                .get("step")
                .and_then(Value::as_str)
                .unwrap_or("sleep");
            match parse_python_duration_seconds(message) {
                Ok(duration) => match ctx.sleep_for(step, duration).await {
                    Ok(()) => Ok(json!({"slept": true})),
                    Err(absurd::Error::Suspend) => return Err(WorkflowRuntimeError::Suspend),
                    Err(error) => Err(error.to_string()),
                },
                Err(error) => Err(error),
            }
        }
        Some("ctx.sleep_until") => {
            let step = message
                .get("step")
                .and_then(Value::as_str)
                .unwrap_or("sleep_until");
            match parse_python_wake_at(message) {
                Ok(wake_at) => match ctx.sleep_until(step, wake_at).await {
                    Ok(()) => Ok(json!({"slept": true})),
                    Err(absurd::Error::Suspend) => return Err(WorkflowRuntimeError::Suspend),
                    Err(error) => Err(error.to_string()),
                },
                Err(error) => Err(error),
            }
        }
        Some("ctx.event.wait") => {
            let step = required_python_string(message, "step", "ctx.event.wait")?;
            let event_type = required_python_string(message, "event_type", "ctx.event.wait")?;
            let correlation_id =
                required_python_string(message, "correlation_id", "ctx.event.wait")?;
            let timeout = parse_optional_python_duration_seconds(message, "timeout_seconds")?;
            let event_name = python_workflow_event_name(event_type, correlation_id);
            match ctx
                .await_event::<Value>(
                    &event_name,
                    AwaitEventOptions {
                        step_name: Some(step.to_owned()),
                        timeout,
                    },
                )
                .await
            {
                Ok(value) => Ok(value),
                Err(absurd::Error::Suspend) => return Err(WorkflowRuntimeError::Suspend),
                Err(error) => Err(error.to_string()),
            }
        }
        Some("ctx.agent_turn") => {
            let args = message.get("args").cloned().unwrap_or_else(|| json!({}));
            let call = PythonCallId::from_request(message, &request_id);
            match run_python_agent_turn(session_runtime.clone(), ctx, input, args, &call, None)
                .await
            {
                Ok(value) => Ok(value),
                Err(error) => Err(error.to_string()),
            }
        }
        Some("ctx.run_agents") => {
            let call = PythonCallId::from_request(message, &request_id);
            match run_python_agent_batch(session_runtime.clone(), ctx, input, message, &call).await
            {
                Ok(value) => Ok(value),
                Err(error) => Err(error.to_string()),
            }
        }
        Some("ctx.workflow.start") => {
            match start_python_child_workflow(message, input, workflow_client).await {
                Ok(value) => Ok(value),
                Err(error) => Err(error.to_string()),
            }
        }
        Some("ctx.call_tool") => match call_python_workflow_tool(message).await {
            Ok(value) => Ok(value),
            Err(error) => Err(error.to_string()),
        },
        Some("ctx.update_slack") => {
            update_python_slack_message(
                message,
                input.slack_button_feedback.as_ref(),
                ctx,
                slack_bot_token_resolver,
            )
            .await
        }
        Some("ctx.post_to_slack") => {
            let call = PythonCallId::from_request(message, &request_id);
            match post_python_slack_message(message, ctx, &call, slack_bot_token_resolver).await {
                Ok(value) => Ok(value),
                Err(error) => Err(error.to_string()),
            }
        }
        other => Err(format!("unsupported context request type {other:?}")),
    };
    Ok(match result {
        Ok(value) => json!({
            "type": "ctx.response",
            "request_id": request_id,
            "ok": true,
            "value": value,
        }),
        Err(error) => json!({
            "type": "ctx.response",
            "request_id": request_id,
            "ok": false,
            "error": error,
        }),
    })
}

async fn start_python_child_workflow(
    message: &Value,
    parent: &WorkflowTaskInput,
    workflow_client: &Client,
) -> Result<Value, WorkflowRuntimeError> {
    let workflow_name = message
        .get("workflow_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest(
                "ctx.workflow.start requires a non-empty workflow_name".to_owned(),
            )
        })?;
    WorkflowEnablement::from_env()?.ensure_enabled(workflow_name)?;
    let child_input = message.get("input").cloned().unwrap_or_else(|| json!({}));
    if !child_input.is_object() {
        return Err(WorkflowRuntimeError::BadRequest(
            "ctx.workflow.start input must be an object".to_owned(),
        ));
    }
    let idempotency_key = message
        .get("idempotency_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(ToOwned::to_owned);
    let target_client = &workflow_client;
    let spawn = target_client
        .spawn(
            WORKFLOW_TASK,
            WorkflowTaskInput {
                workflow_name: workflow_name.to_owned(),
                input: child_input,
                harness_type: parent.harness_type.clone(),
                slack_button_feedback: None,
                caller: None,
            },
            SpawnOptions {
                idempotency_key,
                ..SpawnOptions::default()
            },
        )
        .await?;
    Ok(json!({
        "workflow_name": workflow_name,
        "task_id": spawn.task_id,
        "run_id": spawn.run_id,
        "created": spawn.created,
    }))
}

fn parse_python_duration_seconds(message: &Value) -> Result<Duration, String> {
    let seconds = message
        .get("duration_seconds")
        .and_then(Value::as_f64)
        .ok_or_else(|| "ctx.sleep missing numeric duration_seconds".to_owned())?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err("ctx.sleep duration_seconds must be a finite non-negative number".to_owned());
    }
    Ok(Duration::from_secs_f64(seconds))
}

fn required_python_string<'a>(
    message: &'a Value,
    field: &str,
    request_type: &str,
) -> Result<&'a str, WorkflowRuntimeError> {
    message
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest(format!("{request_type} requires a non-empty {field}"))
        })
}

fn parse_optional_python_duration_seconds(
    message: &Value,
    field: &str,
) -> Result<Option<Duration>, WorkflowRuntimeError> {
    let Some(value) = message.get(field) else {
        return Ok(None);
    };
    let seconds = value.as_f64().ok_or_else(|| {
        WorkflowRuntimeError::BadRequest(format!("ctx.event.wait {field} must be numeric"))
    })?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "ctx.event.wait {field} must be a finite non-negative number"
        )));
    }
    Ok(Some(Duration::from_secs_f64(seconds)))
}

fn parse_python_wake_at(message: &Value) -> Result<DateTime<Utc>, String> {
    let raw = message
        .get("wake_at")
        .and_then(Value::as_str)
        .ok_or_else(|| "ctx.sleep_until missing wake_at".to_owned())?;
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|error| format!("ctx.sleep_until invalid wake_at: {error}"))
}

/// Identifies the context call that asked for a keyed effect: an agent turn,
/// an agent batch, or a Slack post.
///
/// The effect's ids derive from `key`, so `key` must be the same when a replay
/// makes the call again and different for every other call of the task. The
/// host's request number is neither. It restarts at 1 on every pass of a task,
/// and a replay does not repeat the requests of a checkpointed step, so after
/// a durable sleep a new call can get the number an earlier call had. The
/// session runtime would then answer a new turn with the earlier turn's
/// execution, and no turn would run.
///
/// The host therefore names these calls with a `call_key`: the checkpoint of
/// the enclosing step, or the task for a call outside any step, and the call's
/// position there. It leaves a call unnamed only where the request number is
/// itself stable, which is until the handler starts its first step. A host
/// that predates `call_key` names no call. An unnamed call is keyed by its
/// request number, as every call was before.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PythonCallId {
    /// The host's request number for the call, kept for metadata.
    request_id: String,
    key: String,
    /// Whether the host named the call.
    named: bool,
}

impl PythonCallId {
    fn from_request(message: &Value, request_id: &str) -> Self {
        let call_key = message
            .get("call_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|call_key| !call_key.is_empty());
        let (key, named) = match call_key {
            Some(call_key) if call_key.len() <= MAX_PYTHON_CALL_KEY_BYTES => {
                (call_key.to_owned(), true)
            }
            Some(call_key) => (format!("sha256:{}", sha256_hex(call_key)), true),
            None => (request_id.to_owned(), false),
        };
        Self {
            request_id: request_id.to_owned(),
            key,
            named,
        }
    }

    /// The id of the agent at `index` of a batch call.
    fn batch_item(&self, index: usize) -> Self {
        Self {
            request_id: format!("{}:{index}", self.request_id),
            key: format!("{}:{index}", self.key),
            named: self.named,
        }
    }

    /// The call's part of a workflow-owned thread key. A host call key holds a
    /// step name, which is free text, so it goes in as a digest.
    fn thread_key_segment(&self) -> String {
        if self.named {
            sha256_hex(&self.key)[..16].to_owned()
        } else {
            self.key.clone()
        }
    }
}

fn sha256_hex(value: &str) -> String {
    Sha256::digest(value.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The message id and the execution idempotency key of a workflow agent turn:
/// the caller's own where the turn carries them, else derived from the call.
fn agent_turn_ids(args: &Value, task_id: &str, call: &PythonCallId) -> (String, String) {
    let client_message_id = args
        .get("message_id")
        .or_else(|| args.get("client_message_id"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("absurd-workflow:{task_id}:{}:user", call.key));
    let execution_idempotency_key = args
        .get("idempotency_key")
        .or_else(|| args.get("execution_idempotency_key"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("absurd-workflow-agent-turn:{client_message_id}"));
    (client_message_id, execution_idempotency_key)
}

async fn run_python_agent_turn(
    session_runtime: SessionRuntime,
    ctx: &TaskContext,
    input: &WorkflowTaskInput,
    args: Value,
    call: &PythonCallId,
    default_thread_key: Option<String>,
) -> Result<Value, WorkflowRuntimeError> {
    let text = args
        .get("text")
        .or_else(|| args.get("prompt"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let parts = args
        .get("content")
        .or_else(|| args.get("parts"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| {
            if text.trim().is_empty() {
                Vec::new()
            } else {
                vec![json!({"type": "text", "text": text})]
            }
        });
    if parts.is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(
            "ctx.agent_turn requires text, prompt, content, or parts".to_owned(),
        ));
    }
    let explicit_thread_key = args
        .get("thread_key")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let workflow_owned_thread = explicit_thread_key.is_none();
    let thread_key = explicit_thread_key.unwrap_or_else(|| {
        default_thread_key.unwrap_or_else(|| {
            format!(
                "wf:{}:agent:{}",
                ctx.task_id().replace('-', ""),
                input.workflow_name
            )
        })
    });
    let harness = match parse_agent_harness(&args)? {
        Some(harness) => HarnessSelection::Explicit(harness),
        None => HarnessSelection::Default(input.harness_type.clone()),
    };
    let persona_id = args
        .get("persona_id")
        .or_else(|| args.get("persona"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let principal_foreign_id = parse_agent_principal(&args)?;
    let (client_message_id, execution_idempotency_key) = agent_turn_ids(&args, ctx.task_id(), call);
    let mut session_metadata = agent_metadata(&args, ctx, input, "session");
    if let Some(persona) = args.get("persona").and_then(Value::as_str) {
        object_insert(&mut session_metadata, "persona", json!(persona));
    }
    if let Some(engine) = args.get("engine").and_then(Value::as_str) {
        object_insert(&mut session_metadata, "engine", json!(engine));
    }
    let mut message_metadata = agent_metadata(&args, ctx, input, "message");
    object_insert(
        &mut message_metadata,
        "workflow_agent_request_id",
        json!(call.request_id),
    );
    if call.named {
        object_insert(
            &mut message_metadata,
            "workflow_agent_call_key",
            json!(call.key),
        );
    }
    let mut execution_metadata = agent_metadata(&args, ctx, input, "execution");
    if let Some(delivery) = args.get("delivery") {
        object_insert(&mut execution_metadata, "delivery", delivery.clone());
    }
    if let Some(engine) = args.get("engine").and_then(Value::as_str) {
        object_insert(&mut execution_metadata, "engine", json!(engine));
    }
    if let Some(principal) = principal_foreign_id.as_deref() {
        object_insert(
            &mut execution_metadata,
            "principal_foreign_id",
            json!(principal),
        );
    }
    let idle_timeout_ms = args
        .get("idle_timeout_ms")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_AGENT_IDLE_TIMEOUT_MS);
    let max_duration_ms = args
        .get("max_duration_ms")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_AGENT_MAX_DURATION_MS);
    // Optional per-turn harness knobs, mirroring the slackbot's `--model` /
    // `--bedrock` / `-rsn` flags. `reasoning` accepts `reasoning_effort` and
    // `effort` aliases so Python callers can use whichever reads best.
    let model = first_str_arg(&args, &["model"]);
    let provider = first_str_arg(&args, &["provider"]);
    let reasoning = first_str_arg(&args, &["reasoning", "reasoning_effort", "effort"]);
    // Record the model on the execution like the slackbot does, so Console
    // readers can show what a workflow-dispatched turn ran on.
    if let Some(model) = model.as_deref() {
        object_insert(&mut execution_metadata, "model", json!(model));
    }
    let result = run_agent_session_turn(
        session_runtime,
        AgentTurnRequest {
            thread_key,
            harness,
            persona_id,
            principal_foreign_id,
            parts,
            client_message_id,
            session_metadata,
            message_metadata,
            execution_metadata,
            execution_idempotency_key,
            workflow_owned_thread,
            idle_timeout_ms,
            max_duration_ms,
            model,
            provider,
            reasoning,
        },
    )
    .await?;
    serde_json::to_value(result).map_err(WorkflowRuntimeError::from)
}

#[derive(Debug, Clone, PartialEq)]
struct PythonAgentBatchItem {
    index: usize,
    name: String,
    args: Value,
}

fn parse_python_agent_batch(
    message: &Value,
    request_id: &str,
) -> Result<(Vec<PythonAgentBatchItem>, usize), WorkflowRuntimeError> {
    let raw_agents = message
        .get("agents")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest("ctx.run_agents requires an agents array".to_owned())
        })?;
    if raw_agents.is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(
            "ctx.run_agents requires at least one agent".to_owned(),
        ));
    }
    if raw_agents.len() > MAX_AGENT_BATCH_SIZE {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "ctx.run_agents supports at most {MAX_AGENT_BATCH_SIZE} agents"
        )));
    }

    let max_concurrency = match message.get("max_concurrency") {
        Some(value) => value.as_u64().ok_or_else(|| {
            WorkflowRuntimeError::BadRequest(
                "ctx.run_agents max_concurrency must be an integer".to_owned(),
            )
        })? as usize,
        None => DEFAULT_AGENT_BATCH_CONCURRENCY,
    };
    if !(1..=MAX_AGENT_BATCH_CONCURRENCY).contains(&max_concurrency) {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "ctx.run_agents max_concurrency must be between 1 and {MAX_AGENT_BATCH_CONCURRENCY}"
        )));
    }

    let reserved_fields = [
        "thread_key",
        "message_id",
        "client_message_id",
        "idempotency_key",
        "execution_idempotency_key",
    ];
    let mut names = BTreeSet::new();
    let mut agents = Vec::with_capacity(raw_agents.len());
    for (index, raw_agent) in raw_agents.iter().enumerate() {
        let mut args = raw_agent.as_object().cloned().ok_or_else(|| {
            WorkflowRuntimeError::BadRequest(format!(
                "ctx.run_agents agent at index {index} must be an object"
            ))
        })?;
        let name = args
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                WorkflowRuntimeError::BadRequest(format!(
                    "ctx.run_agents agent at index {index} requires a non-empty name"
                ))
            })?
            .to_owned();
        if name.len() > MAX_AGENT_BATCH_NAME_BYTES {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "ctx.run_agents agent name at index {index} must be at most {MAX_AGENT_BATCH_NAME_BYTES} bytes"
            )));
        }
        if !names.insert(name.clone()) {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "ctx.run_agents agent names must be unique; duplicate {name:?}"
            )));
        }
        if let Some(field) = reserved_fields
            .iter()
            .find(|field| args.contains_key(**field))
        {
            return Err(WorkflowRuntimeError::BadRequest(format!(
                "ctx.run_agents agent {name:?} cannot set reserved field {field:?}"
            )));
        }

        let metadata = args
            .entry("metadata".to_owned())
            .or_insert_with(|| json!({}));
        if !metadata.is_object() {
            *metadata = json!({});
        }
        object_insert(metadata, "workflow_agent_batch_name", json!(name));
        object_insert(metadata, "workflow_agent_batch_index", json!(index));
        object_insert(
            metadata,
            "workflow_agent_batch_request_id",
            json!(request_id),
        );

        agents.push(PythonAgentBatchItem {
            index,
            name,
            args: Value::Object(args),
        });
    }
    Ok((agents, max_concurrency))
}

async fn run_bounded_ordered<T, R, F, Fut>(
    items: Vec<T>,
    max_concurrency: usize,
    mut run: F,
) -> Vec<R>
where
    F: FnMut(T) -> Fut,
    Fut: Future<Output = R>,
{
    let item_count = items.len();
    let futures = items
        .into_iter()
        .enumerate()
        .map(|(index, item)| {
            let future = run(item);
            async move { (index, future.await) }
        })
        .collect::<Vec<_>>();
    let completed = stream::iter(futures)
        .buffer_unordered(max_concurrency)
        .collect::<Vec<_>>()
        .await;
    let mut ordered = (0..item_count).map(|_| None).collect::<Vec<_>>();
    for (index, result) in completed {
        ordered[index] = Some(result);
    }
    ordered
        .into_iter()
        .map(|result| result.expect("every bounded batch future must produce one result"))
        .collect()
}

/// The workflow-owned thread of one agent of a batch call. `task_id` is the
/// task id without its dashes.
fn agent_batch_thread_key(
    task_id: &str,
    call: &PythonCallId,
    agent: &PythonAgentBatchItem,
) -> String {
    format!(
        "wf:{task_id}:agent-batch:{}:{}:{}",
        call.thread_key_segment(),
        agent.index,
        slugify(&agent.name),
    )
}

async fn run_python_agent_batch(
    session_runtime: SessionRuntime,
    ctx: &TaskContext,
    input: &WorkflowTaskInput,
    message: &Value,
    call: &PythonCallId,
) -> Result<Value, WorkflowRuntimeError> {
    let (agents, max_concurrency) = parse_python_agent_batch(message, &call.request_id)?;
    let task_id = ctx.task_id().replace('-', "");
    let outcomes = run_bounded_ordered(agents, max_concurrency, |agent| {
        let session_runtime = session_runtime.clone();
        let default_thread_key = agent_batch_thread_key(&task_id, call, &agent);
        let agent_call = call.batch_item(agent.index);
        async move {
            let result = run_python_agent_turn(
                session_runtime,
                ctx,
                input,
                agent.args.clone(),
                &agent_call,
                Some(default_thread_key),
            )
            .await;
            (agent, result)
        }
    })
    .await;

    let mut succeeded = 0;
    let mut failed = 0;
    let results = outcomes
        .into_iter()
        .map(|(agent, result)| match result {
            Ok(result) => {
                succeeded += 1;
                json!({
                    "index": agent.index,
                    "name": agent.name,
                    "ok": true,
                    "result": result,
                })
            }
            Err(error) => {
                failed += 1;
                json!({
                    "index": agent.index,
                    "name": agent.name,
                    "ok": false,
                    "error": error.to_string(),
                })
            }
        })
        .collect::<Vec<_>>();

    Ok(json!({
        "results": results,
        "succeeded": succeeded,
        "failed": failed,
    }))
}

/// Returns the first arg key that holds a non-empty (trimmed) string, owned.
fn first_str_arg(args: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .filter_map(|key| args.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .find(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_agent_principal(args: &Value) -> Result<Option<String>, WorkflowRuntimeError> {
    let Some(value) = args
        .get("principal")
        .or_else(|| args.get("principal_foreign_id"))
    else {
        return Ok(None);
    };
    let foreign_id = value.as_str().map(str::trim).ok_or_else(|| {
        WorkflowRuntimeError::BadRequest(
            "ctx.agent_turn principal must be a non-empty foreign ID".to_owned(),
        )
    })?;
    if foreign_id.is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(
            "ctx.agent_turn principal must be a non-empty foreign ID".to_owned(),
        ));
    }
    Ok(Some(foreign_id.to_owned()))
}

fn parse_agent_harness(args: &Value) -> Result<Option<HarnessType>, WorkflowRuntimeError> {
    let Some(raw) = args
        .get("harness_type")
        .or_else(|| args.get("harness"))
        .and_then(Value::as_str)
    else {
        return Ok(None);
    };
    HarnessType::from_str(raw).map(Some).map_err(|_| {
        WorkflowRuntimeError::BadRequest(format!("unsupported ctx.agent_turn harness {raw:?}"))
    })
}

fn agent_metadata(
    args: &Value,
    ctx: &TaskContext,
    input: &WorkflowTaskInput,
    phase: &str,
) -> Value {
    let mut metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
    if !metadata.is_object() {
        metadata = json!({});
    }
    object_insert(&mut metadata, "source", json!("absurd_workflow"));
    object_insert(&mut metadata, "workflow_name", json!(input.workflow_name));
    object_insert(&mut metadata, "workflow_task_id", json!(ctx.task_id()));
    object_insert(&mut metadata, "workflow_run_id", json!(ctx.run_id()));
    object_insert(&mut metadata, "workflow_context_phase", json!(phase));
    metadata
}

fn object_insert(value: &mut Value, key: &str, item: Value) {
    if let Value::Object(object) = value {
        object.insert(key.to_owned(), item);
    }
}

fn set_execution_persona_metadata(metadata: &mut Value, persona_id: Option<&str>) {
    let Value::Object(object) = metadata else {
        return;
    };
    match persona_id {
        Some(persona_id) => {
            object.insert("persona".to_owned(), json!(persona_id));
        }
        None => {
            object.remove("persona");
        }
    }
}

/// Python workflow host stdout, read on a dedicated task.
///
/// The protocol loop handles one host message at a time and does not read
/// stdout while it writes a response, but the host keeps writing (its
/// notifications follow a request immediately). A transport that serves both
/// directions from one loop through bounded buffers, as a Kubernetes attach
/// stream does, then blocks on the backed-up stdout and stops delivering the
/// response the host is waiting for. Draining stdout independently, without
/// backpressure, breaks that cycle.
struct HostStdoutLines {
    lines: mpsc::UnboundedReceiver<std::io::Result<String>>,
    reader: JoinHandle<()>,
}

impl HostStdoutLines {
    fn spawn<R>(stdout: R) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
    {
        let (tx, lines) = mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            let mut stdout = BufReader::new(stdout).lines();
            loop {
                match stdout.next_line().await {
                    Ok(Some(line)) => {
                        if tx.send(Ok(line)).is_err() {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                }
            }
        });
        Self { lines, reader }
    }

    async fn next_line(&mut self) -> std::io::Result<Option<String>> {
        self.lines.recv().await.transpose()
    }
}

impl Drop for HostStdoutLines {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

async fn write_host_message<W>(stdin: &mut W, message: &Value) -> Result<(), WorkflowRuntimeError>
where
    W: AsyncWrite + Unpin,
{
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    stdin.write_all(&line).await?;
    stdin.flush().await?;
    Ok(())
}

fn run_time_now_tool() -> ToolResult {
    let now = chrono::Utc::now();
    ToolResult {
        tool: "time".to_owned(),
        method: "now".to_owned(),
        output: json!({
            "utc": now.to_rfc3339(),
            "unix_ms": now.timestamp_millis(),
            "source": "centaur-workflows-poc",
        }),
    }
}

/// Shared by `ctx.call_tool` and Slack calls, so they reuse pooled connections
/// instead of opening one per request.
fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(reqwest::Client::new)
}

async fn call_python_workflow_tool(message: &Value) -> Result<Value, WorkflowRuntimeError> {
    let tool = message
        .get("tool")
        .and_then(Value::as_str)
        .ok_or_else(|| WorkflowRuntimeError::BadRequest("ctx.call_tool requires tool".to_owned()))?
        .trim();
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest("ctx.call_tool requires method".to_owned())
        })?
        .trim();
    if tool.is_empty() || method.is_empty() {
        return Err(WorkflowRuntimeError::BadRequest(
            "ctx.call_tool requires non-empty tool and method".to_owned(),
        ));
    }
    if tool == "time" && matches!(method, "now" | "time_now") {
        return serde_json::to_value(run_time_now_tool()).map_err(WorkflowRuntimeError::from);
    }

    let base_url = env::var(WORKFLOW_TOOL_API_URL_ENV).map_err(|_| {
        WorkflowRuntimeError::BadRequest(format!(
            "{WORKFLOW_TOOL_API_URL_ENV} must be set for ctx.call_tool({tool}.{method})"
        ))
    })?;
    let base_url = base_url.trim_end_matches('/');
    let url = format!("{base_url}/tools/{tool}/{method}");
    let args = message.get("args").cloned().unwrap_or_else(|| json!({}));
    let request = http_client().post(&url).json(&args);
    let response = request.send().await?;
    let status = response.status();
    let body: Value = response.json().await.unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        return Err(WorkflowRuntimeError::BadRequest(format!(
            "ctx.call_tool({tool}.{method}) failed with status {status}: {body}"
        )));
    }
    Ok(body)
}

async fn post_tool_result_to_slack(
    channel: &str,
    client_msg_id: &str,
    note: &str,
    tool: &ToolResult,
) -> Result<SlackPostResult, WorkflowRuntimeError> {
    let text = format!(
        "{note}\nworkflow=tool_and_slack\ntool={}.{}\nresult={}",
        tool.tool,
        tool.method,
        serde_json::to_string(&tool.output)?,
    );
    let response = send_slack_request(
        "chat.postMessage",
        json!({
            "channel": channel,
            "text": text,
            "client_msg_id": client_msg_id,
            "unfurl_links": false,
            "unfurl_media": false,
        }),
        None,
        None,
    )
    .await?;
    Ok(slack_post_result_from_response(channel, response))
}

fn parse_optional_bot_id(
    value: Option<&Value>,
    context: &str,
) -> Result<Option<String>, WorkflowRuntimeError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(WorkflowRuntimeError::BadRequest(format!(
                    "{context} bot_id must be a non-empty string"
                )));
            }
            Ok(Some(trimmed.to_owned()))
        }
        Some(_) => Err(WorkflowRuntimeError::BadRequest(format!(
            "{context} bot_id must be a string"
        ))),
    }
}

fn extract_update_slack_payload_and_bot_id(
    message: &Value,
) -> Result<(Value, Option<String>), WorkflowRuntimeError> {
    let mut payload = message["message"].clone();
    let payload_bot_id = payload
        .as_object_mut()
        .and_then(|object| object.remove("bot_id"));
    let bot_id_value = match message.get("bot_id") {
        Some(value) if !value.is_null() => Some(value),
        _ => payload_bot_id.as_ref(),
    };
    let bot_id = parse_optional_bot_id(bot_id_value, "ctx.update_slack")?;
    Ok((payload, bot_id))
}

async fn update_python_slack_message(
    message: &Value,
    feedback: Option<&slack_button_feedback::ButtonFeedback>,
    ctx: &TaskContext,
    slack_bot_token_resolver: Option<&dyn SlackBotTokenResolver>,
) -> Result<Value, String> {
    let (payload, explicit_bot_id) =
        extract_update_slack_payload_and_bot_id(message).map_err(|error| error.to_string())?;
    let effective_bot_id = explicit_bot_id.as_deref().or_else(|| {
        feedback
            .filter(|fb| fb.matches_message(&payload))
            .and_then(|fb| fb.bot_id())
    });
    slack_button_feedback::update(
        feedback,
        ctx,
        &payload,
        send_slack_request(
            "chat.update",
            payload.clone(),
            effective_bot_id,
            slack_bot_token_resolver,
        ),
    )
    .await
}

async fn post_python_slack_message(
    message: &Value,
    ctx: &TaskContext,
    call: &PythonCallId,
    slack_bot_token_resolver: Option<&dyn SlackBotTokenResolver>,
) -> Result<Value, WorkflowRuntimeError> {
    let channel = message
        .get("channel")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkflowRuntimeError::BadRequest("ctx.post_to_slack requires channel".to_owned())
        })?;
    let text = message.get("text").and_then(Value::as_str).ok_or_else(|| {
        WorkflowRuntimeError::BadRequest("ctx.post_to_slack requires text".to_owned())
    })?;
    let args = message.get("args").cloned().unwrap_or_else(|| json!({}));
    let bot_id_value = match args.get("bot_id") {
        Some(value) if !value.is_null() => Some(value),
        _ => message.get("bot_id"),
    };
    let bot_id = parse_optional_bot_id(bot_id_value, "ctx.post_to_slack")?;
    let client_msg_id = python_slack_client_msg_id(&args, ctx.task_id(), call);

    let mut payload = python_slack_message_payload(channel, text, &client_msg_id, &args);
    let secret = env::var("CENTAUR_JWT_SIGNING_SECRET").unwrap_or_default();
    slack_buttons::sign_message_for_bot(&mut payload, secret.trim().as_bytes(), bot_id.as_deref())?;
    let response = send_slack_request(
        "chat.postMessage",
        payload,
        bot_id.as_deref(),
        slack_bot_token_resolver,
    )
    .await?;
    serde_json::to_value(slack_post_result_from_response(channel, response))
        .map_err(WorkflowRuntimeError::from)
}

/// The `client_msg_id` of a workflow Slack post: the caller's own where the
/// post carries one, else derived from the call.
fn python_slack_client_msg_id(args: &Value, task_id: &str, call: &PythonCallId) -> String {
    args.get("client_msg_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("{task_id}:slack:{}", call.key))
}

fn python_slack_message_payload(
    channel: &str,
    text: &str,
    client_msg_id: &str,
    args: &Value,
) -> Value {
    let mut payload = json!({
        "channel": channel,
        "text": text,
        "client_msg_id": client_msg_id,
        "unfurl_links": args
            .get("unfurl_links")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "unfurl_media": args
            .get("unfurl_media")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    });
    if let Some(thread_ts) = args.get("thread_ts").and_then(Value::as_str) {
        payload["thread_ts"] = json!(thread_ts);
    }
    if let Some(reply_broadcast) = args.get("reply_broadcast").and_then(Value::as_bool) {
        payload["reply_broadcast"] = json!(reply_broadcast);
    }
    if let Some(mrkdwn) = args.get("mrkdwn").and_then(Value::as_bool) {
        payload["mrkdwn"] = json!(mrkdwn);
    }
    if let Some(blocks) = args.get("blocks") {
        payload["blocks"] = blocks.clone();
    }
    if let Some(username) = args.get("username").and_then(Value::as_str) {
        payload["username"] = json!(username);
    }
    if let Some(icon_emoji) = args.get("icon_emoji").and_then(Value::as_str) {
        payload["icon_emoji"] = json!(icon_emoji);
    }
    if let Some(no_attribution) = args.get("no_attribution").and_then(Value::as_bool) {
        payload["no_attribution"] = json!(no_attribution);
    }
    payload
}

async fn resolve_slack_token(
    bot_id: Option<&str>,
    slack_bot_token_resolver: Option<&dyn SlackBotTokenResolver>,
) -> Result<String, WorkflowRuntimeError> {
    if let Some(bot_id) = bot_id {
        let resolver = slack_bot_token_resolver.ok_or_else(|| {
            WorkflowRuntimeError::BadRequest("Slack bot_id lookup is not configured".into())
        })?;
        return resolver.resolve_bot_token(bot_id).await;
    }
    env::var("SLACK_BOT_TOKEN")
        .or_else(|_| env::var("SLACK_BOT_TOKEN_OVERRIDE"))
        .map_err(|_| {
            WorkflowRuntimeError::BadRequest(
                "SLACK_BOT_TOKEN or SLACK_BOT_TOKEN_OVERRIDE must be set".into(),
            )
        })
}

async fn send_slack_request(
    method: &'static str,
    payload: Value,
    bot_id: Option<&str>,
    slack_bot_token_resolver: Option<&dyn SlackBotTokenResolver>,
) -> Result<Value, WorkflowRuntimeError> {
    let token = resolve_slack_token(bot_id, slack_bot_token_resolver).await?;
    let base = env::var("SLACK_API_URL").unwrap_or_else(|_| "https://slack.com/api/".into());
    let response: Value = http_client()
        .post(format!("{}/{method}", base.trim_end_matches('/')))
        .timeout(Duration::from_secs(15))
        .bearer_auth(token)
        .json(&payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if response.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(WorkflowRuntimeError::Upstream(format!(
            "Slack {method} failed: {}",
            response["error"].as_str().unwrap_or("unknown_error")
        )));
    }
    Ok(response)
}

fn slack_post_result_from_response(channel: &str, response: Value) -> SlackPostResult {
    SlackPostResult {
        channel: response
            .get("channel")
            .and_then(Value::as_str)
            .unwrap_or(channel)
            .to_owned(),
        ts: response
            .get("ts")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    }
}

struct AgentTurnRequest {
    thread_key: String,
    harness: HarnessSelection,
    persona_id: Option<String>,
    principal_foreign_id: Option<String>,
    parts: Vec<Value>,
    client_message_id: String,
    session_metadata: Value,
    message_metadata: Value,
    execution_metadata: Value,
    execution_idempotency_key: String,
    workflow_owned_thread: bool,
    idle_timeout_ms: u64,
    max_duration_ms: u64,
    // Optional per-turn model / provider / reasoning-effort overrides. When set
    // they ride the execute input line exactly like the slackbot's per-turn
    // `--model` / `--bedrock` / `-rsn` flags do (see slackbotv2's
    // `toCodexInputLineWithStaged`), so the harness applies them to this turn;
    // when `None` the deployment/baked harness default stands. `provider` and
    // `reasoning` only affect the codex harness (claude/amp ignore them).
    model: Option<String>,
    provider: Option<String>,
    reasoning: Option<String>,
}

/// Builds the single `type: "user"` execute input line for a workflow agent
/// turn, mirroring the blocks-protocol shape the harness parses
/// (`BlocksLine` in `harness-server`): optional top-level `model` / `provider`
/// / `reasoning` keys, then the `message.content` parts. api-rs enriches the
/// line with session/trace context before forwarding, so those keys are omitted
/// here.
fn agent_turn_input_line(
    parts: &[Value],
    model: Option<&str>,
    provider: Option<&str>,
    reasoning: Option<&str>,
) -> Result<String, serde_json::Error> {
    let mut line = serde_json::Map::new();
    line.insert("type".to_owned(), json!("user"));
    if let Some(model) = model {
        line.insert("model".to_owned(), json!(model));
    }
    if let Some(provider) = provider {
        line.insert("provider".to_owned(), json!(provider));
    }
    if let Some(reasoning) = reasoning {
        line.insert("reasoning".to_owned(), json!(reasoning));
    }
    line.insert("message".to_owned(), json!({ "content": parts }));
    serde_json::to_string(&Value::Object(line))
}

async fn run_agent_session_turn(
    session_runtime: SessionRuntime,
    turn: AgentTurnRequest,
) -> Result<AgentTurnResult, WorkflowRuntimeError> {
    let AgentTurnRequest {
        thread_key,
        harness,
        persona_id,
        principal_foreign_id,
        parts,
        client_message_id,
        session_metadata,
        message_metadata,
        mut execution_metadata,
        execution_idempotency_key,
        workflow_owned_thread,
        idle_timeout_ms,
        max_duration_ms,
        model,
        provider,
        reasoning,
    } = turn;
    let thread_key = ThreadKey::parse(thread_key)?;
    let mut session_metadata = session_metadata;
    if workflow_owned_thread {
        object_insert(&mut session_metadata, "workflow_owned_thread", json!(true));
    }
    let session = session_runtime
        .create_or_get_session_with_principal(
            &thread_key,
            harness,
            persona_id.as_deref(),
            Some(session_metadata),
            HarnessConflictPolicy::Reject,
            principal_foreign_id.as_deref(),
        )
        .await?
        .session;
    set_execution_persona_metadata(&mut execution_metadata, session.persona_id.as_deref());
    // A message appended to a busy thread steers its running turn, so wait for
    // that turn to end before this one appends its prompt.
    let busy_deadline = tokio::time::Instant::now() + Duration::from_millis(max_duration_ms);
    wait_for_idle_thread(
        &session_runtime,
        &thread_key,
        &execution_idempotency_key,
        busy_deadline,
    )
    .await?;
    session_runtime
        .append_messages(
            &thread_key,
            &[SessionMessageInput {
                client_message_id: Some(client_message_id),
                role: MessageRole::User,
                parts: parts.clone(),
                metadata: message_metadata,
            }],
        )
        .await?;
    let input = ExecuteSessionInput {
        idempotency_key: Some(execution_idempotency_key.clone()),
        metadata: Some(execution_metadata),
        input_lines: vec![agent_turn_input_line(
            &parts,
            model.as_deref(),
            provider.as_deref(),
            reasoning.as_deref(),
        )?],
        idle_timeout_ms: Some(idle_timeout_ms),
        max_duration_ms: Some(max_duration_ms),
    };
    let execution = loop {
        match session_runtime
            .execute_session(&thread_key, input.clone())
            .await
        {
            // Another turn started on the thread after the wait above.
            Err(error) if error.is_active_turn_conflict() => {
                wait_for_idle_thread(
                    &session_runtime,
                    &thread_key,
                    &execution_idempotency_key,
                    busy_deadline,
                )
                .await?;
            }
            result => break result?,
        }
    };

    let events = session_runtime
        .stream_events(&thread_key, 0, Some(&execution.execution_id))
        .await?;
    pin_mut!(events);
    let mut output_lines = Vec::new();
    while let Some(event) = events.try_next().await? {
        if event.execution_id.as_deref() != Some(execution.execution_id.as_str()) {
            continue;
        }
        match event.event_type.as_str() {
            SESSION_OUTPUT_LINE_EVENT => {
                if let Some(line) = event.payload.as_str() {
                    output_lines.push(line.to_owned());
                }
            }
            "session.execution_completed" => {
                return Ok(AgentTurnResult {
                    thread_key: thread_key.into_string(),
                    execution_id: execution.execution_id,
                    status: "completed".to_owned(),
                    result_text: agent_turn_result_text(&event.payload, &output_lines),
                    output_lines,
                });
            }
            "session.execution_failed" | "session.execution_cancelled" => {
                let result = AgentTurnResult {
                    thread_key: thread_key.into_string(),
                    execution_id: execution.execution_id,
                    status: event.event_type,
                    result_text: agent_turn_result_text(&event.payload, &output_lines),
                    output_lines,
                };
                return Err(WorkflowRuntimeError::Upstream(format!(
                    "agent turn {} for thread {} ended with {}",
                    result.execution_id, result.thread_key, result.status
                )));
            }
            _ => {}
        }
    }

    Err(WorkflowRuntimeError::Upstream(
        "session event stream ended before terminal execution event".to_owned(),
    ))
}

async fn wait_for_idle_thread(
    session_runtime: &SessionRuntime,
    thread_key: &ThreadKey,
    execution_idempotency_key: &str,
    deadline: tokio::time::Instant,
) -> Result<(), WorkflowRuntimeError> {
    match session_runtime
        .wait_for_idle_thread(
            thread_key,
            Some(execution_idempotency_key),
            AGENT_TURN_BUSY_POLL_INTERVAL,
            deadline,
        )
        .await?
    {
        None => Ok(()),
        Some(active) => Err(WorkflowRuntimeError::Upstream(format!(
            "thread {thread_key} is still running turn {}, so this agent turn could not start",
            active.execution_id
        ))),
    }
}

fn agent_turn_result_text(terminal_payload: &Value, output_lines: &[String]) -> String {
    if let Some(result_text) = terminal_payload.get("result_text").and_then(Value::as_str) {
        return result_text.to_owned();
    }

    output_lines
        .iter()
        .rev()
        .find_map(|line| completed_final_answer_text(line))
        .unwrap_or_default()
}

fn completed_final_answer_text(line: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(line).ok()?;
    if !matches!(
        value.get("method").and_then(Value::as_str),
        Some("item/completed")
    ) && !matches!(
        value.get("type").and_then(Value::as_str),
        Some("item.completed")
    ) {
        return None;
    }

    let item = value
        .get("item")
        .or_else(|| value.pointer("/params/item"))?;
    if !matches!(
        item.get("type").and_then(Value::as_str),
        Some("agentMessage" | "agent_message")
    ) || !matches!(
        item.get("phase").and_then(Value::as_str),
        Some("final_answer" | "answer") | None
    ) {
        return None;
    }
    non_empty_text(item.get("text"))
}

fn non_empty_text(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(ToOwned::to_owned)
}

fn workflow_run_from_row(row: sqlx::postgres::PgRow) -> Result<WorkflowRun, WorkflowRuntimeError> {
    let params: Value = row.try_get("params")?;
    let input = params.get("input").cloned().unwrap_or(Value::Null);
    let workflow_name = params
        .get("workflow_name")
        .and_then(Value::as_str)
        .unwrap_or(WORKFLOW_TASK)
        .to_owned();
    Ok(WorkflowRun {
        run_id: row.try_get("run_id")?,
        initial_run_id: row.try_get("initial_run_id")?,
        task_id: row.try_get("task_id")?,
        workflow_name,
        status: row.try_get("state")?,
        input,
        result: row.try_get("completed_payload")?,
        failure: row.try_get("failure_reason")?,
        attempts: row.try_get("attempts")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        caller: caller_from_task_params(&params),
    })
}

/// The `caller` a run's stored task params carry (`WorkflowTaskInput`), or
/// None for runs without one (schedules, child runs, runs queued before it).
fn caller_from_task_params(params: &Value) -> Option<WorkflowCaller> {
    params
        .get("caller")
        .cloned()
        .and_then(|caller| serde_json::from_value(caller).ok())
}

fn absurd_error(error: WorkflowRuntimeError) -> absurd::Error {
    match error {
        WorkflowRuntimeError::Suspend => absurd::Error::Suspend,
        other => absurd::Error::TaskFailed(Box::new(other)),
    }
}

#[derive(Debug, Error)]
pub enum WorkflowRuntimeError {
    #[error("workflow suspended")]
    Suspend,
    /// The caller supplied an invalid request or workflow configuration.
    /// Maps to HTTP 400.
    #[error("{0}")]
    BadRequest(String),
    /// The workflow exists but is disabled by environment policy. Maps to
    /// HTTP 403.
    #[error("{0}")]
    Disabled(String),
    #[error("workflow run not found: {0}")]
    NotFound(String),
    /// Server-side failure (workflow host spawn/protocol, internal dispatch).
    /// Maps to HTTP 500.
    #[error("{0}")]
    Internal(String),
    /// An upstream dependency (Slack, agent session) failed. Maps to
    /// HTTP 502.
    #[error("{0}")]
    Upstream(String),
    /// The workflow queues are missing and this start was told not to
    /// create them.
    #[error("workflow queues are not ready: {0}")]
    QueuesNotReady(String),
    #[error(transparent)]
    Absurd(#[from] absurd::Error),
    #[error(transparent)]
    SessionRuntime(#[from] centaur_session_runtime::SessionRuntimeError),
    #[error(transparent)]
    SessionStore(#[from] centaur_session_sqlx::SessionStoreError),
    #[error(transparent)]
    ThreadKey(#[from] centaur_session_core::ThreadKeyError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    IronControl(#[from] IronControlError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn queued_nanocodex_tasks_resume_on_codex() {
        let task = |harness: &str| {
            serde_json::from_value::<WorkflowTaskInput>(json!({
                "workflow_name": "example",
                "input": {},
                "harness_type": harness,
            }))
        };
        assert_eq!(task("nanocodex").unwrap().harness_type, HarnessType::Codex);
        assert_eq!(task("pi").unwrap().harness_type, HarnessType::Pi);
        assert!(task("unknown").is_err());
    }

    async fn assert_structured_host_error_is_bounded(message_type: &str) {
        let stderr_task = tokio::spawn(async {
            std::future::pending::<()>().await;
            String::new()
        });
        let started_at = tokio::time::Instant::now();

        let error = python_workflow_host_structured_error(
            "Python workflow host error",
            &json!({
                "type": message_type,
                "message": "structured failure",
                "traceback": "Traceback (most recent call last):\n  exact-line\n",
            }),
            stderr_task,
        )
        .await;

        assert!(
            started_at.elapsed() < Duration::from_millis(500),
            "structured host error exceeded its bounded stderr drain"
        );
        assert_eq!(
            error.to_string(),
            "Python workflow host error: structured failure\ntraceback:\n\
             Traceback (most recent call last):\n  exact-line\n"
        );
    }

    /// Model a Kubernetes attach connection the way kube-rs serves one: a
    /// single loop forwards both directions and blocks while either 1 KiB
    /// pipe is full.
    fn spawn_attach_transport(
        mut from_host: tokio::io::DuplexStream,
        mut to_host: tokio::io::DuplexStream,
    ) -> (tokio::io::DuplexStream, tokio::io::DuplexStream) {
        use tokio::io::AsyncReadExt;

        let (mut stdout_tx, stdout_rx) = tokio::io::duplex(1024);
        let (stdin_tx, mut stdin_rx) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            let mut out = [0_u8; 256];
            let mut inp = [0_u8; 256];
            loop {
                tokio::select! {
                    read = from_host.read(&mut out) => match read {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            if stdout_tx.write_all(&out[..n]).await.is_err() {
                                return;
                            }
                        }
                    },
                    read = stdin_rx.read(&mut inp) => match read {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            if to_host.write_all(&inp[..n]).await.is_err() {
                                return;
                            }
                        }
                    },
                }
            }
        });
        (stdout_rx, stdin_tx)
    }

    #[tokio::test]
    async fn host_response_is_delivered_while_host_output_backs_up() {
        let (mut host_stdout, from_host) = tokio::io::duplex(64 * 1024);
        let (to_host, host_stdin) = tokio::io::duplex(64 * 1024);
        let (api_stdout, mut api_stdin) = spawn_attach_transport(from_host, to_host);

        // The host saves a step, then flushes notifications at once, well
        // past the transport's buffer, before waiting for the response.
        let value = "v".repeat(8 * 1024);
        let host = tokio::spawn({
            let value = value.clone();
            async move {
                let request = json!({"type": "ctx.step.put", "request_id": "1", "value": value});
                write_host_message(&mut host_stdout, &request)
                    .await
                    .unwrap();
                for index in 0..100 {
                    let log = json!({"type": "ctx.log", "message": "scan_item", "fields": {"index": index}});
                    write_host_message(&mut host_stdout, &log).await.unwrap();
                }
                let mut response = String::new();
                BufReader::new(host_stdin)
                    .read_line(&mut response)
                    .await
                    .unwrap();
                (host_stdout, response)
            }
        });

        let mut lines = HostStdoutLines::spawn(api_stdout);
        let request: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(request["type"], "ctx.step.put");
        // The response, like a step.put response, is larger than the buffer.
        let response =
            json!({"type": "ctx.response", "request_id": "1", "ok": true, "value": value});
        tokio::time::timeout(Duration::from_secs(5), async {
            write_host_message(&mut api_stdin, &response).await.unwrap();
            host.await.unwrap()
        })
        .await
        .map(|(_host_stdout, delivered)| {
            let delivered: Value = serde_json::from_str(&delivered).unwrap();
            assert_eq!(delivered, response);
        })
        .expect("response was not delivered while host output was backed up");

        let mut notifications = 0;
        while let Ok(Ok(Some(line))) =
            tokio::time::timeout(Duration::from_millis(100), lines.next_line()).await
        {
            assert!(line.contains("\"ctx.log\""), "{line}");
            notifications += 1;
        }
        assert_eq!(notifications, 100);
    }

    /// Serves one canned HTTP response and returns the request line it saw.
    fn serve_one_response(status: &str, body: Value) -> (String, std::thread::JoinHandle<String>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let status = status.to_owned();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            loop {
                let read = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..read]);
                let text = String::from_utf8_lossy(&request);
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length = head
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        break;
                    }
                }
                if read == 0 {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request).to_string();
            let body = body.to_string();
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            request
        });
        (url, handle)
    }

    #[tokio::test]
    async fn discovery_posts_to_the_discovery_service() {
        let (url, server) = serve_one_response(
            "200 OK",
            json!({
                "workflows": [{
                    "workflow_name": "nightly_report",
                    "source_path": "/opt/centaur/workflows/nightly_report.py",
                    "webhooks": [],
                    "schedule": null,
                    "principal": null,
                    "starters": ["user"],
                }],
            }),
        );

        let metadata = WorkflowDiscoveryClient::new(
            &format!("{url}/"),
            "/opt/centaur/workflows",
            BTreeMap::from([("ENABLE_FOO_WORKFLOW".to_owned(), "false".to_owned())]),
        )
        .discover()
        .await
        .unwrap();

        let request = server.join().unwrap();
        assert!(
            request.starts_with("POST /discover HTTP/1.1\r\n"),
            "{request}"
        );
        let (_, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap(),
            json!({
                "workflow_dirs": "/opt/centaur/workflows",
                "env": {"ENABLE_FOO_WORKFLOW": "false"},
            })
        );
        assert_eq!(
            metadata.workflow_names,
            BTreeSet::from(["nightly_report".to_owned()])
        );
        assert_eq!(
            metadata.starters.get("nightly_report"),
            Some(&BTreeSet::from(["user".to_owned()]))
        );
    }

    #[tokio::test]
    async fn failed_discovery_reports_the_host_error() {
        let (url, server) = serve_one_response(
            "500 Internal Server Error",
            json!({
                "error": "duplicate workflow name 'same'",
                "traceback": "Traceback (most recent call last):\n  exact-line\n",
            }),
        );

        let error = WorkflowDiscoveryClient::new(&url, "/opt/centaur/workflows", BTreeMap::new())
            .discover()
            .await
            .unwrap_err();
        server.join().unwrap();

        let message = error.to_string();
        assert!(message.contains("500"), "{message}");
        assert!(message.contains("duplicate workflow name"), "{message}");
        assert!(message.contains("exact-line"), "{message}");
    }

    #[tokio::test]
    async fn host_stdout_lines_end_at_eof() {
        let (mut host_stdout, api_stdout) = tokio::io::duplex(1024);
        host_stdout.write_all(b"{\"a\":1}\npartial").await.unwrap();
        drop(host_stdout);

        let mut lines = HostStdoutLines::spawn(api_stdout);
        assert_eq!(
            lines.next_line().await.unwrap().as_deref(),
            Some("{\"a\":1}")
        );
        assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("partial"));
        assert_eq!(lines.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn workflow_error_does_not_wait_for_never_closing_stderr() {
        assert_structured_host_error_is_bounded("workflow.error").await;
    }

    #[tokio::test]
    async fn host_error_does_not_wait_for_never_closing_stderr() {
        assert_structured_host_error_is_bounded("host.error").await;
    }

    #[test]
    fn python_event_names_are_collision_free() {
        assert_ne!(
            python_workflow_event_name("review:a", "b"),
            python_workflow_event_name("review", "a:b")
        );
        assert_eq!(
            python_workflow_event_name("review", "change:42"),
            "python:[\"review\",\"change:42\"]"
        );
    }

    #[test]
    fn agent_turn_input_line_omits_unset_harness_knobs() {
        let parts = vec![json!({"type": "text", "text": "hi"})];
        let line = agent_turn_input_line(&parts, None, None, None).unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value.get("type"), Some(&json!("user")));
        assert_eq!(value.pointer("/message/content"), Some(&json!(parts)));
        assert!(value.get("model").is_none());
        assert!(value.get("provider").is_none());
        assert!(value.get("reasoning").is_none());
    }

    #[test]
    fn agent_turn_input_line_forwards_model_provider_reasoning() {
        let parts = vec![json!({"type": "text", "text": "hi"})];
        let line = agent_turn_input_line(
            &parts,
            Some("claude-opus-4-8"),
            Some("amazon-bedrock"),
            Some("high"),
        )
        .unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        // Keys match the blocks-protocol shape the harness parses (BlocksLine).
        assert_eq!(value.get("model"), Some(&json!("claude-opus-4-8")));
        assert_eq!(value.get("provider"), Some(&json!("amazon-bedrock")));
        assert_eq!(value.get("reasoning"), Some(&json!("high")));
        assert_eq!(value.pointer("/message/content"), Some(&json!(parts)));
    }

    #[test]
    fn agent_turn_uses_terminal_result_text_instead_of_stream_deltas() {
        let output_lines = vec![
            json!({
                "method": "item/reasoning/summaryTextDelta",
                "params": {"delta": "internal reasoning"}
            })
            .to_string(),
            json!({
                "method": "item/agentMessage/delta",
                "params": {"delta": "streamed draft"}
            })
            .to_string(),
        ];

        assert_eq!(
            agent_turn_result_text(
                &json!({"result_text": "Canonical final answer."}),
                &output_lines
            ),
            "Canonical final answer."
        );
    }

    #[test]
    fn agent_turn_result_fallback_uses_only_completed_final_answer() {
        let output_lines = vec![
            json!({
                "method": "item/reasoning/summaryTextDelta",
                "params": {"delta": "internal reasoning"}
            })
            .to_string(),
            json!({
                "method": "item/agentMessage/delta",
                "params": {"delta": "streamed commentary"}
            })
            .to_string(),
            json!({
                "method": "item/completed",
                "params": {
                    "item": {
                        "type": "agentMessage",
                        "phase": "commentary",
                        "text": "Commentary update."
                    }
                }
            })
            .to_string(),
            json!({
                "type": "item.completed",
                "item": {
                    "type": "agentMessage",
                    "phase": "final_answer",
                    "text": "Fallback final answer."
                }
            })
            .to_string(),
        ];

        assert_eq!(
            agent_turn_result_text(&json!({}), &output_lines),
            "Fallback final answer."
        );
    }

    #[test]
    fn agent_turn_result_fallback_does_not_return_untyped_deltas() {
        let output_lines = vec![
            json!({"type": "reasoning.delta", "delta": "internal reasoning"}).to_string(),
            json!({"type": "item.agentMessage.delta", "delta": "ambiguous draft"}).to_string(),
        ];

        assert_eq!(agent_turn_result_text(&json!({}), &output_lines), "");
    }

    #[test]
    fn first_str_arg_picks_first_non_empty_alias() {
        let args = json!({"reasoning": "  ", "reasoning_effort": " high ", "effort": "low"});
        assert_eq!(
            first_str_arg(&args, &["reasoning", "reasoning_effort", "effort"]),
            Some("high".to_owned())
        );
        assert_eq!(first_str_arg(&json!({}), &["model"]), None);
        assert_eq!(first_str_arg(&json!({"model": "   "}), &["model"]), None);
    }

    #[test]
    fn parse_agent_principal_accepts_foreign_id_and_rejects_invalid_values() {
        assert_eq!(
            parse_agent_principal(&json!({"principal": " finance-automation "})).unwrap(),
            Some("finance-automation".to_owned())
        );
        assert_eq!(
            parse_agent_principal(&json!({"principal_foreign_id": "support"})).unwrap(),
            Some("support".to_owned())
        );
        assert_eq!(parse_agent_principal(&json!({})).unwrap(), None);
        assert!(parse_agent_principal(&json!({"principal": "  "})).is_err());
        assert!(parse_agent_principal(&json!({"principal": true})).is_err());
    }

    #[test]
    fn parse_agent_batch_requires_unique_names_and_adds_metadata() {
        let message = json!({
            "type": "ctx.run_agents",
            "max_concurrency": 2,
            "agents": [
                {
                    "name": "correctness",
                    "text": "Review correctness",
                    "principal": "security-reviewers",
                    "metadata": {"pr": 42}
                },
                {"name": "security", "text": "Review security"}
            ]
        });

        let (agents, max_concurrency) = parse_python_agent_batch(&message, "7").unwrap();

        assert_eq!(max_concurrency, 2);
        assert_eq!(
            agents
                .iter()
                .map(|agent| agent.name.as_str())
                .collect::<Vec<_>>(),
            vec!["correctness", "security"]
        );
        assert_eq!(agents[0].args.pointer("/metadata/pr"), Some(&json!(42)));
        assert_eq!(
            agents[0].args.get("principal"),
            Some(&json!("security-reviewers"))
        );
        assert_eq!(
            agents[0]
                .args
                .pointer("/metadata/workflow_agent_batch_name"),
            Some(&json!("correctness"))
        );
        assert_eq!(
            agents[1]
                .args
                .pointer("/metadata/workflow_agent_batch_index"),
            Some(&json!(1))
        );
        assert_eq!(
            agents[1]
                .args
                .pointer("/metadata/workflow_agent_batch_request_id"),
            Some(&json!("7"))
        );
    }

    #[test]
    fn parse_agent_batch_rejects_duplicate_names_and_identity_overrides() {
        let duplicate = json!({
            "agents": [
                {"name": "security", "text": "first"},
                {"name": "security", "text": "second"}
            ]
        });
        let error = parse_python_agent_batch(&duplicate, "1").unwrap_err();
        assert!(error.to_string().contains("names must be unique"));

        let overridden_identity = json!({
            "agents": [{
                "name": "security",
                "text": "review",
                "thread_key": "workflow:shared"
            }]
        });
        let error = parse_python_agent_batch(&overridden_identity, "1").unwrap_err();
        assert!(error.to_string().contains("reserved field \"thread_key\""));
    }

    #[test]
    fn parse_agent_batch_enforces_size_and_concurrency_bounds() {
        let empty = json!({"agents": []});
        let error = parse_python_agent_batch(&empty, "1").unwrap_err();
        assert!(error.to_string().contains("at least one agent"));

        for max_concurrency in [0, MAX_AGENT_BATCH_CONCURRENCY + 1] {
            let message = json!({
                "agents": [{"name": "correctness", "text": "review"}],
                "max_concurrency": max_concurrency,
            });
            let error = parse_python_agent_batch(&message, "1").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("max_concurrency must be between")
            );
        }

        let too_many = json!({
            "agents": (0..=MAX_AGENT_BATCH_SIZE)
                .map(|index| json!({"name": format!("reviewer-{index}"), "text": "review"}))
                .collect::<Vec<_>>(),
        });
        let error = parse_python_agent_batch(&too_many, "1").unwrap_err();
        assert!(error.to_string().contains("supports at most"));
    }

    /// The call id of a host request with this request number and call key.
    fn python_call(request_id: &str, call_key: Option<&str>) -> PythonCallId {
        let mut message = json!({"type": "ctx.agent_turn", "request_id": request_id});
        if let Some(call_key) = call_key {
            message["call_key"] = json!(call_key);
        }
        PythonCallId::from_request(&message, request_id)
    }

    #[test]
    fn a_call_is_keyed_by_the_host_call_key_and_else_by_its_request_number() {
        let named = python_call("5", Some("step:mailbox:1"));
        assert_eq!(named.key, "step:mailbox:1");
        assert_eq!(named.request_id, "5");
        assert!(named.named);

        // A call before the handler's first step, or from a host that predates
        // `call_key`.
        let unnamed = python_call("5", None);
        assert_eq!(unnamed.key, "5");
        assert!(!unnamed.named);

        for unusable in [json!(""), json!("  "), json!(7), Value::Null] {
            let message = json!({"request_id": "5", "call_key": unusable});
            assert_eq!(PythonCallId::from_request(&message, "5"), unnamed);
        }
    }

    #[test]
    fn a_long_call_key_is_carried_as_its_digest() {
        let long_step = format!("step:{}:1", "x".repeat(MAX_PYTHON_CALL_KEY_BYTES));
        let other_long_step = format!("step:{}:2", "x".repeat(MAX_PYTHON_CALL_KEY_BYTES));

        let call = python_call("5", Some(&long_step));

        assert!(call.named);
        assert_eq!(call.key.len(), "sha256:".len() + 64);
        assert_eq!(call, python_call("5", Some(&long_step)));
        assert_ne!(call.key, python_call("5", Some(&other_long_step)).key);
    }

    #[test]
    fn a_turn_after_a_replay_does_not_get_an_earlier_turns_ids() {
        let turn_ids = |request_id: &str, call_key: Option<&str>| {
            agent_turn_ids(&json!({}), "task-1", &python_call(request_id, call_key))
        };
        // A handler runs steps "first" and "second" with one turn each, sleeps,
        // and runs step "third" with a turn. The first pass asks for the first
        // two turns in requests 2 and 5. The replay skips both steps, so the
        // third turn is its request 5.
        let first = turn_ids("2", Some("step:first:1"));
        let second = turn_ids("5", Some("step:second:1"));
        let third = turn_ids("5", Some("step:third:1"));

        assert_ne!(third, second);
        assert_ne!(third, first);
        assert_eq!(
            third,
            (
                "absurd-workflow:task-1:step:third:1:user".to_owned(),
                "absurd-workflow-agent-turn:absurd-workflow:task-1:step:third:1:user".to_owned(),
            )
        );

        // A step that runs again asks for the same turn, whatever the request
        // number is on that pass.
        assert_eq!(turn_ids("3", Some("step:second:1")), second);

        // An unnamed call keeps the ids it had before hosts named calls.
        assert_eq!(
            turn_ids("5", None),
            (
                "absurd-workflow:task-1:5:user".to_owned(),
                "absurd-workflow-agent-turn:absurd-workflow:task-1:5:user".to_owned(),
            )
        );
    }

    #[test]
    fn a_turn_keeps_the_message_id_and_idempotency_key_its_caller_set() {
        for call in [
            python_call("5", Some("step:mailbox:1")),
            python_call("5", None),
        ] {
            assert_eq!(
                agent_turn_ids(
                    &json!({"message_id": "msg-1", "idempotency_key": "turn-1"}),
                    "task-1",
                    &call,
                ),
                ("msg-1".to_owned(), "turn-1".to_owned())
            );
            assert_eq!(
                agent_turn_ids(
                    &json!({
                        "client_message_id": "msg-2",
                        "execution_idempotency_key": "turn-2",
                    }),
                    "task-1",
                    &call,
                ),
                ("msg-2".to_owned(), "turn-2".to_owned())
            );
            // A message id alone also keys the execution.
            assert_eq!(
                agent_turn_ids(&json!({"message_id": "msg-3"}), "task-1", &call),
                (
                    "msg-3".to_owned(),
                    "absurd-workflow-agent-turn:msg-3".to_owned()
                )
            );
        }

        // An idempotency key alone leaves the message id to the call.
        assert_eq!(
            agent_turn_ids(
                &json!({"idempotency_key": "turn-4"}),
                "task-1",
                &python_call("5", Some("step:mailbox:1")),
            ),
            (
                "absurd-workflow:task-1:step:mailbox:1:user".to_owned(),
                "turn-4".to_owned()
            )
        );
    }

    #[test]
    fn agent_batch_threads_and_ids_follow_the_call() {
        let agent = PythonAgentBatchItem {
            index: 1,
            name: "Security Review".to_owned(),
            args: json!({}),
        };
        let thread_key = |call: &PythonCallId| agent_batch_thread_key("task1", call, &agent);

        // The same batch call on two passes: one thread, one set of ids.
        let first_pass = python_call("5", Some("step:review pr #42:1"));
        let replay = python_call("3", Some("step:review pr #42:1"));
        assert_eq!(thread_key(&first_pass), thread_key(&replay));
        assert_eq!(first_pass.batch_item(1).key, replay.batch_item(1).key);
        assert_eq!(first_pass.batch_item(1).key, "step:review pr #42:1:1");
        assert_eq!(first_pass.batch_item(1).request_id, "5:1");

        // Another batch call that a replay sends as the same request number.
        let later_call = python_call("5", Some("step:review pr #43:1"));
        assert_ne!(thread_key(&later_call), thread_key(&first_pass));
        assert_ne!(later_call.batch_item(1).key, first_pass.batch_item(1).key);

        // The step name is free text, so the thread key carries its digest.
        let named_thread = thread_key(&first_pass);
        let digest = sha256_hex("step:review pr #42:1");
        assert_eq!(
            named_thread,
            format!("wf:task1:agent-batch:{}:1:security-review", &digest[..16])
        );
        ThreadKey::parse(named_thread).unwrap();

        // An unnamed call keeps the thread it had before hosts named calls.
        assert_eq!(
            thread_key(&python_call("5", None)),
            "wf:task1:agent-batch:5:1:security-review"
        );
        assert_eq!(python_call("5", None).batch_item(1).key, "5:1");
    }

    #[test]
    fn a_slack_post_is_keyed_by_the_call_unless_its_caller_set_an_id() {
        let named = python_call("5", Some("step:notify:1"));

        assert_eq!(
            python_slack_client_msg_id(&json!({}), "task-1", &named),
            "task-1:slack:step:notify:1"
        );
        assert_eq!(
            python_slack_client_msg_id(&json!({}), "task-1", &python_call("5", None)),
            "task-1:slack:5"
        );
        assert_eq!(
            python_slack_client_msg_id(&json!({"client_msg_id": "client-1"}), "task-1", &named),
            "client-1"
        );
    }

    #[tokio::test]
    async fn bounded_batch_limits_concurrency_and_restores_input_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let results = run_bounded_ordered(vec![0_u64, 1, 2, 3], 2, {
            let active = active.clone();
            let peak = peak.clone();
            move |item| {
                let active = active.clone();
                let peak = peak.clone();
                async move {
                    let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now_active, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(4 * (4 - item))).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    if item == 2 {
                        Err("review failed")
                    } else {
                        Ok(item)
                    }
                }
            }
        })
        .await;

        assert_eq!(results, vec![Ok(0), Ok(1), Err("review failed"), Ok(3)]);
        assert_eq!(peak.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn parse_worker_concurrency_uses_override_or_default() {
        // Override wins.
        assert_eq!(parse_worker_concurrency(Some("16"), 4), 16);
        assert_eq!(parse_worker_concurrency(Some("  8 "), 4), 8);
        // Unset / empty / non-numeric / zero / negative fall back to the default.
        assert_eq!(parse_worker_concurrency(None, 4), 4);
        assert_eq!(parse_worker_concurrency(Some(""), 4), 4);
        assert_eq!(parse_worker_concurrency(Some("lots"), 4), 4);
        assert_eq!(parse_worker_concurrency(Some("0"), 4), 4);
        assert_eq!(parse_worker_concurrency(Some("-2"), 1), 1);
    }

    #[test]
    fn list_runs_limit_is_clamped_to_supported_range() {
        assert_eq!(list_runs_limit(-1), 1);
        assert_eq!(list_runs_limit(50), 50);
        assert_eq!(list_runs_limit(1_000), 1_000);
        assert_eq!(list_runs_limit(10_000), 1_000);
    }

    #[test]
    fn normalizes_interval_schedule_with_delivery_metadata() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "slack_sync",
            "source_path": "workflows/slack_sync.py",
            "schedule_id": "slack_sync",
            "interval_seconds": 60,
            "enabled": true,
            "no_delivery": true,
        }))
        .unwrap();
        assert_eq!(schedule.schedule_id, "slack_sync");
        assert!(schedule.enabled);
        assert!(schedule.no_delivery);
        assert_eq!(
            schedule.input.pointer("/metadata/source"),
            Some(&json!("workflow_schedule"))
        );
        assert_eq!(
            schedule.input.pointer("/metadata/no_delivery"),
            Some(&json!(true))
        );
    }

    #[test]
    fn cron_schedule_uses_configured_timezone() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "chief_of_staff_daily",
            "schedule_id": "chief_of_staff_daily",
            "cron": "45 7 * * *",
            "timezone": "America/Los_Angeles",
            "enabled": true,
            "no_delivery": true,
        }))
        .unwrap();
        let after = Utc.with_ymd_and_hms(2026, 6, 8, 12, 0, 0).unwrap();
        let next = next_schedule_time(&schedule, after).unwrap();
        assert_eq!(
            next,
            chrono_tz::America::Los_Angeles
                .with_ymd_and_hms(2026, 6, 8, 7, 45, 0)
                .unwrap()
                .with_timezone(&Utc)
        );
    }

    #[test]
    fn cron_schedule_day_names_avoid_quartz_numbering() {
        let named_days = normalize_schedule(json!({
            "workflow_name": "weekday_report",
            "schedule_id": "named_weekdays",
            "cron": "0 9 * * MON-FRI",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let numeric_days = normalize_schedule(json!({
            "workflow_name": "weekday_report",
            "schedule_id": "numeric_days",
            "cron": "0 9 * * 1-5",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let after_thursday = Utc.with_ymd_and_hms(2026, 7, 16, 10, 0, 0).unwrap();

        assert_eq!(
            next_schedule_time(&named_days, after_thursday).unwrap(),
            Utc.with_ymd_and_hms(2026, 7, 17, 9, 0, 0).unwrap()
        );
        assert_eq!(
            next_schedule_time(&numeric_days, after_thursday).unwrap(),
            Utc.with_ymd_and_hms(2026, 7, 19, 9, 0, 0).unwrap()
        );
    }

    #[test]
    fn interval_tick_reschedules_from_scheduled_time_without_drift() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "slack_backfill",
            "schedule_id": "slack_backfill",
            "interval_seconds": 600,
            "enabled": true,
        }))
        .unwrap();
        let scheduled_at = Utc.with_ymd_and_hms(2026, 6, 16, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 6, 16, 12, 0, 5).unwrap();

        let next = next_schedule_time_after_tick(&schedule, scheduled_at, now).unwrap();

        assert_eq!(next, Utc.with_ymd_and_hms(2026, 6, 16, 12, 10, 0).unwrap());
    }

    #[test]
    fn interval_tick_skips_missed_runs_when_delayed() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "slack_backfill",
            "schedule_id": "slack_backfill",
            "interval_seconds": 600,
            "enabled": true,
        }))
        .unwrap();
        let scheduled_at = Utc.with_ymd_and_hms(2026, 6, 16, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 6, 16, 12, 25, 0).unwrap();

        let next = next_schedule_time_after_tick(&schedule, scheduled_at, now).unwrap();

        assert_eq!(next, Utc.with_ymd_and_hms(2026, 6, 16, 12, 30, 0).unwrap());
    }

    #[test]
    fn schedule_spec_fingerprint_tracks_timing_fields_only() {
        let base = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
            "input": {"channel": "C1"},
        }))
        .unwrap();
        let same_timing_diff_input_and_case = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "0  45 15 * * mon",
            "timezone": "UTC",
            "enabled": true,
            "input": {"channel": "C2"},
        }))
        .unwrap();
        let different_cron = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "30 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let different_tz = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "America/Los_Angeles",
            "enabled": true,
        }))
        .unwrap();
        let interval_a = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": "poll",
            "interval_seconds": 300,
            "enabled": true,
        }))
        .unwrap();
        let interval_b = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": "poll",
            "interval_seconds": 600,
            "enabled": true,
        }))
        .unwrap();

        assert_eq!(
            schedule_spec_fingerprint(&base),
            schedule_spec_fingerprint(&same_timing_diff_input_and_case)
        );
        assert_ne!(
            schedule_spec_fingerprint(&base),
            schedule_spec_fingerprint(&different_cron)
        );
        assert_ne!(
            schedule_spec_fingerprint(&base),
            schedule_spec_fingerprint(&different_tz)
        );
        assert_ne!(
            schedule_spec_fingerprint(&interval_a),
            schedule_spec_fingerprint(&interval_b)
        );
    }

    #[test]
    fn reconcile_plan_replaces_stale_tick_when_cron_changes() {
        let old_schedule = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "30 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let new_schedule = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 5, 16, 0, 0).unwrap();
        let next_run_at = next_schedule_time(&new_schedule, now).unwrap();
        let active = vec![ActiveScheduleTick {
            task_id: "tick-old".to_owned(),
            state: "sleeping".to_owned(),
            scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 30, 0).unwrap()),
            spec_fingerprint: Some(schedule_spec_fingerprint(&old_schedule)),
        }];

        let plan =
            plan_schedule_tick_reconciliation(&new_schedule, &active, next_run_at, now).unwrap();

        assert_eq!(
            plan,
            ScheduleTickReconcilePlan {
                cancel_task_ids: vec!["tick-old".to_owned()],
                spawn_new_tick: true,
            }
        );
    }

    #[test]
    fn reconcile_plan_replaces_legacy_cron_tick_with_mismatched_fire_time() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 5, 16, 0, 0).unwrap();
        let next_run_at = next_schedule_time(&schedule, now).unwrap();
        let stale_legacy = vec![ActiveScheduleTick {
            task_id: "tick-legacy-1530".to_owned(),
            state: "sleeping".to_owned(),
            scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 30, 0).unwrap()),
            spec_fingerprint: None,
        }];

        let plan =
            plan_schedule_tick_reconciliation(&schedule, &stale_legacy, next_run_at, now).unwrap();
        assert_eq!(
            plan,
            ScheduleTickReconcilePlan {
                cancel_task_ids: vec!["tick-legacy-1530".to_owned()],
                spawn_new_tick: true,
            }
        );

        let matching_legacy = vec![ActiveScheduleTick {
            task_id: "tick-legacy-1545".to_owned(),
            state: "sleeping".to_owned(),
            scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 0).unwrap()),
            spec_fingerprint: None,
        }];
        let keep_plan =
            plan_schedule_tick_reconciliation(&schedule, &matching_legacy, next_run_at, now)
                .unwrap();
        assert_eq!(
            keep_plan,
            ScheduleTickReconcilePlan {
                cancel_task_ids: Vec::new(),
                spawn_new_tick: false,
            }
        );

        // Already-due legacy tick whose timestamp still matches the cron stays put,
        // while an already-due legacy tick from an old cron is cancelled.
        let due_now = Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 5).unwrap();
        let next_after_due = next_schedule_time(&schedule, due_now).unwrap();
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule, &matching_legacy, next_after_due, due_now)
                .unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: Vec::new(),
                spawn_new_tick: false,
            }
        );
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule, &stale_legacy, next_after_due, due_now)
                .unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: vec!["tick-legacy-1530".to_owned()],
                spawn_new_tick: true,
            }
        );
    }

    #[test]
    fn reconcile_plan_keeps_interval_ticks_without_churn_and_replaces_changed_intervals() {
        let schedule_600 = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": "poll",
            "interval_seconds": 600,
            "enabled": true,
        }))
        .unwrap();
        let schedule_300 = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": "poll",
            "interval_seconds": 300,
            "enabled": true,
        }))
        .unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 15, 0, 0).unwrap();
        let active = vec![ActiveScheduleTick {
            task_id: "tick-1".to_owned(),
            state: "sleeping".to_owned(),
            scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 4, 0).unwrap()),
            spec_fingerprint: Some(schedule_spec_fingerprint(&schedule_600)),
        }];

        // Even though next_schedule_time(now) shifts every reconcile pass, a
        // matching interval tick is kept without churn.
        let next_600 = next_schedule_time(&schedule_600, now).unwrap();
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule_600, &active, next_600, now).unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: Vec::new(),
                spawn_new_tick: false,
            }
        );

        // Changing interval_seconds replaces the sleeping tick.
        let next_300 = next_schedule_time(&schedule_300, now).unwrap();
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule_300, &active, next_300, now).unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: vec!["tick-1".to_owned()],
                spawn_new_tick: true,
            }
        );
    }

    #[test]
    fn reconcile_plan_waits_for_running_tick_and_preserves_retrying_successor() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 1).unwrap();
        let next_run_at = next_schedule_time(&schedule, now).unwrap();
        let running = vec![ActiveScheduleTick {
            task_id: "tick-running".to_owned(),
            state: "running".to_owned(),
            scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 30, 0).unwrap()),
            spec_fingerprint: Some("stale".to_owned()),
        }];
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule, &running, next_run_at, now).unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: Vec::new(),
                spawn_new_tick: false,
            }
        );

        // If an earlier tick enters retry sleep after spawning its successor,
        // both ticks match the current spec and neither should be cancelled.
        let fp = schedule_spec_fingerprint(&schedule);
        let retry_with_successor = vec![
            ActiveScheduleTick {
                task_id: "tick-retrying".to_owned(),
                state: "sleeping".to_owned(),
                scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 0).unwrap()),
                spec_fingerprint: Some(fp.clone()),
            },
            ActiveScheduleTick {
                task_id: "tick-successor".to_owned(),
                state: "sleeping".to_owned(),
                scheduled_at: Some(Utc.with_ymd_and_hms(2026, 12, 14, 15, 45, 0).unwrap()),
                spec_fingerprint: Some(fp),
            },
        ];
        assert_eq!(
            plan_schedule_tick_reconciliation(&schedule, &retry_with_successor, next_run_at, now)
                .unwrap(),
            ScheduleTickReconcilePlan {
                cancel_task_ids: Vec::new(),
                spawn_new_tick: false,
            }
        );
    }

    #[test]
    fn stale_woken_schedule_tick_detects_changed_fingerprint_and_legacy_cron() {
        let schedule = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": "weekly-brief",
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))
        .unwrap();
        let matching = ScheduleTickInput {
            schedule_id: "weekly-brief".to_owned(),
            scheduled_at: Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 0).unwrap(),
            spec_fingerprint: Some(schedule_spec_fingerprint(&schedule)),
        };
        let mismatched_fp = ScheduleTickInput {
            schedule_id: "weekly-brief".to_owned(),
            scheduled_at: Utc.with_ymd_and_hms(2026, 12, 7, 15, 30, 0).unwrap(),
            spec_fingerprint: Some("0000000000000000".to_owned()),
        };
        let legacy_stale = ScheduleTickInput {
            schedule_id: "weekly-brief".to_owned(),
            scheduled_at: Utc.with_ymd_and_hms(2026, 12, 7, 15, 30, 0).unwrap(),
            spec_fingerprint: None,
        };
        let legacy_valid = ScheduleTickInput {
            schedule_id: "weekly-brief".to_owned(),
            scheduled_at: Utc.with_ymd_and_hms(2026, 12, 7, 15, 45, 0).unwrap(),
            spec_fingerprint: None,
        };

        assert!(!is_stale_woken_schedule_tick(&schedule, &matching).unwrap());
        assert!(is_stale_woken_schedule_tick(&schedule, &mismatched_fp).unwrap());
        assert!(is_stale_woken_schedule_tick(&schedule, &legacy_stale).unwrap());
        assert!(!is_stale_woken_schedule_tick(&schedule, &legacy_valid).unwrap());

        let legacy_json: ScheduleTickInput = serde_json::from_value(json!({
            "schedule_id": "weekly-brief",
            "scheduled_at": "2026-12-07T15:30:00Z",
        }))
        .unwrap();
        assert_eq!(legacy_json.spec_fingerprint, None);
    }

    #[test]
    fn schedule_tick_idempotency_key_chains_deterministically_after_cancellation() {
        let scheduled_at = Utc.with_ymd_and_hms(2026, 12, 14, 15, 45, 0).unwrap();
        let base =
            schedule_tick_idempotency_key("weekly-brief", "abcdef0123456789", scheduled_at, None);
        let replaced = schedule_tick_idempotency_key(
            "weekly-brief",
            "abcdef0123456789",
            scheduled_at,
            Some("task-1"),
        );

        assert_eq!(
            base,
            "schedule-tick:weekly-brief:abcdef0123456789:2026-12-14T15:45:00+00:00"
        );
        assert_eq!(
            replaced,
            "schedule-tick:weekly-brief:abcdef0123456789:2026-12-14T15:45:00+00:00:after:task-1"
        );
    }

    /// A pool on the test database with Absurd installed, or `None` when no
    /// test database is configured.
    async fn absurd_test_pool() -> Result<Option<sqlx::PgPool>, Box<dyn std::error::Error>> {
        // One install at a time: the tests of this crate share the database.
        static INSTALL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

        let Ok(url) = std::env::var("SESSION_SQLX_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
            .or_else(|_| std::env::var("ABSURD_TEST_DATABASE_URL"))
        else {
            return Ok(None);
        };
        let pool = sqlx::PgPool::connect(&url).await?;
        let _install = INSTALL.lock().await;
        let installed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'absurd')",
        )
        .fetch_one(&pool)
        .await?;
        if !installed {
            sqlx::raw_sql(include_str!(
                "../../centaur-session-sqlx/migrations/0007_absurd_workflows.sql"
            ))
            .execute(&pool)
            .await?;
        }
        Ok(Some(pool))
    }

    #[tokio::test]
    async fn reconcile_schedule_ticks_handles_cron_change_revert_disable_and_concurrency()
    -> Result<(), Box<dyn std::error::Error>> {
        let Some(pool) = absurd_test_pool().await? else {
            eprintln!("skipping schedule reconcile DB test: set SESSION_SQLX_TEST_DATABASE_URL");
            return Ok(());
        };
        let client = Client::from_pool_with_options(
            pool,
            ClientOptions {
                queue_name: WORKFLOW_SCHEDULE_QUEUE.to_owned(),
                ..ClientOptions::default()
            },
        )?;
        client
            .create_queue(Some(WORKFLOW_SCHEDULE_QUEUE), CreateQueueOptions::default())
            .await?;
        client.register_task_with(
            TaskRegistrationOptions::new(WORKFLOW_SCHEDULE_TASK),
            |_input: ScheduleTickInput, _ctx| async move { Ok(json!({})) },
        )?;

        let cron_id = format!("test-cron-{}", uuid::Uuid::new_v4().simple());
        let cron_a = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": cron_id,
            "cron": "30 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))?;
        let cron_b = normalize_schedule(json!({
            "workflow_name": "weekly_brief",
            "schedule_id": cron_id,
            "cron": "45 15 * * MON",
            "timezone": "UTC",
            "enabled": true,
        }))?;

        // Initial reconcile creates one tick for cron A.
        let first = ensure_schedule_tick(&client, &cron_a, None).await?;
        assert!(first.spawned);
        assert_eq!(first.cancelled, 0);

        // Changing cron A -> B cancels A's tick and spawns B's tick.
        let changed = ensure_schedule_tick(&client, &cron_b, None).await?;
        assert!(changed.spawned);
        assert_eq!(changed.cancelled, 1);

        // Reverting B -> A re-arms A cleanly even though A's original timestamp was cancelled.
        let reverted = ensure_schedule_tick(&client, &cron_a, None).await?;
        assert!(reverted.spawned);
        assert_eq!(reverted.cancelled, 1);
        let active_after_revert = fetch_active_schedule_ticks(&client, &cron_id, None).await?;
        assert_eq!(active_after_revert.len(), 1);
        assert_eq!(
            active_after_revert[0].spec_fingerprint.as_deref(),
            Some(schedule_spec_fingerprint(&cron_a).as_str())
        );

        // Disabling cancels pending tick; re-enabling spawns a fresh tick.
        let disabled_cancelled = cancel_inactive_schedule_ticks(&client, &cron_id).await?;
        assert_eq!(disabled_cancelled, 1);
        assert!(
            fetch_active_schedule_ticks(&client, &cron_id, None)
                .await?
                .is_empty()
        );
        let reenabled = ensure_schedule_tick(&client, &cron_a, None).await?;
        assert!(reenabled.spawned);
        assert_eq!(
            fetch_active_schedule_ticks(&client, &cron_id, None)
                .await?
                .len(),
            1
        );

        // Concurrent replacement of a changed interval schedule produces only one active tick.
        let interval_id = format!("test-interval-{}", uuid::Uuid::new_v4().simple());
        let interval_old = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": interval_id,
            "interval_seconds": 600,
            "enabled": true,
        }))?;
        let interval_new = normalize_schedule(json!({
            "workflow_name": "poll",
            "schedule_id": interval_id,
            "interval_seconds": 300,
            "enabled": true,
        }))?;
        let _ = ensure_schedule_tick(&client, &interval_old, None).await?;
        let (r1, r2) = tokio::join!(
            ensure_schedule_tick(&client, &interval_new, None),
            ensure_schedule_tick(&client, &interval_new, None),
        );
        let (r1, r2) = (r1?, r2?);
        assert_eq!(usize::from(r1.spawned) + usize::from(r2.spawned), 1);
        let active_interval = fetch_active_schedule_ticks(&client, &interval_id, None).await?;
        assert_eq!(active_interval.len(), 1);
        assert_eq!(
            active_interval[0].spec_fingerprint.as_deref(),
            Some(schedule_spec_fingerprint(&interval_new).as_str())
        );
        let _ = cancel_inactive_schedule_ticks(&client, &cron_id).await?;
        let _ = cancel_inactive_schedule_ticks(&client, &interval_id).await?;
        Ok(())
    }

    #[test]
    fn python_slack_payload_passes_reply_broadcast() {
        let payload = python_slack_message_payload(
            "C123",
            "hello",
            "client-1",
            &json!({
                "thread_ts": "1710000000.000100",
                "reply_broadcast": true,
                "unfurl_links": true,
                "unfurl_media": true,
                "mrkdwn": true,
                "username": "The Date Goblin",
                "icon_emoji": ":female_mage:",
            }),
        );

        assert_eq!(payload["channel"], json!("C123"));
        assert_eq!(payload["text"], json!("hello"));
        assert_eq!(payload["client_msg_id"], json!("client-1"));
        assert_eq!(payload["thread_ts"], json!("1710000000.000100"));
        assert_eq!(payload["reply_broadcast"], json!(true));
        assert_eq!(payload["unfurl_links"], json!(true));
        assert_eq!(payload["unfurl_media"], json!(true));
        assert_eq!(payload["mrkdwn"], json!(true));
        assert_eq!(payload["username"], json!("The Date Goblin"));
        assert_eq!(payload["icon_emoji"], json!(":female_mage:"));
    }

    #[test]
    fn python_slack_payload_omits_custom_identity_by_default() {
        let payload = python_slack_message_payload("C123", "hello", "client-1", &json!({}));

        assert!(payload.get("username").is_none());
        assert!(payload.get("icon_emoji").is_none());
    }

    #[test]
    fn parses_python_workflow_metric_notification() {
        let metric = parse_python_workflow_metric(&json!({
            "type": "ctx.metric",
            "kind": "counter",
            "name": "etl_items_seen_total",
            "value": 12,
            "labels": {
                "namespace": "centaur-system",
                "environment": "production",
                "source": "slack",
                "source_type": "channel",
                "item_type": "thread_refresh_reply",
            },
        }))
        .unwrap();

        assert_eq!(metric.kind, PythonWorkflowMetricKind::Counter);
        assert_eq!(metric.name, "etl_items_seen_total");
        assert_eq!(metric.value, 12.0);
        assert!(
            metric
                .labels
                .contains(&("namespace".to_owned(), "centaur-system".to_owned()))
        );
        assert!(
            metric
                .labels
                .contains(&("source".to_owned(), "slack".to_owned()))
        );
    }

    #[test]
    fn rejects_python_workflow_metric_with_invalid_name() {
        let error = parse_python_workflow_metric(&json!({
            "type": "ctx.metric",
            "kind": "counter",
            "name": "bad-name",
            "value": 1,
        }))
        .unwrap_err();

        assert_eq!(error, "metric name missing or invalid");
    }

    #[tokio::test]
    async fn ctx_call_tool_supports_builtin_time_now() {
        let value = call_python_workflow_tool(&json!({
            "type": "ctx.call_tool",
            "tool": "time",
            "method": "now",
            "args": {},
        }))
        .await
        .unwrap();
        assert_eq!(value["tool"], json!("time"));
        assert_eq!(value["method"], json!("now"));
        assert!(value.pointer("/output/utc").is_some());
    }

    #[test]
    fn a_run_reports_the_caller_its_task_params_carry() {
        let params = json!({
            "workflow_name": "follow_up_record",
            "input": {},
            "harness_type": "codex",
            "caller": {"class": "principal", "identity": "prn_sandbox", "principal": "prn_sandbox"},
        });
        assert_eq!(
            caller_from_task_params(&params),
            Some(WorkflowCaller {
                class: "principal".to_owned(),
                identity: "prn_sandbox".to_owned(),
                principal: Some("prn_sandbox".to_owned()),
            })
        );
        assert_eq!(caller_from_task_params(&json!({"input": {}})), None);
        assert_eq!(
            caller_from_task_params(&json!({"caller": "not an object"})),
            None
        );
    }

    #[test]
    fn workflow_run_timestamps_serialize_as_rfc3339() {
        let at = OffsetDateTime::from_unix_timestamp(1_781_012_105).unwrap()
            + time::Duration::nanoseconds(44_019_000);
        let run = WorkflowRun {
            run_id: "run".to_owned(),
            initial_run_id: "initial-run".to_owned(),
            task_id: "task".to_owned(),
            workflow_name: "workflow".to_owned(),
            status: "completed".to_owned(),
            input: json!({}),
            result: None,
            failure: None,
            attempts: 1,
            created_at: at,
            updated_at: at,
            caller: None,
        };
        let value = serde_json::to_value(run).unwrap();
        assert_eq!(value["initial_run_id"], json!("initial-run"));
        assert_eq!(value["created_at"], json!("2026-06-09T13:35:05.044019Z"));
        assert_eq!(value["updated_at"], json!("2026-06-09T13:35:05.044019Z"));
    }

    #[test]
    fn discovery_metadata_collects_sandbox_startable_workflows() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {
                    "workflow_name": "follow_up_record",
                    "source_path": "workflows/follow_up_record.py",
                    "sandbox_startable": true,
                },
                {
                    "workflow_name": "nightly_report",
                    "source_path": "workflows/nightly_report.py",
                },
            ],
        }))
        .unwrap();

        let metadata = metadata_from_discovery_payload(payload);

        assert_eq!(
            metadata.sandbox_startable,
            BTreeSet::from(["follow_up_record".to_owned()])
        );
        assert!(metadata.workflow_names.contains("nightly_report"));
    }

    #[test]
    fn sandbox_startable_workflows_respect_the_enable_allowlist() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {"workflow_name": "follow_up_record", "source_path": "a.py", "sandbox_startable": true},
                {"workflow_name": "memory_note", "source_path": "b.py", "sandbox_startable": true},
            ],
        }))
        .unwrap();
        let metadata = metadata_from_discovery_payload(payload);

        assert_eq!(
            build_sandbox_startable(&metadata, &WorkflowEnablement::allowlist("memory_note")),
            BTreeSet::from(["memory_note".to_owned()])
        );
        assert_eq!(
            build_sandbox_startable(&metadata, &WorkflowEnablement::all()).len(),
            2
        );
    }

    #[test]
    fn workflow_names_follow_the_enable_allowlist_and_change_on_a_refresh() {
        let discovery = |names: &[&str]| {
            let workflows: Vec<Value> = names
                .iter()
                .map(|name| json!({"workflow_name": name, "source_path": format!("{name}.py")}))
                .collect();
            metadata_from_discovery_payload(
                serde_json::from_value(json!({ "workflows": workflows })).unwrap(),
            )
        };
        let names = |names: &[&str]| -> BTreeSet<String> {
            names.iter().map(|name| (*name).to_owned()).collect()
        };

        let first = discovery(&["weekly_report", "nightly_report", "memory_note"]);
        assert_eq!(
            build_workflow_names(&first, &WorkflowEnablement::all()),
            names(&["memory_note", "nightly_report", "weekly_report"])
        );
        // The allowlist admits only its names. A name that discovery did not
        // find is not registered.
        let allowlist = WorkflowEnablement::allowlist("weekly_report, memory_note, yearly_report");
        let registry = RwLock::new(build_workflow_names(&first, &allowlist));
        assert_eq!(
            *registry.read().unwrap(),
            names(&["memory_note", "weekly_report"])
        );
        assert!(build_workflow_names(&first, &WorkflowEnablement::allowlist("")).is_empty());

        // A refresh replaces the set: a removed workflow leaves it and a new
        // workflow enters it.
        let second = discovery(&["weekly_report", "monthly_report", "yearly_report"]);
        replace_workflow_names(&registry, &second, &allowlist);
        assert_eq!(
            *registry.read().unwrap(),
            names(&["yearly_report", "weekly_report"])
        );
        // A refresh also applies a changed allowlist.
        replace_workflow_names(&registry, &second, &WorkflowEnablement::all());
        assert_eq!(
            *registry.read().unwrap(),
            names(&["yearly_report", "monthly_report", "weekly_report"])
        );
        replace_workflow_names(&registry, &discovery(&[]), &WorkflowEnablement::all());
        assert!(registry.read().unwrap().is_empty());
    }

    #[test]
    fn task_input_carries_the_caller_and_reads_rows_queued_without_one() {
        let caller = WorkflowCaller {
            class: "principal".to_owned(),
            identity: "prn_sandbox".to_owned(),
            principal: Some("prn_sandbox".to_owned()),
        };
        let input = WorkflowTaskInput {
            workflow_name: "follow_up_record".to_owned(),
            input: json!({"thread_key": "slack:C1:1.1"}),
            harness_type: HarnessType::Codex,
            slack_button_feedback: None,
            caller: Some(caller.clone()),
        };
        let mut stored = serde_json::to_value(&input).unwrap();
        assert_eq!(stored["caller"]["principal"], json!("prn_sandbox"));
        let round_trip: WorkflowTaskInput = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(round_trip.caller, Some(caller));

        // A run queued before the caller existed still deserializes.
        stored.as_object_mut().unwrap().remove("caller");
        let older: WorkflowTaskInput = serde_json::from_value(stored).unwrap();
        assert_eq!(older.caller, None);
        // And a run without a caller does not store the key at all.
        let anonymous = WorkflowTaskInput {
            caller: None,
            ..older
        };
        assert!(
            serde_json::to_value(&anonymous)
                .unwrap()
                .get("caller")
                .is_none()
        );
    }

    #[test]
    fn discovery_metadata_collects_all_workflow_names() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {
                    "workflow_name": "scheduled_workflow",
                    "source_path": "workflows/scheduled_workflow.py",
                    "schedule": {"schedule_id": "scheduled_workflow", "cron": "*/5 * * * *"},
                    "principal": true,
                },
                {
                    "workflow_name": "manual_workflow",
                    "source_path": "workflows/manual_workflow.py",
                    "principal": "finance-automation",
                    "starters": ["console"],
                },
            ],
        }))
        .unwrap();
        let metadata = metadata_from_discovery_payload(payload);
        assert_eq!(
            metadata.starters,
            BTreeMap::from([(
                "manual_workflow".to_owned(),
                BTreeSet::from(["console".to_owned()])
            )])
        );
        assert_eq!(
            metadata.workflow_names,
            BTreeSet::from([
                "scheduled_workflow".to_owned(),
                "manual_workflow".to_owned()
            ])
        );
        assert_eq!(metadata.schedules.len(), 1);
        assert_eq!(
            metadata.schedules[0].get("workflow_name"),
            Some(&json!("scheduled_workflow"))
        );
        assert_eq!(
            metadata.principals.get("scheduled_workflow"),
            Some(&WorkflowPrincipalDeclaration::Managed)
        );
        assert_eq!(
            metadata.principals.get("manual_workflow"),
            Some(&WorkflowPrincipalDeclaration::Existing(
                "finance-automation".to_owned()
            ))
        );
    }

    #[test]
    fn discovery_metadata_preserves_workflow_principal_oid() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [{
                "workflow_name": "oid_workflow",
                "source_path": "workflows/oid_workflow.py",
                "principal": " prn_01k2m3n4p5 ",
            }],
        }))
        .unwrap();

        let metadata = metadata_from_discovery_payload(payload);

        assert_eq!(
            metadata.principals.get("oid_workflow"),
            Some(&WorkflowPrincipalDeclaration::Existing(
                "prn_01k2m3n4p5".to_owned()
            ))
        );
    }

    #[test]
    fn workflow_principal_foreign_id_is_derived_from_workflow_name() {
        assert_eq!(
            canonical_workflow_principal_foreign_id("nightly_report"),
            "workflow-nightly-report"
        );
        assert_eq!(
            canonical_workflow_principal_foreign_id("Managing Partner Daily Briefing"),
            "workflow-managing-partner-daily-briefing"
        );
    }

    #[test]
    fn required_workflow_principal_fails_closed_when_unregistered() {
        let assignments = WorkflowPrincipalAssignments {
            required: BTreeSet::from(["nightly_report".to_owned()]),
            registered: BTreeMap::new(),
        };

        let error = assignments
            .principal_for_workflow("nightly_report")
            .expect_err("required workflow principal should not fall back");

        assert!(matches!(error, WorkflowRuntimeError::Internal(_)));
        assert!(error.to_string().contains("nightly_report"));
        assert!(error.to_string().contains("WORKFLOW_PRINCIPAL"));
    }

    #[test]
    fn optional_workflow_principal_uses_shared_principal() {
        let assignments = WorkflowPrincipalAssignments::default();

        assert_eq!(
            assignments
                .principal_for_workflow("nightly_report")
                .expect("optional workflow should be allowed"),
            None
        );
    }

    #[tokio::test]
    async fn unresolvable_workflow_principal_does_not_fail_registration() {
        // Nothing listens there, so resolving the principal fails.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .expect("a lazy pool never connects");
        let registrar = WorkflowPrincipalRegistrar::new(IronControlClient::new(pool));
        let registered = registrar
            .register_workflow_principals(&BTreeMap::from([(
                "nightly_report".to_owned(),
                WorkflowPrincipalDeclaration::Existing("missing-principal".to_owned()),
            )]))
            .await;

        assert!(registered.is_empty());
    }

    #[test]
    fn discovery_metadata_preserves_webhook_filter() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {
                    "workflow_name": "github_issue_triage",
                    "source_path": "workflows/github_issue_triage.py",
                    "webhooks": [
                        {
                            "workflow_name": "github_issue_triage",
                            "source_path": "workflows/github_issue_triage.py",
                            "spec": {
                                "slug": "github-issue-triage",
                                "auth": {
                                    "type": "github",
                                    "secret_ref": "GITHUB_WEBHOOK_SECRET"
                                },
                                "filter": {
                                    "all": [
                                        {
                                            "source": "header",
                                            "key": "x-github-event",
                                            "op": "equals",
                                            "value": "issue_comment"
                                        },
                                        {
                                            "source": "body",
                                            "key": "repository.full_name",
                                            "op": "in",
                                            "values": ["ethereum-optimism/optimism"]
                                        }
                                    ]
                                }
                            }
                        }
                    ]
                }
            ],
        }))
        .unwrap();

        let metadata = metadata_from_discovery_payload(payload);
        let filter = metadata.webhooks[0].spec.filter.as_ref().unwrap();
        let all = filter.all.as_ref().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].source.as_deref(), Some("header"));
        assert_eq!(all[1].key.as_deref(), Some("repository.full_name"));
    }

    #[test]
    fn discovery_metadata_preserves_standard_webhooks_auth() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {
                    "workflow_name": "feed_ingest",
                    "source_path": "workflows/feed_ingest.py",
                    "webhooks": [
                        {
                            "workflow_name": "feed_ingest",
                            "source_path": "workflows/feed_ingest.py",
                            "spec": {
                                "slug": "feed-ingest",
                                "auth": {
                                    "type": "standard_webhooks",
                                    "secret_ref": "FEED_WEBHOOK_SECRET"
                                },
                                "trigger_key": {
                                    "type": "header",
                                    "header": "webhook-id"
                                }
                            }
                        }
                    ]
                }
            ],
        }))
        .unwrap();

        let metadata = metadata_from_discovery_payload(payload);
        let registry =
            build_webhook_registry(&metadata, &WorkflowEnablement::allowlist("feed_ingest"))
                .unwrap();
        let webhook = registry.get("feed-ingest").unwrap();

        assert!(matches!(
            &webhook.spec.auth,
            WorkflowWebhookAuth::StandardWebhooks { secret_ref }
                if secret_ref == "FEED_WEBHOOK_SECRET"
        ));
        assert!(matches!(
            &webhook.spec.trigger_key,
            Some(WorkflowWebhookTriggerKey::Header { header }) if header == "webhook-id"
        ));
    }

    fn webhook_with_filter(filter: Value) -> RegisteredWorkflowWebhook {
        RegisteredWorkflowWebhook {
            workflow_name: "github_issue_triage".to_owned(),
            source_path: "workflows/github_issue_triage.py".to_owned(),
            spec: WorkflowWebhookSpec {
                slug: "github-issue-triage".to_owned(),
                provider: Some("github".to_owned()),
                auth: WorkflowWebhookAuth::Github {
                    secret_ref: "GITHUB_WEBHOOK_SECRET".to_owned(),
                },
                trigger_key: Some(WorkflowWebhookTriggerKey::Header {
                    header: "X-GitHub-Delivery".to_owned(),
                }),
                allowed_methods: vec!["POST".to_owned()],
                allowed_content_types: vec!["application/json".to_owned()],
                filter: Some(serde_json::from_value(filter).unwrap()),
            },
        }
    }

    #[test]
    fn normalize_webhook_accepts_and_normalizes_filter() {
        let mut webhook = webhook_with_filter(json!({
            "all": [
                {
                    "source": " Header ",
                    "key": " x-github-event ",
                    "op": " EQUALS ",
                    "value": " issue_comment "
                },
                {
                    "source": "body",
                    "key": "repository.full_name",
                    "op": "in",
                    "values": [" ethereum-optimism/optimism "]
                }
            ]
        }));

        normalize_webhook(&mut webhook).unwrap();

        let all = webhook.spec.filter.unwrap().all.unwrap();
        assert_eq!(all[0].source.as_deref(), Some("header"));
        assert_eq!(all[0].key.as_deref(), Some("x-github-event"));
        assert_eq!(all[0].op.as_deref(), Some("equals"));
        assert_eq!(all[0].value.as_deref(), Some("issue_comment"));
        assert_eq!(
            all[1].values.as_ref().unwrap(),
            &vec!["ethereum-optimism/optimism".to_owned()]
        );
    }

    #[test]
    fn normalize_webhook_rejects_malformed_filters() {
        for filter in [
            json!({}),
            json!({"any": []}),
            json!({
                "any": [{"source": "header", "key": "x-github-event", "op": "equals", "value": "issues"}],
                "source": "header",
                "key": "x-github-event",
                "op": "equals",
                "value": "issues"
            }),
            json!({"source": "headers", "key": "x-github-event", "op": "equals", "value": "issues"}),
            json!({"source": "body", "key": "repository..full_name", "op": "equals", "value": "repo"}),
            json!({"source": "body", "key": "repository.full_name", "op": "regex", "value": "repo"}),
            json!({"source": "body", "key": "repository.full_name", "op": "equals", "values": ["repo"]}),
            json!({"source": "body", "key": "repository.full_name", "op": "in", "value": "repo"}),
            json!({"source": "body", "key": "repository.full_name", "op": "in", "values": []}),
            json!({"source": "body", "key": "repository.full_name", "op": "in", "values": [""]}),
        ] {
            let mut webhook = webhook_with_filter(filter);
            let error = normalize_webhook(&mut webhook).unwrap_err();
            assert!(matches!(error, WorkflowRuntimeError::BadRequest(_)));
        }
    }

    #[test]
    fn workflow_allowlist_parses_comma_and_whitespace_names() {
        let enablement = WorkflowEnablement::allowlist("echo, slack_sync\ncompany_context");
        assert!(enablement.is_enabled("echo"));
        assert!(enablement.is_enabled("slack_sync"));
        assert!(enablement.is_enabled("company_context"));
        assert!(!enablement.is_enabled("google_drive_sync"));
    }

    #[test]
    fn workflow_allowlist_filters_discovered_metadata() {
        let payload: PythonWorkflowDiscoveryPayload = serde_json::from_value(json!({
            "workflows": [
                {
                    "workflow_name": "allowed_workflow",
                    "source_path": "workflows/allowed_workflow.py",
                    "schedule": {"schedule_id": "allowed", "cron": "*/5 * * * *"},
                    "principal": true,
                    "webhooks": [{
                        "workflow_name": "allowed_workflow",
                        "source_path": "workflows/allowed_workflow.py",
                        "spec": {
                            "slug": "allowed",
                            "auth": {"type": "none"}
                        }
                    }]
                },
                {
                    "workflow_name": "blocked_workflow",
                    "source_path": "workflows/blocked_workflow.py",
                    "schedule": {"schedule_id": "blocked", "cron": "*/10 * * * *"},
                    "principal": true,
                    "webhooks": [{
                        "workflow_name": "blocked_workflow",
                        "source_path": "workflows/blocked_workflow.py",
                        "spec": {
                            "slug": "blocked",
                            "auth": {"type": "none"}
                        }
                    }]
                },
            ],
        }))
        .unwrap();
        let mut metadata = metadata_from_discovery_payload(payload);
        WorkflowEnablement::allowlist("allowed_workflow").filter_metadata(&mut metadata);

        assert_eq!(
            metadata.workflow_names,
            BTreeSet::from(["allowed_workflow".to_owned()])
        );
        assert_eq!(metadata.schedules.len(), 1);
        assert_eq!(
            metadata.schedules[0].get("schedule_id"),
            Some(&json!("allowed"))
        );
        assert_eq!(metadata.webhooks.len(), 1);
        assert_eq!(metadata.webhooks[0].workflow_name, "allowed_workflow");
        assert_eq!(
            metadata.principals.keys().cloned().collect::<Vec<_>>(),
            vec!["allowed_workflow".to_owned()]
        );
    }

    #[test]
    fn workflow_allowlist_filters_default_webhooks() {
        let metadata = PythonWorkflowMetadata::default();
        let registry = build_webhook_registry(
            &metadata,
            &WorkflowEnablement::allowlist("github_issue_triage"),
        )
        .unwrap();
        assert!(registry.contains_key("github-issue-triage"));
        assert!(!registry.contains_key("github-consensus-ci-triage"));
        assert!(!registry.contains_key("trivy-vulnerability-intake"));
    }

    #[test]
    fn disabled_workflow_returns_policy_error() {
        let error = WorkflowEnablement::allowlist("echo")
            .ensure_enabled("slack_sync")
            .unwrap_err();
        assert!(matches!(error, WorkflowRuntimeError::Disabled(_)));
    }

    #[test]
    fn terminal_workflow_metrics_use_durable_outcomes() {
        for (state, expected_status) in [
            (TaskResultState::Completed, "completed"),
            (TaskResultState::Failed, "failed"),
            (TaskResultState::Cancelled, "cancelled"),
        ] {
            let outcome = TaskTerminalOutcome {
                queue_name: WORKFLOW_QUEUE.to_owned(),
                task_id: "task-1".to_owned(),
                task_name: WORKFLOW_TASK.to_owned(),
                params: json!({"workflow_name": "example"}),
                state,
            };
            assert_eq!(
                terminal_workflow_metric(&outcome),
                Some((WORKFLOW_QUEUE, "example", expected_status))
            );
        }

        let non_terminal = TaskTerminalOutcome {
            queue_name: WORKFLOW_QUEUE.to_owned(),
            task_id: "task-1".to_owned(),
            task_name: WORKFLOW_TASK.to_owned(),
            params: json!({"workflow_name": "example"}),
            state: TaskResultState::Sleeping,
        };
        assert_eq!(terminal_workflow_metric(&non_terminal), None);
    }

    #[test]
    fn workflow_cleanup_reason_skips_suspended_runs() {
        let completed: absurd::Result<WorkflowResult> = Ok(WorkflowResult {
            workflow_name: "test".to_owned(),
            run_id: "run-1".to_owned(),
            task_id: "task-1".to_owned(),
            steps: Vec::new(),
            output: json!({}),
        });
        assert_eq!(
            workflow_cleanup_reason(&completed),
            Some("workflow_completed")
        );

        let suspended: absurd::Result<WorkflowResult> = Err(absurd::Error::Suspend);
        assert_eq!(workflow_cleanup_reason(&suspended), None);

        let cancelled: absurd::Result<WorkflowResult> = Err(absurd::Error::Cancelled);
        assert_eq!(
            workflow_cleanup_reason(&cancelled),
            Some("workflow_cancelled")
        );

        let failed: absurd::Result<WorkflowResult> = Err(absurd::Error::Timeout("boom".to_owned()));
        assert_eq!(workflow_cleanup_reason(&failed), Some("workflow_failed"));
    }

    #[test]
    fn host_start_retry_delay_doubles_up_to_its_cap() {
        assert_eq!(host_start_retry_delay(1), Duration::from_secs(30));
        assert_eq!(host_start_retry_delay(2), Duration::from_secs(60));
        assert_eq!(host_start_retry_delay(5), Duration::from_secs(480));
        assert_eq!(host_start_retry_delay(6), HOST_START_RETRY_MAX_DELAY);
        assert_eq!(host_start_retry_delay(u32::MAX), HOST_START_RETRY_MAX_DELAY);
    }

    #[test]
    fn a_failed_host_start_is_retried_until_the_window_ends() {
        let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();

        assert_eq!(
            plan_host_start_failure(None, now),
            HostStartFailure::Retry {
                retry: HostStartRetry {
                    failures: 1,
                    first_failed_at: now,
                },
                wake_at: now + Duration::from_secs(30),
            }
        );

        // The window is counted from the first failure, not from the latest.
        let first_failed_at = now - (HOST_START_RETRY_WINDOW - Duration::from_secs(1));
        assert_eq!(
            plan_host_start_failure(
                Some(HostStartRetry {
                    failures: 40,
                    first_failed_at,
                }),
                now,
            ),
            HostStartFailure::Retry {
                retry: HostStartRetry {
                    failures: 41,
                    first_failed_at,
                },
                wake_at: now + HOST_START_RETRY_MAX_DELAY,
            }
        );

        let first_failed_at = now - HOST_START_RETRY_WINDOW;
        assert_eq!(
            plan_host_start_failure(
                Some(HostStartRetry {
                    failures: 40,
                    first_failed_at,
                }),
                now,
            ),
            HostStartFailure::GiveUp {
                retry: HostStartRetry {
                    failures: 41,
                    first_failed_at,
                },
            }
        );
    }

    #[test]
    fn a_host_start_that_the_spec_causes_is_not_retried() {
        let sandbox = |error| SessionRuntimeError::Sandbox(error);
        assert!(host_start_can_be_retried(&sandbox(SandboxError::NotReady(
            "did not become running before timeout".to_owned()
        ))));
        assert!(host_start_can_be_retried(&sandbox(SandboxError::backend(
            "create sandbox"
        ))));
        assert!(host_start_can_be_retried(&sandbox(SandboxError::io(
            "attach"
        ))));
        assert!(!host_start_can_be_retried(&sandbox(
            SandboxError::InvalidSpec("no image".to_owned())
        )));
        assert!(!host_start_can_be_retried(&sandbox(
            SandboxError::Unsupported {
                backend: "test",
                operation: "create",
            }
        )));
    }

    /// A backend whose sandboxes start only while it is up.
    #[derive(Default)]
    struct HostStartBackend {
        up: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl centaur_sandbox_core::SandboxBackend for HostStartBackend {
        fn name(&self) -> &'static str {
            "host-start-test"
        }

        async fn create(
            &self,
            _spec: SandboxSpec,
        ) -> centaur_sandbox_core::SandboxResult<centaur_sandbox_core::SandboxHandle> {
            if self.up.load(std::sync::atomic::Ordering::SeqCst) {
                Ok(centaur_sandbox_core::SandboxHandle::new(
                    "host-1",
                    self.name(),
                ))
            } else {
                Err(SandboxError::NotReady(
                    "sandbox host-1 did not become running before timeout".to_owned(),
                ))
            }
        }

        async fn open_io(
            &self,
            _id: &SandboxId,
        ) -> centaur_sandbox_core::SandboxResult<centaur_sandbox_core::SandboxIo> {
            Ok(centaur_sandbox_core::SandboxIo::new(
                Box::pin(tokio::io::sink()),
                Box::pin(tokio::io::empty()),
                Box::pin(tokio::io::empty()),
            ))
        }

        async fn status(
            &self,
            _id: &SandboxId,
        ) -> centaur_sandbox_core::SandboxResult<centaur_sandbox_core::SandboxStatus> {
            Ok(centaur_sandbox_core::SandboxStatus::Running)
        }

        async fn observe(
            &self,
            _id: &SandboxId,
        ) -> centaur_sandbox_core::SandboxResult<centaur_sandbox_core::ObservedSandbox> {
            Err(SandboxError::backend("unused by the host start tests"))
        }

        async fn list_observed(
            &self,
        ) -> centaur_sandbox_core::SandboxResult<Vec<centaur_sandbox_core::ObservedSandbox>>
        {
            Ok(Vec::new())
        }

        async fn stop(&self, _id: &SandboxId) -> centaur_sandbox_core::SandboxResult<()> {
            Ok(())
        }

        async fn pause(&self, _id: &SandboxId) -> centaur_sandbox_core::SandboxResult<()> {
            Ok(())
        }

        async fn resume(&self, _id: &SandboxId) -> centaur_sandbox_core::SandboxResult<()> {
            Ok(())
        }
    }

    /// A queue of its own with one task, `host_start`, that starts a host
    /// sandbox on `backend`. `seed` is the retry checkpoint the task writes
    /// before it starts the host.
    async fn host_start_queue(
        pool: &sqlx::PgPool,
        backend: Arc<HostStartBackend>,
        seed: Option<HostStartRetry>,
    ) -> Result<Client, Box<dyn std::error::Error>> {
        let queue = format!("host_start_{}", uuid::Uuid::new_v4().simple());
        let client = Client::from_pool_with_options(
            pool.clone(),
            ClientOptions {
                queue_name: queue.clone(),
                ..ClientOptions::default()
            },
        )?;
        client
            .create_queue(Some(&queue), CreateQueueOptions::default())
            .await?;
        let runtime = SandboxRuntime::backend(backend, SandboxSpec::new("host"));
        client.register_task("host_start", move |_input: Value, ctx: TaskContext| {
            let runtime = runtime.clone();
            let seed = seed.clone();
            async move {
                if seed.is_some() {
                    write_host_start_retry(&ctx, seed.as_ref()).await?;
                }
                let (sandbox_id, _io) = start_workflow_host_sandbox(
                    &runtime,
                    SandboxSpec::new("host"),
                    &ctx,
                    "example",
                )
                .await
                .map_err(absurd_error)?;
                Ok(json!({ "sandbox_id": sandbox_id.as_str() }))
            }
        })?;
        Ok(client)
    }

    /// The task's state, each of its runs as `run_id:state`, and the seconds
    /// until its latest run is due.
    async fn host_start_task_state(
        client: &Client,
        task_id: &str,
    ) -> Result<(String, Vec<String>, f64), sqlx::Error> {
        let queue = client.queue_name();
        let state: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select state from absurd.t_{queue} where task_id = $1::uuid"
        )))
        .bind(task_id)
        .fetch_one(client.pool())
        .await?;
        let runs: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select run_id::text || ':' || state from absurd.r_{queue}
             where task_id = $1::uuid order by attempt"
        )))
        .bind(task_id)
        .fetch_all(client.pool())
        .await?;
        let due_in: f64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select extract(epoch from (available_at - absurd.current_time()))::float8
             from absurd.r_{queue} where task_id = $1::uuid order by attempt desc limit 1"
        )))
        .bind(task_id)
        .fetch_one(client.pool())
        .await?;
        Ok((state, runs, due_in))
    }

    async fn host_start_checkpoint(client: &Client, task_id: &str) -> Result<Value, sqlx::Error> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select state from absurd.c_{} where task_id = $1::uuid and checkpoint_name = $2",
            client.queue_name()
        )))
        .bind(task_id)
        .bind(HOST_START_RETRY_CHECKPOINT)
        .fetch_one(client.pool())
        .await
    }

    /// Makes the sleeping run of a task due and lets a worker claim it.
    async fn wake_and_work(
        client: &Client,
        task_id: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "update absurd.r_{} set available_at = absurd.current_time()
             where task_id = $1::uuid and state = 'sleeping'",
            client.queue_name()
        )))
        .bind(task_id)
        .execute(client.pool())
        .await?;
        client
            .work_batch(absurd::WorkBatchOptions::default())
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_run_whose_host_sandbox_does_not_start_sleeps_and_keeps_its_attempt()
    -> Result<(), Box<dyn std::error::Error>> {
        let Some(pool) = absurd_test_pool().await? else {
            eprintln!("skipping host start retry DB test: set SESSION_SQLX_TEST_DATABASE_URL");
            return Ok(());
        };
        let backend = Arc::new(HostStartBackend::default());
        let client = host_start_queue(&pool, backend.clone(), None).await?;
        // One attempt: a failed start that fails the run ends the task.
        let spawned = client
            .spawn(
                "host_start",
                json!({}),
                SpawnOptions {
                    max_attempts: Some(1),
                    ..SpawnOptions::default()
                },
            )
            .await?;
        let only_run = |state: &str| vec![format!("{}:{state}", spawned.run_id)];

        client
            .work_batch(absurd::WorkBatchOptions::default())
            .await?;
        let (task, runs, due_in) = host_start_task_state(&client, &spawned.task_id).await?;
        assert_eq!(task, "sleeping");
        assert_eq!(runs, only_run("sleeping"));
        assert!((20.0..=30.0).contains(&due_in), "due in {due_in}s");
        assert_eq!(
            host_start_checkpoint(&client, &spawned.task_id).await?["failures"],
            json!(1)
        );

        // Still no host: the same run sleeps again, for longer.
        wake_and_work(&client, &spawned.task_id).await?;
        let (task, runs, due_in) = host_start_task_state(&client, &spawned.task_id).await?;
        assert_eq!(task, "sleeping");
        assert_eq!(runs, only_run("sleeping"));
        assert!((50.0..=60.0).contains(&due_in), "due in {due_in}s");
        assert_eq!(
            host_start_checkpoint(&client, &spawned.task_id).await?["failures"],
            json!(2)
        );

        // The host starts: the run goes on under its id and the count is gone.
        backend.up.store(true, std::sync::atomic::Ordering::SeqCst);
        wake_and_work(&client, &spawned.task_id).await?;
        let (task, runs, _) = host_start_task_state(&client, &spawned.task_id).await?;
        assert_eq!(task, "completed");
        assert_eq!(runs, only_run("completed"));
        assert_eq!(
            host_start_checkpoint(&client, &spawned.task_id).await?,
            Value::Null
        );

        client.drop_queue(None).await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_run_that_waited_the_whole_window_for_a_host_sandbox_fails()
    -> Result<(), Box<dyn std::error::Error>> {
        let Some(pool) = absurd_test_pool().await? else {
            eprintln!("skipping host start retry DB test: set SESSION_SQLX_TEST_DATABASE_URL");
            return Ok(());
        };
        let seed = HostStartRetry {
            failures: 40,
            first_failed_at: Utc::now() - HOST_START_RETRY_WINDOW,
        };
        let client =
            host_start_queue(&pool, Arc::new(HostStartBackend::default()), Some(seed)).await?;
        let spawned = client
            .spawn(
                "host_start",
                json!({}),
                SpawnOptions {
                    max_attempts: Some(1),
                    ..SpawnOptions::default()
                },
            )
            .await?;

        client
            .work_batch(absurd::WorkBatchOptions::default())
            .await?;
        let (task, runs, _) = host_start_task_state(&client, &spawned.task_id).await?;
        assert_eq!(task, "failed");
        assert_eq!(runs, vec![format!("{}:failed", spawned.run_id)]);

        client.drop_queue(None).await?;
        Ok(())
    }

    #[test]
    fn stale_cancellations_wait_for_threshold_consecutive_misses() {
        let known = BTreeSet::from(["alive".to_owned()]);
        let active = vec![
            ("task-1".to_owned(), "removed".to_owned()),
            ("task-2".to_owned(), "removed".to_owned()),
            ("task-3".to_owned(), "alive".to_owned()),
        ];
        let mut counts = BTreeMap::new();

        assert!(select_stale_cancellations(&active, &known, &mut counts, 3).is_empty());
        assert!(select_stale_cancellations(&active, &known, &mut counts, 3).is_empty());
        assert_eq!(
            select_stale_cancellations(&active, &known, &mut counts, 3),
            vec!["task-1".to_owned(), "task-2".to_owned()]
        );
        assert!(!counts.contains_key("alive"));
    }

    #[test]
    fn stale_cancellation_counter_resets_when_workflow_reappears() {
        let active = vec![("task-1".to_owned(), "flaky".to_owned())];
        let mut counts = BTreeMap::new();

        assert!(select_stale_cancellations(&active, &BTreeSet::new(), &mut counts, 2).is_empty());
        // Workflow discovered again: counter must drop so a later removal
        // starts counting from scratch.
        let known = BTreeSet::from(["flaky".to_owned()]);
        assert!(select_stale_cancellations(&active, &known, &mut counts, 2).is_empty());
        assert!(counts.is_empty());
        assert!(select_stale_cancellations(&active, &BTreeSet::new(), &mut counts, 2).is_empty());
        assert_eq!(
            select_stale_cancellations(&active, &BTreeSet::new(), &mut counts, 2),
            vec!["task-1".to_owned()]
        );
    }

    #[test]
    fn stale_cancellation_counter_drops_idle_names() {
        let active = vec![("task-1".to_owned(), "removed".to_owned())];
        let mut counts = BTreeMap::new();
        assert!(select_stale_cancellations(&active, &BTreeSet::new(), &mut counts, 2).is_empty());
        // No active tasks reference the name anymore (e.g. all cancelled).
        assert!(select_stale_cancellations(&[], &BTreeSet::new(), &mut counts, 2).is_empty());
        assert!(counts.is_empty());
    }

    #[test]
    fn zero_threshold_disables_reaping_selection() {
        // threshold 0 is handled by RemovedWorkflowReaper::reap returning
        // early; the selection helper itself treats it as "cancel instantly",
        // so guard the contract here to catch accidental misuse.
        let active = vec![("task-1".to_owned(), "removed".to_owned())];
        let mut counts = BTreeMap::new();
        assert_eq!(
            select_stale_cancellations(&active, &BTreeSet::new(), &mut counts, 1),
            vec!["task-1".to_owned()]
        );
    }

    #[test]
    fn execution_persona_metadata_tracks_effective_session_persona() {
        let mut metadata = json!({"persona": "requested"});

        set_execution_persona_metadata(&mut metadata, Some("stored"));
        assert_eq!(metadata["persona"], json!("stored"));

        set_execution_persona_metadata(&mut metadata, None);
        assert!(metadata.get("persona").is_none());
    }

    #[test]
    fn parse_optional_bot_id_validates_values() {
        assert_eq!(
            parse_optional_bot_id(None, "ctx.post_to_slack").unwrap(),
            None
        );
        assert_eq!(
            parse_optional_bot_id(Some(&Value::Null), "ctx.post_to_slack").unwrap(),
            None
        );
        assert_eq!(
            parse_optional_bot_id(Some(&json!("  deploy-bot  ")), "ctx.post_to_slack").unwrap(),
            Some("deploy-bot".to_owned())
        );
        assert!(matches!(
            parse_optional_bot_id(Some(&json!("   ")), "ctx.post_to_slack"),
            Err(WorkflowRuntimeError::BadRequest(_))
        ));
        assert!(matches!(
            parse_optional_bot_id(Some(&json!(42)), "ctx.post_to_slack"),
            Err(WorkflowRuntimeError::BadRequest(_))
        ));
    }

    #[test]
    fn python_slack_message_payload_excludes_bot_id() {
        let payload = python_slack_message_payload(
            "C123",
            "hello",
            "msg-1",
            &json!({"bot_id": "deploy-bot", "thread_ts": "1.2"}),
        );
        assert_eq!(payload["channel"], json!("C123"));
        assert_eq!(payload["thread_ts"], json!("1.2"));
        assert!(payload.get("bot_id").is_none());
    }

    #[test]
    fn extract_update_slack_payload_strips_bot_id_from_message() {
        let top_level = json!({
            "type": "ctx.update_slack",
            "bot_id": "deploy-bot",
            "message": {"channel": "C123", "ts": "1.2", "text": "updated"}
        });
        let (payload, bot_id) = extract_update_slack_payload_and_bot_id(&top_level).unwrap();
        assert_eq!(bot_id.as_deref(), Some("deploy-bot"));
        assert!(payload.get("bot_id").is_none());
        assert_eq!(payload["text"], json!("updated"));

        let nested = json!({
            "type": "ctx.update_slack",
            "message": {"channel": "C123", "ts": "1.2", "text": "updated", "bot_id": "bot_abc"}
        });
        let (payload, bot_id) = extract_update_slack_payload_and_bot_id(&nested).unwrap();
        assert_eq!(bot_id.as_deref(), Some("bot_abc"));
        assert!(payload.get("bot_id").is_none());
    }

    #[tokio::test]
    async fn resolve_slack_token_uses_bot_resolver_when_bot_id_is_set() {
        struct FakeResolver;

        #[async_trait::async_trait]
        impl SlackBotTokenResolver for FakeResolver {
            async fn resolve_bot_token(
                &self,
                bot_id: &str,
            ) -> Result<String, WorkflowRuntimeError> {
                if bot_id == "deploy-bot" {
                    Ok("xoxb-deploy-bot".to_owned())
                } else {
                    Err(WorkflowRuntimeError::NotFound(format!(
                        "bot {bot_id:?} not found"
                    )))
                }
            }
        }

        let resolver = FakeResolver;
        assert_eq!(
            resolve_slack_token(Some("deploy-bot"), Some(&resolver))
                .await
                .unwrap(),
            "xoxb-deploy-bot"
        );
        assert!(matches!(
            resolve_slack_token(Some("missing"), Some(&resolver)).await,
            Err(WorkflowRuntimeError::NotFound(_))
        ));
        assert!(matches!(
            resolve_slack_token(Some("deploy-bot"), None).await,
            Err(WorkflowRuntimeError::BadRequest(_))
        ));
    }
}
