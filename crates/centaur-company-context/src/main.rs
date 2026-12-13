mod calendar;
mod calendar_tasks;
mod config;
mod credentials;
mod custom_documents;
mod custom_documents_api;
mod database;
mod drive;
mod embeddings;
mod errors;
mod extraction;
mod granola;
mod granola_tasks;
#[cfg(test)]
mod premigrated_start_tests;
mod query;
mod sampler;
mod scheduler;
mod slack;
mod slack_documents;
mod slack_files;
mod slack_rate_limit;
mod slack_tasks;
mod tasks;
mod telemetry;
#[cfg(test)]
mod test_support;

use std::sync::Arc;

use absurd::{Client, ClientOptions, WorkerOptions};
use anyhow::{Context, Result};
use axum::{
    Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use metrics_exporter_prometheus::PrometheusHandle;
use tokio::sync::watch;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use crate::{
    calendar::CalendarClient,
    config::{Config, MigrateArgs, QUEUE_NAME, SLACK_QUEUE_NAME, SLACK_THREAD_QUEUE_NAME},
    credentials::ConsoleCredentials,
    database::SchemaStartup,
    drive::DriveClient,
    embeddings::EmbeddingsClient,
    granola::GranolaClient,
    slack::SlackClient,
    slack_rate_limit::RateLimiter,
    slack_tasks::SlackTaskState,
    tasks::TaskState,
};

#[derive(Clone)]
struct HttpState {
    pool: sqlx::PgPool,
    credentials: Arc<ConsoleCredentials>,
    metrics: PrometheusHandle,
}

/// What this service and its `migrate` read from mounted files: `X_FILE`
/// beside each secret and a password file beside each database URL. A
/// password file applies to the URL in the environment, not to one given as
/// a flag.
const FILE_SECRETS: centaur_secret_env::Spec<'static> = centaur_secret_env::Spec {
    secrets: &[
        "IRON_CONTROL_AR_ENCRYPTION_PRIMARY_KEY",
        "IRON_CONTROL_AR_ENCRYPTION_KEY_DERIVATION_SALT",
        "OPENAI_API_KEY",
        "SLACK_BOT_TOKEN",
        "CENTAUR_JWT_SIGNING_SECRET",
        "PGPASSWORD",
    ],
    database_urls: &[
        centaur_secret_env::DatabaseUrl::new("DATABASE_URL", "DATABASE_PASSWORD_FILE"),
        centaur_secret_env::DatabaseUrl::new(
            "IRON_CONTROL_DATABASE_URL",
            "IRON_CONTROL_DATABASE_PASSWORD_FILE",
        ),
    ],
};

fn main() -> Result<()> {
    // SAFETY: the first statement of the process; no thread or runtime exists.
    unsafe { centaur_secret_env::install(&FILE_SECRETS) }?;
    async_main()
}

#[tokio::main]
async fn async_main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    if let Some(args) = MigrateArgs::from_command_line() {
        return migrate(args).await;
    }

    let config = Arc::new(Config::from_args());
    let metrics = telemetry::init_metrics()?;
    let schema_startup = config.schema_startup();
    // Migrates the schema and creates the queues, or with
    // COMPANY_CONTEXT_MIGRATE_ON_START=false only checks that they are in
    // place. Nothing after this issues DDL.
    let pool = database::connect(&config.database_url, config.text_search, schema_startup).await?;
    match schema_startup {
        SchemaStartup::Migrate => info!(event = "company_context_schema_migrated"),
        SchemaStartup::VerifyOnly => info!(event = "company_context_schema_verified"),
    }
    let credentials = Arc::new(ConsoleCredentials::connect(&config).await?);
    let absurd = Client::from_pool_with_options(
        pool.clone(),
        ClientOptions {
            pool: Some(pool.clone()),
            queue_name: QUEUE_NAME.to_owned(),
            hooks: telemetry::task_hooks(),
            ..ClientOptions::default()
        },
    )?;
    let slack_absurd = Client::from_pool_with_options(
        pool.clone(),
        ClientOptions {
            pool: Some(pool.clone()),
            queue_name: SLACK_QUEUE_NAME.to_owned(),
            hooks: telemetry::task_hooks(),
            ..ClientOptions::default()
        },
    )?;
    let slack_thread_absurd = Client::from_pool_with_options(
        pool.clone(),
        ClientOptions {
            pool: Some(pool.clone()),
            queue_name: SLACK_THREAD_QUEUE_NAME.to_owned(),
            hooks: telemetry::task_hooks(),
            ..ClientOptions::default()
        },
    )?;

    let drive = DriveClient::new(&config, credentials.clone())?;
    let calendar = CalendarClient::new(&config, credentials.clone())?;
    let granola = GranolaClient::new(&config)?;
    let embeddings = EmbeddingsClient::new(&config)?;
    let query_state = query::QueryState {
        pool: pool.clone(),
        text_search: config.text_search,
        credentials: credentials.clone(),
        embeddings: embeddings.clone(),
        jwt: Arc::new(
            query::JwtVerifier::new(&config).context("build company context JWT verifier")?,
        ),
        custom_projection: config.custom_enabled.then(|| absurd.clone()),
    };
    let slack = SlackClient::new(&config)?;
    tasks::register(TaskState {
        config: config.clone(),
        pool: pool.clone(),
        absurd: absurd.clone(),
        credentials: credentials.clone(),
        drive,
        calendar,
        granola,
        slack: slack.clone(),
        embeddings,
    })?;
    slack_tasks::register(
        &slack_absurd,
        SlackTaskState {
            pool: pool.clone(),
            absurd: slack_absurd.clone(),
            threads: slack_thread_absurd.clone(),
            credentials: credentials.clone(),
            slack,
            limiter: RateLimiter::new(
                pool.clone(),
                config.slack_oauth_app_slug.clone(),
                config.slack_rate_limit_share,
            ),
            channel_ids: config.slack_channel_ids.clone(),
            history: chrono::Duration::days(config.slack_history_days as i64),
            channel_history: config
                .slack_channel_history_days
                .iter()
                .map(|(id, days)| (id.clone(), chrono::Duration::days(*days as i64)))
                .collect(),
            thread_refresh: chrono::Duration::days(config.slack_thread_refresh_days as i64),
            bot_token: config.slack_bot_token.clone(),
        },
    )?;

    let http_state = HttpState {
        pool: pool.clone(),
        credentials: credentials.clone(),
        metrics,
    };
    let app = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(ready))
        .route("/metrics", get(render_metrics))
        .with_state(http_state)
        .merge(custom_documents_api::router(query_state.clone()))
        .merge(query::router(query_state));
    let listener = tokio::net::TcpListener::bind(config.bind_addr).await?;

    telemetry::worker_concurrency(QUEUE_NAME, config.worker_concurrency);
    telemetry::worker_concurrency(SLACK_QUEUE_NAME, config.slack_worker_concurrency);
    telemetry::worker_concurrency(
        SLACK_THREAD_QUEUE_NAME,
        config.slack_thread_worker_concurrency,
    );
    let worker = absurd.start_worker(WorkerOptions {
        worker_id: Some(format!("company-context-{}", Uuid::new_v4())),
        concurrency: config.worker_concurrency,
        on_error: Some(Arc::new(
            |error| error!(event = "company_context_worker_error", error = %error),
        )),
        on_task_terminal: Some(telemetry::task_terminal_hook()),
        ..WorkerOptions::default()
    });
    // A disabled Slack indexer leaves its queued tasks in place until it is
    // enabled again.
    let slack_worker = config.slack_enabled.then(|| {
        slack_absurd.start_worker(WorkerOptions {
            worker_id: Some(format!("company-context-slack-{}", Uuid::new_v4())),
            concurrency: config.slack_worker_concurrency,
            on_error: Some(Arc::new(
                |error| error!(event = "company_context_slack_worker_error", error = %error),
            )),
            on_task_terminal: Some(telemetry::task_terminal_hook()),
            ..WorkerOptions::default()
        })
    });
    let slack_thread_worker = config.slack_enabled.then(|| {
        slack_thread_absurd.start_worker(WorkerOptions {
            worker_id: Some(format!("company-context-slack-threads-{}", Uuid::new_v4())),
            concurrency: config.slack_thread_worker_concurrency,
            on_error: Some(Arc::new(
                |error| error!(event = "company_context_slack_thread_worker_error", error = %error),
            )),
            on_task_terminal: Some(telemetry::task_terminal_hook()),
            ..WorkerOptions::default()
        })
    });
    let mut schedulers = Vec::new();
    if config.drive_enabled {
        schedulers.push(tokio::spawn(scheduler::run(
            config.clone(),
            absurd.clone(),
            credentials.clone(),
        )));
    }
    if config.calendar_enabled {
        schedulers.push(tokio::spawn(scheduler::run_calendar(
            config.clone(),
            absurd.clone(),
            credentials.clone(),
        )));
    }
    if config.granola_enabled {
        schedulers.push(tokio::spawn(scheduler::run_granola(
            config.clone(),
            absurd.clone(),
            credentials.clone(),
        )));
    }
    if config.custom_enabled {
        schedulers.push(tokio::spawn(scheduler::run_custom(config.clone(), absurd)));
    }
    if config.slack_enabled {
        schedulers.push(tokio::spawn(scheduler::run_slack(
            config.clone(),
            slack_absurd,
            credentials.clone(),
        )));
    }
    let sampler = tokio::spawn(sampler::run(pool.clone(), credentials.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_shutdown = shutdown_rx.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let mut shutdown = server_shutdown;
                let _ = shutdown.wait_for(|value| *value).await;
            })
            .await
    });

    info!(
        event = "company_context_started",
        bind = %config.bind_addr,
        queue = QUEUE_NAME,
        drive_enabled = config.drive_enabled,
        calendar_enabled = config.calendar_enabled,
        granola_enabled = config.granola_enabled,
        custom_enabled = config.custom_enabled,
        slack_enabled = config.slack_enabled
    );
    tokio::signal::ctrl_c().await?;
    info!(event = "company_context_shutdown_started");
    let _ = shutdown_tx.send(true);
    for scheduler in schedulers {
        scheduler.abort();
    }
    sampler.abort();
    worker.close().await?;
    if let Some(slack_worker) = slack_worker {
        slack_worker.close().await?;
    }
    if let Some(slack_thread_worker) = slack_thread_worker {
        slack_thread_worker.close().await?;
    }
    server.await.context("join HTTP server")??;
    credentials.close().await;
    pool.close().await;
    Ok(())
}

/// `centaur-company-context migrate`: apply every schema change the service
/// needs (its migrations and its Absurd queues) and exit. The step that runs
/// before a service started with COMPANY_CONTEXT_MIGRATE_ON_START=false.
async fn migrate(args: MigrateArgs) -> Result<()> {
    let pool =
        database::connect(&args.database_url, args.text_search, SchemaStartup::Migrate).await?;
    pool.close().await;
    info!(
        event = "company_context_migrations_applied",
        text_search = %args.text_search
    );
    Ok(())
}

async fn ready(State(state): State<HttpState>) -> StatusCode {
    if database::ready(&state.pool).await && state.credentials.ready().await {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn render_metrics(State(state): State<HttpState>) -> Response {
    (
        [("Content-Type", "text/plain; version=0.0.4; charset=utf-8")],
        state.metrics.render(),
    )
        .into_response()
}
