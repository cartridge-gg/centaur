//! Stops workflow host sandboxes whose run is over.
//!
//! The worker that claims a run starts the run's host sandbox and stops it when
//! the run ends. A worker that exits first, in a rollout or a crash, leaves the
//! sandbox behind with its proxy and its running slot. The run fails when its
//! claim expires and retries in a new sandbox, so nothing else stops the old
//! one.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use absurd::Client;
use centaur_sandbox_core::{ObservedSandbox, SandboxId};
use centaur_session_runtime::SandboxRuntime;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    ABSURD_TERMINAL_TASK_STATES, WORKFLOW_QUEUE, WorkflowRuntimeError, absurd_queue_tables,
};

/// Label carrying the run a workflow host sandbox executes.
pub(crate) const WORKFLOW_RUN_ID_LABEL: &str = "centaur.ai/workflow-run-id";
const REAP_INTERVAL: Duration = Duration::from_secs(5 * 60);

pub(crate) fn spawn(client: Client, sandboxes: SandboxRuntime) {
    tokio::spawn(async move {
        let mut pending = BTreeSet::new();
        let mut tick = interval(REAP_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(error) = reap_once(&client, &sandboxes, &mut pending).await {
                warn!(%error, "workflow host sandbox reaper sweep failed");
            }
        }
    });
}

async fn reap_once(
    client: &Client,
    sandboxes: &SandboxRuntime,
    pending: &mut BTreeSet<String>,
) -> Result<(), WorkflowRuntimeError> {
    let runs = runs_by_sandbox(&sandboxes.list_observed().await?);
    let ended = fetch_ended_runs(client, &runs).await?;
    for sandbox_id in select_reap_candidates(&runs, &ended, pending) {
        let id = SandboxId::new(sandbox_id.clone());
        match sandboxes.stop_sandbox(&id).await {
            Ok(()) => info!(
                sandbox_id,
                run_id = %runs[&sandbox_id],
                "stopped workflow host sandbox of an ended run"
            ),
            Err(error) => warn!(
                sandbox_id,
                run_id = %runs[&sandbox_id],
                %error,
                "failed to stop workflow host sandbox of an ended run"
            ),
        }
    }
    Ok(())
}

/// The run of each workflow host sandbox, as Postgres prints it.
fn runs_by_sandbox(observed: &[ObservedSandbox]) -> BTreeMap<String, String> {
    observed
        .iter()
        .filter_map(|sandbox| {
            let run_id = Uuid::parse_str(sandbox.labels.get(WORKFLOW_RUN_ID_LABEL)?).ok()?;
            Some((sandbox.id.as_str().to_owned(), run_id.to_string()))
        })
        .collect()
}

/// The terminal runs among `runs`. A run that this database does not know
/// stays out: its sandbox can belong to another control plane.
async fn fetch_ended_runs(
    client: &Client,
    runs: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>, WorkflowRuntimeError> {
    if runs.is_empty() {
        return Ok(BTreeSet::new());
    }
    let (_, run_table) = absurd_queue_tables(WORKFLOW_QUEUE)?;
    let run_ids = runs.values().cloned().collect::<Vec<_>>();
    // `run_table` is a validated queue table name and the states a constant.
    let ended = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "select run_id::text from {run_table} \
         where run_id = any($1::text[]::uuid[]) and state in {ABSURD_TERMINAL_TASK_STATES}"
    )))
    .bind(run_ids)
    .fetch_all(client.pool())
    .await?;
    Ok(ended.into_iter().collect())
}

/// Sandboxes whose run was over in this pass and in the one before, so that the
/// worker of a run that just ended can stop its own sandbox first. A failed
/// stop stays pending for the next pass.
fn select_reap_candidates(
    runs: &BTreeMap<String, String>,
    ended: &BTreeSet<String>,
    pending: &mut BTreeSet<String>,
) -> Vec<String> {
    let current = runs
        .iter()
        .filter(|(_, run_id)| ended.contains(*run_id))
        .map(|(sandbox_id, _)| sandbox_id.clone())
        .collect::<BTreeSet<_>>();
    let candidates = current.intersection(pending).cloned().collect();
    *pending = current;
    candidates
}

#[cfg(test)]
mod tests {
    use centaur_sandbox_core::SandboxStatus;

    use super::*;

    const RUN: &str = "00000000-0000-0000-0000-000000000001";

    fn observed(id: &str, labels: &[(&str, &str)]) -> ObservedSandbox {
        ObservedSandbox::new(SandboxId::new(id), "test", SandboxStatus::Running).with_labels(
            labels
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
        )
    }

    fn runs() -> BTreeMap<String, String> {
        BTreeMap::from([("asbx-1".to_owned(), RUN.to_owned())])
    }

    #[test]
    fn only_sandboxes_with_a_run_label_are_considered() {
        let observed = [
            observed("asbx-1", &[(WORKFLOW_RUN_ID_LABEL, RUN)]),
            observed(
                "asbx-session",
                &[("centaur.ai/component", "session-sandbox")],
            ),
            observed(
                "asbx-unlabeled",
                &[("centaur.ai/component", "workflow-run")],
            ),
            observed("asbx-invalid", &[(WORKFLOW_RUN_ID_LABEL, "not-a-run")]),
        ];
        assert_eq!(runs_by_sandbox(&observed), runs());
    }

    #[test]
    fn an_ended_run_is_reaped_on_its_second_pass_and_retried_until_gone() {
        let ended = BTreeSet::from([RUN.to_owned()]);
        let mut pending = BTreeSet::new();

        assert!(select_reap_candidates(&runs(), &ended, &mut pending).is_empty());
        assert_eq!(
            select_reap_candidates(&runs(), &ended, &mut pending),
            ["asbx-1"]
        );
        // The stop failed, so the sandbox is still listed.
        assert_eq!(
            select_reap_candidates(&runs(), &ended, &mut pending),
            ["asbx-1"]
        );
        assert!(select_reap_candidates(&BTreeMap::new(), &ended, &mut pending).is_empty());
        assert!(pending.is_empty());
    }

    #[test]
    fn a_run_that_is_not_over_is_never_reaped() {
        let mut pending = BTreeSet::from(["asbx-1".to_owned()]);

        assert!(select_reap_candidates(&runs(), &BTreeSet::new(), &mut pending).is_empty());
        assert!(pending.is_empty());
    }
}
