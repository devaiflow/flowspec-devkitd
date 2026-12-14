//! The action-queue poll loop: `GET /api/agent/v1/actions`, drive each one
//! through the same use cases the MCP surface uses, and always either ack,
//! delete, or -- for approve/reject that arrived before the step is
//! actually waiting -- deliberately leave it pending for the next tick
//! (matching `devaiflow-platform/scripts/mock-runtime.mjs`, the contract's
//! reference implementation). Never DELETE an action already acked.

use super::client::{Action, PlatformClient};
use flowspec_app::ports::{AttachmentRef, RunRecord, StateStore};
use flowspec_app::scheduler::{RetryError, Scheduler};
use flowspec_app::use_cases::approvals::{self, ApprovalError, ApproveRequest, RejectRequest};
use flowspec_app::use_cases::cancel_run::{self, CancelRunRequest};
use flowspec_app::use_cases::files::{self, FetchFileRequest};
use flowspec_app::use_cases::queries::flow_run_snapshot;
use flowspec_app::use_cases::start_flow::{
    StartFlowError, StartFlowRequestBase, start_flow_with_definition,
};
use flowspec_domain::flow::types::{FlowDefinition, FlowFile};
use flowspec_domain::flow::validate;
use flowspec_domain::run::types::StepStatus;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Prefix flowspec puts on `idempotency_key` for platform-originated runs.
/// Re-exported from `flowspec-app` so poller and pump agree on one constant.
pub use flowspec_app::use_cases::queries::PLATFORM_IDEMPOTENCY_PREFIX;

#[derive(Debug, Deserialize)]
struct TriggerRunPayload {
    run_id: String,
    flow_doc: Value,
    #[serde(default)]
    inputs: Value,
    /// Files attached at launch (metadata only; URLs are requested on demand).
    #[serde(default)]
    attachments: Vec<AttachmentRef>,
}

#[derive(Debug, Deserialize, Default)]
struct ApproveRejectPayload {
    step_id: Option<String>,
    comment: Option<String>,
    feedback: Option<String>,
    /// The attempt the human answered. An answer sent again (the platform's
    /// "Check" on a queued attempt) is applied only while that attempt is
    /// still the one waiting.
    attempt: Option<u32>,
    /// Files attached to the answer; delivered before the decision applies.
    #[serde(default)]
    attachments: Vec<AttachmentRef>,
}

#[derive(Debug, Deserialize)]
struct FetchFilePayload {
    file_id: String,
    step_id: String,
    attempt: u32,
    path: String,
}

#[derive(Debug, Deserialize)]
struct RetryStepPayload {
    step_id: String,
    /// The failed attempt the user saw.
    attempt: u32,
}

pub struct PollerConfig {
    pub poll_interval: Duration,
}

/// Runs until `shutdown` is cancelled. Transport failures are logged and
/// retried next tick -- the platform being down must never stall run
/// execution.
pub async fn run(
    client: Arc<PlatformClient>,
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    config: PollerConfig,
    shutdown: CancellationToken,
) {
    // `fetch_file` uploads can take minutes. They run in their own tasks so
    // the poll loop keeps ticking (the platform shows "Connected" only while
    // polls keep arriving), and an action stays pending until acked, so this
    // set stops each one from being started again on every tick.
    let fetching: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(config.poll_interval) => {}
        }

        let actions = match client.get_actions().await {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!("platform poller: failed to fetch actions: {e}");
                continue;
            }
        };

        for action in actions {
            if action.kind == "fetch_file" {
                spawn_fetch_file(&client, &store, &scheduler, &fetching, action);
                continue;
            }
            if let Err(e) = handle_action(&client, &store, &scheduler, &action).await {
                tracing::warn!(action_id = %action.id, "platform poller: action handling failed: {e}");
            }
        }
    }
}

/// Start handling a `fetch_file` action in the background, unless this action
/// is already being handled.
fn spawn_fetch_file(
    client: &Arc<PlatformClient>,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    fetching: &Arc<Mutex<HashSet<String>>>,
    action: Action,
) {
    let first_time = fetching.lock().unwrap().insert(action.id.clone());
    if !first_time {
        return;
    }
    let client = client.clone();
    let store = store.clone();
    let scheduler = scheduler.clone();
    let fetching = fetching.clone();
    tokio::spawn(async move {
        if let Err(e) = handle_fetch_file(&client, &store, &scheduler, &action).await {
            // Transport trouble talking to the platform: the action is still
            // pending, so a later tick will redo it (the upload is idempotent).
            tracing::warn!(action_id = %action.id, "fetch_file handling failed: {e}");
        }
        fetching.lock().unwrap().remove(&action.id);
    });
}

/// Upload one produced file for the platform. Success acks with what was
/// stored; any failure deletes the action *with the reason*, which is what
/// the user sees next to the file.
async fn handle_fetch_file(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
) -> Result<(), PollerError> {
    let payload: FetchFilePayload = match serde_json::from_value(action.payload.clone()) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(action_id = %action.id, "malformed fetch_file payload: {e}");
            client
                .delete_action_with_reason(
                    &action.id,
                    &format!("malformed fetch_file payload: {e}"),
                )
                .await?;
            return Ok(());
        }
    };
    let idempotency_key = format!("{PLATFORM_IDEMPOTENCY_PREFIX}{}", action.run_id);
    let run_id = match store.find_by_idempotency_key(&idempotency_key).await {
        Ok(Some(id)) => id,
        _ => {
            client
                .delete_action_with_reason(&action.id, "run is not known to this runtime")
                .await?;
            return Ok(());
        }
    };

    let outcome = files::fetch_file(
        store.clone(),
        scheduler.clone(),
        FetchFileRequest {
            run_id,
            file_id: payload.file_id,
            step_id: payload.step_id,
            attempt: payload.attempt,
            path: payload.path,
        },
    )
    .await;
    match outcome {
        Ok(pushed) => {
            client
                .ack_action_with_body(
                    &action.id,
                    &serde_json::json!({
                        "size": pushed.size,
                        "sha256": pushed.sha256,
                        "gzip": pushed.gzip,
                        "content_type": pushed.content_type,
                    }),
                )
                .await?;
        }
        Err(e) => {
            tracing::warn!(action_id = %action.id, "fetch_file failed: {e}");
            client
                .delete_action_with_reason(&action.id, &e.to_string())
                .await?;
        }
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum PollerError {
    #[error("platform transport error: {0}")]
    Platform(#[from] super::client::PlatformError),
}

async fn handle_action(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
) -> Result<(), PollerError> {
    match action.kind.as_str() {
        "trigger_run" => handle_trigger_run(client, store, scheduler, action).await,
        "approve" => handle_approve_reject(client, store, scheduler, action, true).await,
        "reject" => handle_approve_reject(client, store, scheduler, action, false).await,
        "cancel" => handle_cancel(client, store, scheduler, action).await,
        "retry_step" => handle_retry_step(client, store, scheduler, action).await,
        other => {
            tracing::warn!(action_id = %action.id, kind = %other, "unknown action kind, deleting");
            client.delete_action(&action.id).await?;
            Ok(())
        }
    }
}

async fn handle_trigger_run(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
) -> Result<(), PollerError> {
    let payload: TriggerRunPayload = match serde_json::from_value(action.payload.clone()) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(action_id = %action.id, "malformed trigger_run payload: {e}");
            client.delete_action(&action.id).await?;
            return Ok(());
        }
    };

    let idempotency_key = format!("{PLATFORM_IDEMPOTENCY_PREFIX}{}", payload.run_id);

    // Redelivered trigger_run (we acked, but the ack never landed, or this
    // is a duplicate delivery): resolve to the same run instead of starting
    // a second one, then just re-ack it.
    if let Ok(Some(existing_run_id)) = store.find_by_idempotency_key(&idempotency_key).await {
        client.ack_action(&action.id, Some(existing_run_id)).await?;
        return Ok(());
    }

    let definition = match parse_and_validate_flow_doc(&payload.flow_doc) {
        Ok(d) => d,
        Err(reason) => {
            tracing::warn!(action_id = %action.id, "invalid flow_doc: {reason}");
            client.delete_action(&action.id).await?;
            return Ok(());
        }
    };

    let result = start_flow_with_definition(
        store.clone(),
        scheduler.clone(),
        definition,
        StartFlowRequestBase {
            inputs: payload.inputs,
            trigger: serde_json::json!({ "source": "platform", "platform_run_id": payload.run_id }),
            idempotency_key: Some(idempotency_key),
            attachments: payload.attachments,
        },
    )
    .await;

    match result {
        Ok(resp) => {
            client
                .ack_action(&action.id, Some(resp.run_id.clone()))
                .await?;
        }
        Err(StartFlowError::MissingInputs(missing)) => {
            tracing::warn!(action_id = %action.id, "trigger_run missing inputs: {missing}");
            client.delete_action(&action.id).await?;
        }
        Err(e) => {
            tracing::error!(action_id = %action.id, "trigger_run failed to start: {e}");
            client.delete_action(&action.id).await?;
        }
    }
    Ok(())
}

/// Parses `flow_doc` (either `{ flow: {...} }` or `{ flows: [...] }`,
/// per `schemas.ts`) into a `FlowDefinition` and runs the same validation
/// gate `FsFlowSource::load` uses. `flow.metadata` (incl. the platform's
/// `metadata.ui`) needs no special handling -- `FlowDefinition::metadata` is
/// a free-form map with no `deny_unknown_fields`.
fn parse_and_validate_flow_doc(flow_doc: &Value) -> Result<FlowDefinition, String> {
    let file: FlowFile =
        serde_json::from_value(flow_doc.clone()).map_err(|e| format!("parse error: {e}"))?;
    let definition = file
        .into_definitions()
        .into_iter()
        .next()
        .ok_or_else(|| "flow_doc contains no flow definitions".to_string())?;
    let violations = validate::validate(&definition);
    if !violations.is_empty() {
        let detail = violations
            .iter()
            .map(|v| format!("[{}] {}", v.rule, v.message))
            .collect::<Vec<_>>()
            .join("; ");
        return Err(detail);
    }
    Ok(definition)
}

async fn handle_approve_reject(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
    is_approve: bool,
) -> Result<(), PollerError> {
    let platform_run_id = &action.run_id;
    let idempotency_key = format!("{PLATFORM_IDEMPOTENCY_PREFIX}{platform_run_id}");

    let run_id = match store.find_by_idempotency_key(&idempotency_key).await {
        Ok(Some(id)) => id,
        _ => {
            // We have no record of this run at all -- nothing will ever make
            // this actionable.
            tracing::warn!(action_id = %action.id, %platform_run_id, "approve/reject for unknown run, deleting");
            client.delete_action(&action.id).await?;
            return Ok(());
        }
    };

    let payload: ApproveRejectPayload =
        serde_json::from_value(action.payload.clone()).unwrap_or_default();

    if let (Some(step_id), Some(attempt)) = (&payload.step_id, payload.attempt)
        && let Ok(record) = store.load_run(&run_id).await
        && let Some((n, status)) = latest_attempt(&record, step_id)
        && (n > attempt || (n == attempt && status.is_terminal()))
    {
        let reason = format!(
            "Already answered: {step_id} attempt {n} is {}",
            status_text(status)
        );
        tracing::info!(action_id = %action.id, "approve/reject is stale: {reason}");
        client
            .delete_action_with_reason(&action.id, &reason)
            .await?;
        resync_state(client, store, &run_id, &action.run_id).await;
        return Ok(());
    }

    let outcome = if is_approve {
        approvals::approve_step_with_attachments(
            store.clone(),
            scheduler.clone(),
            ApproveRequest {
                run_id: run_id.clone(),
                step_id: payload.step_id.clone(),
                comment: payload.comment.clone(),
            },
            payload.attachments.clone(),
        )
        .await
        .map(|_| ())
    } else {
        approvals::reject_step_with_attachments(
            store.clone(),
            scheduler.clone(),
            RejectRequest {
                run_id: run_id.clone(),
                step_id: payload.step_id.clone(),
                feedback: payload.feedback.clone().unwrap_or_default(),
            },
            payload.attachments.clone(),
        )
        .await
        .map(|_| ())
    };

    match outcome {
        Ok(()) => {
            client.ack_action(&action.id, None).await?;
        }
        // The step isn't waiting yet (race: the platform enqueued the
        // action before the run reached that point) -- leave it pending,
        // exactly like the reference mock-runtime.mjs does, and pick it up
        // on a later tick.
        Err(ApprovalError::NoWaitingStep) | Err(ApprovalError::NotWaiting(_)) => {
            tracing::debug!(action_id = %action.id, "approve/reject not yet actionable, leaving pending");
        }
        // Ambiguous target (more than one step waiting and no step_id, or a
        // step_id that doesn't resolve) has no way to become actionable on
        // its own -- delete rather than redeliver forever.
        Err(ApprovalError::AmbiguousStep) => {
            tracing::warn!(action_id = %action.id, "ambiguous approval target, deleting");
            client.delete_action(&action.id).await?;
        }
        // An attached file could not be delivered. The step was not touched
        // and is still waiting; tell the user why and drop the action (a
        // blind retry would fail the same way).
        Err(ApprovalError::AttachmentDelivery(reason)) => {
            tracing::warn!(action_id = %action.id, "attachment delivery failed: {reason}");
            client
                .delete_action_with_reason(&action.id, &reason)
                .await?;
        }
        // The step is still waiting: drop the action with the reason so the
        // human can answer again.
        Err(e @ (ApprovalError::EmptyFeedback | ApprovalError::Dispatch(_))) => {
            let reason = e.to_string();
            tracing::warn!(action_id = %action.id, "approve/reject not applied: {reason}");
            client
                .delete_action_with_reason(&action.id, &reason)
                .await?;
        }
        Err(ApprovalError::ShuttingDown) => {}
        Err(ApprovalError::Store(e)) => {
            tracing::error!(action_id = %action.id, "store error resolving approval: {e}");
        }
    }
    Ok(())
}

async fn handle_retry_step(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
) -> Result<(), PollerError> {
    let payload: RetryStepPayload = match serde_json::from_value(action.payload.clone()) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(action_id = %action.id, "malformed retry_step payload: {e}");
            client
                .delete_action_with_reason(&action.id, "malformed retry request")
                .await?;
            return Ok(());
        }
    };
    let idempotency_key = format!("{PLATFORM_IDEMPOTENCY_PREFIX}{}", action.run_id);
    let run_id = match store.find_by_idempotency_key(&idempotency_key).await {
        Ok(Some(id)) => id,
        _ => {
            client
                .delete_action_with_reason(&action.id, "run is not known to this runtime")
                .await?;
            return Ok(());
        }
    };
    // A retry that already happened: say what became of it, rather than a
    // silent ack, so the platform's "Check" has an answer to show.
    if let Ok(record) = store.load_run(&run_id).await
        && let Some((n, status)) = latest_attempt(&record, &payload.step_id)
        && n > payload.attempt
    {
        let reason = format!(
            "Already retried: {} attempt {n} is {}",
            payload.step_id,
            status_text(status)
        );
        client
            .delete_action_with_reason(&action.id, &reason)
            .await?;
        resync_state(client, store, &run_id, &action.run_id).await;
        return Ok(());
    }
    match scheduler
        .retry_step(run_id, Some(payload.step_id), Some(payload.attempt))
        .await
    {
        Ok(_) => client.ack_action(&action.id, None).await?,
        // Leave it pending and try again on a later tick.
        Err(RetryError::Store(e)) => {
            tracing::error!(action_id = %action.id, "store error retrying step: {e}");
        }
        Err(e) => {
            tracing::warn!(action_id = %action.id, "retry_step refused: {e}");
            client
                .delete_action_with_reason(&action.id, &e.to_string())
                .await?;
        }
    }
    Ok(())
}

async fn handle_cancel(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    scheduler: &Arc<Scheduler>,
    action: &Action,
) -> Result<(), PollerError> {
    let idempotency_key = format!("{PLATFORM_IDEMPOTENCY_PREFIX}{}", action.run_id);
    let run_id = match store.find_by_idempotency_key(&idempotency_key).await {
        Ok(Some(id)) => id,
        _ => {
            tracing::warn!(action_id = %action.id, "cancel for unknown run, acking anyway");
            client.ack_action(&action.id, None).await?;
            return Ok(());
        }
    };
    let _ = cancel_run::cancel_run(
        store.clone(),
        scheduler.clone(),
        CancelRunRequest { run_id },
    )
    .await;
    client.ack_action(&action.id, None).await?;
    Ok(())
}

/// Pushes the run's current state to the platform. A stale request means the
/// platform still shows the step where it was (that is why the user checked),
/// so tell it where the step is. Best effort: the pump pushes on the next event.
async fn resync_state(
    client: &PlatformClient,
    store: &Arc<dyn StateStore>,
    run_id: &flowspec_app::ports::RunId,
    platform_run_id: &str,
) {
    match flow_run_snapshot(store.clone(), run_id).await {
        Ok(snapshot) => {
            if let Err(e) = client.push_state(platform_run_id, &snapshot).await {
                tracing::warn!(%platform_run_id, "state resync failed: {e}");
            }
        }
        Err(e) => tracing::warn!(%platform_run_id, "state resync: snapshot failed: {e}"),
    }
}

/// The latest attempt of `step_id` and its status.
fn latest_attempt(record: &RunRecord, step_id: &str) -> Option<(u32, StepStatus)> {
    record
        .steps
        .iter()
        .filter(|s| s.run.step_id == step_id)
        .max_by_key(|s| s.run.attempt)
        .map(|s| (s.run.attempt, s.run.status))
}

/// `waiting_approval` -> "waiting approval".
fn status_text(status: StepStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|v| v.as_str().map(|s| s.replace('_', " ")))
        .unwrap_or_default()
}
