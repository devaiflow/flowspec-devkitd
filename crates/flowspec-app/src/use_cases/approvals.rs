use crate::ports::{
    AttachmentRef, Mutation, RunEventRecord, RunEventType, RunId, StateStore, StoreError,
};
use crate::scheduler::Scheduler;
use flowspec_domain::run::types::{Event, StepStatus};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;

#[cfg(feature = "schema")]
use schemars::JsonSchema;

#[derive(Debug, thiserror::Error)]
pub enum ApprovalError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("no step is waiting approval")]
    NoWaitingStep,
    #[error("multiple steps waiting approval; step_id is required")]
    AmbiguousStep,
    #[error("step '{0}' is not waiting approval")]
    NotWaiting(String),
    /// A file attached to the answer could not be delivered. The step is
    /// untouched and still waiting, so the answer can be sent again.
    #[error("{0}")]
    AttachmentDelivery(String),
}

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ApproveRequest {
    /// Id of the run whose step should be approved.
    pub run_id: RunId,
    /// Which step to approve. Optional when exactly one step on the run is
    /// waiting_approval; required (and validated against the actual waiting
    /// step) when more than one is waiting. Find candidates with
    /// pending_approvals.
    pub step_id: Option<String>,
    /// Optional note recorded alongside the approval.
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RejectRequest {
    /// Id of the run whose step should be rejected.
    pub run_id: RunId,
    /// Which step to reject. Optional when exactly one step on the run is
    /// waiting_approval; required when more than one is waiting.
    pub step_id: Option<String>,
    /// Actionable feedback explaining why the step was rejected. This text
    /// is handed back to the agent verbatim, so be specific about what to
    /// change.
    pub feedback: String,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ApprovalResponse {
    pub run_id: RunId,
    pub step_id: String,
}

pub async fn approve_step(
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    req: ApproveRequest,
) -> Result<ApprovalResponse, ApprovalError> {
    approve_step_with_attachments(store, scheduler, req, Vec::new()).await
}

/// Like `approve_step`, with files the human attached to the answer. They are
/// delivered to the agent's inbox first; if that fails nothing is resolved.
pub async fn approve_step_with_attachments(
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    req: ApproveRequest,
    attachments: Vec<AttachmentRef>,
) -> Result<ApprovalResponse, ApprovalError> {
    let run_id = req.run_id;
    let (step_id, attempt) = resolve_step(store.clone(), &run_id, req.step_id).await?;
    scheduler
        .deliver_gate_attachments(&run_id, &step_id, &attachments)
        .await
        .map_err(ApprovalError::AttachmentDelivery)?;
    let _ = store
        .apply(
            &run_id,
            vec![Mutation::AppendEvent(RunEventRecord {
                event_type: RunEventType::ApprovalResolved,
                step_id: Some(step_id.clone()),
                timestamp: SystemTime::now(),
                payload: serde_json::json!({ "decision": "approved", "comment": req.comment.clone(), "attempt": attempt }),
            })],
        )
        .await;
    scheduler
        .submit(
            run_id.clone(),
            Event::StepApproved {
                step_id: step_id.clone(),
                comment: req.comment,
            },
        )
        .await;
    Ok(ApprovalResponse { run_id, step_id })
}

pub async fn reject_step(
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    req: RejectRequest,
) -> Result<ApprovalResponse, ApprovalError> {
    reject_step_with_attachments(store, scheduler, req, Vec::new()).await
}

/// Like `reject_step`, with files attached to the feedback. See
/// `approve_step_with_attachments`.
pub async fn reject_step_with_attachments(
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    req: RejectRequest,
    attachments: Vec<AttachmentRef>,
) -> Result<ApprovalResponse, ApprovalError> {
    let run_id = req.run_id;
    let (step_id, attempt) = resolve_step(store.clone(), &run_id, req.step_id).await?;
    scheduler
        .deliver_gate_attachments(&run_id, &step_id, &attachments)
        .await
        .map_err(ApprovalError::AttachmentDelivery)?;
    let _ = store
        .apply(
            &run_id,
            vec![Mutation::AppendEvent(RunEventRecord {
                event_type: RunEventType::ApprovalResolved,
                step_id: Some(step_id.clone()),
                timestamp: SystemTime::now(),
                payload: serde_json::json!({ "decision": "rejected", "feedback": req.feedback.clone(), "attempt": attempt }),
            })],
        )
        .await;
    scheduler
        .submit(
            run_id.clone(),
            Event::StepRejected {
                step_id: step_id.clone(),
                feedback: req.feedback,
            },
        )
        .await;
    Ok(ApprovalResponse { run_id, step_id })
}

/// The step being answered and the attempt it is waiting on (the latest one).
async fn resolve_step(
    store: Arc<dyn StateStore>,
    run_id: &RunId,
    explicit: Option<String>,
) -> Result<(String, u32), ApprovalError> {
    let record = store.load_run(run_id).await?;
    let waiting: Vec<(String, u32)> = record
        .latest_steps()
        .into_iter()
        .filter(|s| s.run.status == StepStatus::WaitingApproval)
        .map(|s| (s.run.step_id.clone(), s.run.attempt))
        .collect();

    if let Some(id) = explicit {
        match waiting.into_iter().find(|(step, _)| *step == id) {
            Some(found) => Ok(found),
            None => Err(ApprovalError::NotWaiting(id)),
        }
    } else if waiting.is_empty() {
        Err(ApprovalError::NoWaitingStep)
    } else if waiting.len() > 1 {
        Err(ApprovalError::AmbiguousStep)
    } else {
        Ok(waiting.into_iter().next().unwrap())
    }
}
