use crate::ports::{AttachmentRef, RunId, StateStore, StoreError};
use crate::scheduler::{Scheduler, SchedulerError};
use flowspec_domain::run::types::{Event, StepStatus};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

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
    /// Rejecting would continue the agent's conversation with nothing to say.
    #[error("feedback is required: the agent continues its session and needs a message")]
    EmptyFeedback,
    /// The answer could not be applied. The step is still waiting.
    #[error("the answer could not be applied: {0}")]
    Dispatch(String),
    #[error("runtime is shutting down")]
    ShuttingDown,
}

impl From<SchedulerError> for ApprovalError {
    fn from(e: SchedulerError) -> Self {
        match e {
            SchedulerError::Store(e) => Self::Store(e),
            SchedulerError::Engine(reason) => Self::Dispatch(reason),
            SchedulerError::ShuttingDown => Self::ShuttingDown,
        }
    }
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
    let step_id = resolve_step_id(store.clone(), &run_id, req.step_id).await?;
    scheduler
        .deliver_gate_attachments(&run_id, &step_id, &attachments)
        .await
        .map_err(ApprovalError::AttachmentDelivery)?;
    scheduler
        .try_submit(
            run_id.clone(),
            Event::StepApproved {
                step_id: step_id.clone(),
                comment: req.comment,
            },
        )
        .await?;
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
    let step_id = resolve_step_id(store.clone(), &run_id, req.step_id).await?;
    if req.feedback.trim().is_empty() && scheduler.reject_continues(&run_id, &step_id).await {
        return Err(ApprovalError::EmptyFeedback);
    }
    scheduler
        .deliver_gate_attachments(&run_id, &step_id, &attachments)
        .await
        .map_err(ApprovalError::AttachmentDelivery)?;
    let continues_session = scheduler
        .continues_session(&run_id, &step_id, &req.feedback)
        .await;
    scheduler
        .try_submit(
            run_id.clone(),
            Event::StepRejected {
                step_id: step_id.clone(),
                feedback: req.feedback,
                continues_session,
            },
        )
        .await?;
    Ok(ApprovalResponse { run_id, step_id })
}

async fn resolve_step_id(
    store: Arc<dyn StateStore>,
    run_id: &RunId,
    explicit: Option<String>,
) -> Result<String, ApprovalError> {
    let record = store.load_run(run_id).await?;
    let waiting: Vec<String> = record
        .latest_steps()
        .into_iter()
        .filter(|s| s.run.status == StepStatus::WaitingApproval)
        .map(|s| s.run.step_id.clone())
        .collect();

    if let Some(id) = explicit {
        if waiting.contains(&id) {
            Ok(id)
        } else {
            Err(ApprovalError::NotWaiting(id))
        }
    } else if waiting.is_empty() {
        Err(ApprovalError::NoWaitingStep)
    } else if waiting.len() > 1 {
        Err(ApprovalError::AmbiguousStep)
    } else {
        Ok(waiting.into_iter().next().unwrap())
    }
}
