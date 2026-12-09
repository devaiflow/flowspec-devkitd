use crate::ports::RunId;
use crate::scheduler::{RetryError, Scheduler};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[cfg(feature = "schema")]
use schemars::JsonSchema;

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RetryStepRequest {
    /// Id of the failed run, as returned by start_flow or list_runs.
    pub run_id: RunId,
    /// The failed step to run again. Optional when exactly one step failed.
    #[serde(default)]
    pub step_id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RetryStepResponse {
    pub run_id: RunId,
    pub step_id: String,
}

pub async fn retry_step(
    scheduler: Arc<Scheduler>,
    req: RetryStepRequest,
) -> Result<RetryStepResponse, RetryError> {
    let step_id = scheduler
        .retry_step(req.run_id.clone(), req.step_id, None)
        .await?;
    Ok(RetryStepResponse {
        run_id: req.run_id,
        step_id,
    })
}
