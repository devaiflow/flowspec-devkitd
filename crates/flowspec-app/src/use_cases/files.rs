//! Serving the platform's "give me that file" requests (`fetch_file`).
//!
//! The platform never learns where files live on the host: it echoes back
//! the `path` the runtime itself reported in a step's artifact listing. This
//! use case is the first of two barriers -- only paths the runtime listed for
//! that step attempt are uploaded; the upload script (`scope-push`) enforces
//! its own whitelist as the second.

use crate::ports::{RunId, StateStore, StoreError};
use crate::scheduler::Scheduler;
use crate::wire::PushedFile;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    /// The path is not among the files this runtime listed for that step
    /// attempt. Devkitd is not called.
    #[error("unknown path '{0}' for that step attempt")]
    UnknownPath(String),
    /// Getting a URL or running the upload tool failed.
    #[error("upload failed: {0}")]
    Upload(String),
}

#[derive(Debug, Clone)]
pub struct FetchFileRequest {
    pub run_id: RunId,
    /// Platform file id: used to ask the platform for the upload URL.
    pub file_id: String,
    pub step_id: String,
    pub attempt: u32,
    /// As listed: the artifact `uri` without its `devkitd:` prefix.
    pub path: String,
}

pub async fn fetch_file(
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    req: FetchFileRequest,
) -> Result<PushedFile, FetchError> {
    let record = store.load_run(&req.run_id).await?;
    let uri = format!("devkitd:{}", req.path);
    let listed = record
        .steps
        .iter()
        .find(|s| s.run.step_id == req.step_id && s.run.attempt == req.attempt)
        .is_some_and(|s| s.artifacts.iter().any(|a| a.uri == uri));
    if !listed {
        return Err(FetchError::UnknownPath(req.path));
    }
    scheduler
        .push_file(&record, &req.file_id, &req.path)
        .await
        .map_err(FetchError::Upload)
}
