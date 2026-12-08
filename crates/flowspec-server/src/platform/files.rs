//! `FileUrls` over the platform's `POST /runs/:runId/files/:fileId/url`.

use super::client::PlatformClient;
use async_trait::async_trait;
use flowspec_app::ports::{FileUrlError, FileUrls, RunRecord};
use flowspec_app::use_cases::queries::platform_run_id;
use std::sync::Arc;

pub struct PlatformFileUrls {
    client: Arc<PlatformClient>,
}

impl PlatformFileUrls {
    pub fn new(client: Arc<PlatformClient>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl FileUrls for PlatformFileUrls {
    async fn url_for(&self, run: &RunRecord, file_id: &str) -> Result<String, FileUrlError> {
        // Only platform-originated runs have a platform run to ask.
        let platform_run = platform_run_id(run.idempotency_key.as_deref()).ok_or_else(|| {
            FileUrlError::Unavailable("run was not started by the platform".into())
        })?;
        self.client
            .file_url(platform_run, file_id)
            .await
            .map(|u| u.url)
            .map_err(|e| FileUrlError::Unavailable(e.to_string()))
    }
}
