//! Live check of file attachments and agent outputs against a real devkitd:
//! the real `inbox-fetch`, `scope-list` and `scope-push` scripts, with a tiny
//! in-process HTTP server standing in for the platform's blob storage.
//! `#[ignore]`: needs devkitd running (see `docs/devkitd-dev.md`) and the
//! scripts' shared root.
//!
//! ```bash
//! cd ~/devaiflow/devkitd && cargo run &            # once, separately
//! export FLOWSPEC_FILES_SHARED_ROOT=/workspaces/homelab-agents-shared  # devkitd's SHARED_ROOT
//! just files
//! ```
//!
//! Env: `FLOWSPEC_TRACER_DEVKITD_URL` (default `http://127.0.0.1:9000/mcp`),
//! `FLOWSPEC_TRACER_DEVKITD_TOKEN` when devkitd requires bearer auth, and
//! `FLOWSPEC_FILES_SHARED_ROOT` (required): the `SHARED_ROOT` the scripts use,
//! which must be readable/writable from this machine.
//!
//! What it proves, in order: a launch attachment lands in
//! `inbox/current/<name>` (and `inbox/history/<flow_run>/`); the step's run directory is
//! found and its files listed as artifacts; one produced file is uploaded
//! (gzip) to a URL on request.

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::{get, put};
use flowspec_app::ports::{
    AttachmentRef, FileUrlError, FileUrls, FilesSettings, FlowSource, RunRecord, SchedulerConfig,
    StateStore,
};
use flowspec_app::scheduler::Scheduler;
use flowspec_app::use_cases::files::{self, FetchFileRequest};
use flowspec_app::use_cases::start_flow::{StartFlowRequestBase, start_flow_with_definition};
use flowspec_domain::run::types::{RunPhase, StepStatus};
use flowspec_server::devkitd::{DevkitdClient, DevkitdClientConfig};
use flowspec_server::flows::FsFlowSource;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const SPEC_BODY: &str = "# hello spec\nplease read me\n";
const OUT_BODY: &str = "# produced by the agent\n";
const RUN_NAME: &str = "20261118-130500-probe-echo";

#[derive(Default)]
struct Captured {
    put_body: Option<Vec<u8>>,
    put_content_encoding: Option<String>,
}

type Shared = Arc<Mutex<Captured>>;

async fn serve_spec() -> &'static str {
    SPEC_BODY
}

async fn accept_put(
    State(shared): State<Shared>,
    Path(_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) {
    let mut c = shared.lock().unwrap();
    c.put_body = Some(body.to_vec());
    c.put_content_encoding = headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
}

/// Stands in for the platform: GET url for the input file, PUT url for the output.
struct LocalUrls {
    base: String,
}

#[async_trait]
impl FileUrls for LocalUrls {
    async fn url_for(&self, _run: &RunRecord, file_id: &str) -> Result<String, FileUrlError> {
        match file_id {
            "fil_in" => Ok(format!("{}/in/spec.md", self.base)),
            "fil_out" => Ok(format!("{}/out/fil_out", self.base)),
            other => Err(FileUrlError::Unavailable(format!(
                "unexpected file {other}"
            ))),
        }
    }
}

fn scheduler_config() -> SchedulerConfig {
    SchedulerConfig {
        poll_interval_secs: 1,
        deadline_margin_secs: 30,
        default_step_timeout_secs: 3600,
        max_step_output_kb: 256,
        executor_cli_tool: "echo-test".to_string(),
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires a live devkitd and FLOWSPEC_FILES_SHARED_ROOT; see docs/devkitd-dev.md"]
async fn files_round_trip_against_live_devkitd() {
    let shared_root = PathBuf::from(
        std::env::var("FLOWSPEC_FILES_SHARED_ROOT")
            .expect("set FLOWSPEC_FILES_SHARED_ROOT to the SHARED_ROOT devkitd's scripts use"),
    );
    let adhoc = format!("files-live-{}", std::process::id());
    let scope = shared_root.join("runs/adhoc").join(&adhoc);

    // What the "agent" leaves behind: a run directory with logs and output/.
    let run_dir = scope.join("history").join(RUN_NAME);
    std::fs::create_dir_all(run_dir.join("output")).unwrap();
    std::fs::write(run_dir.join("response.md"), "done\n").unwrap();
    std::fs::write(run_dir.join("meta.json"), "{\"status\":\"completed\"}\n").unwrap();
    std::fs::write(run_dir.join("output/OUT.md"), OUT_BODY).unwrap();

    // The "platform": serves the attachment, swallows the upload.
    let captured: Shared = Arc::new(Mutex::new(Captured::default()));
    let app = Router::new()
        .route("/in/spec.md", get(serve_spec))
        .route("/out/{id}", put(accept_put))
        .with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let db_dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn StateStore> = Arc::new(
        flowspec_server::state::SqliteStore::open(db_dir.path().join("flowspec.db")).unwrap(),
    );
    let url = std::env::var("FLOWSPEC_TRACER_DEVKITD_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:9000/mcp".to_string());
    let mut devkitd_config = DevkitdClientConfig::new(url);
    devkitd_config.auth_token = std::env::var("FLOWSPEC_TRACER_DEVKITD_TOKEN").ok();
    devkitd_config.poll_interval = Duration::from_millis(200);
    let devkitd = Arc::new(DevkitdClient::new(devkitd_config));

    let scheduler = Arc::new(
        Scheduler::new(store.clone(), devkitd.clone(), scheduler_config()).with_files(
            FilesSettings {
                receive_tool: "inbox-fetch".into(),
                list_tool: "scope-list".into(),
                send_tool: "scope-push".into(),
            },
            Arc::new(LocalUrls { base }),
        ),
    );

    let flows_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../flows-fixtures");
    let flow_source = FsFlowSource::load(&flows_dir).expect("flows-fixtures must all be valid");
    let definition = flow_source
        .get("files-live", None)
        .await
        .expect("files-live fixture");

    let started = start_flow_with_definition(
        store.clone(),
        scheduler.clone(),
        definition,
        StartFlowRequestBase {
            inputs: json!({
                "message": "files-live",
                "adhoc": adhoc,
                "run_dir": run_dir.to_string_lossy(),
            }),
            trigger: Value::Null,
            idempotency_key: None,
            attachments: vec![AttachmentRef {
                id: "fil_in".into(),
                name: "spec.md".into(),
                mime: Some("text/markdown".into()),
                size: Some(SPEC_BODY.len() as u64),
                sha256: None,
                description: Some("the spec".into()),
                step_id: None,
            }],
        },
    )
    .await
    .unwrap();
    let run_id = started.run_id;

    let record = timeout(Duration::from_secs(120), async {
        loop {
            let record = store.load_run(&run_id).await.unwrap();
            if record.phase != RunPhase::Running {
                return record;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("run did not finish within 120s -- is devkitd running?");
    assert_eq!(
        record.phase,
        RunPhase::Completed,
        "steps: {:#?}",
        record.steps
    );

    // 1. The attachment was delivered: the current version, plus this run's copy.
    let delivered = scope.join("inbox/current/spec.md");
    for path in [
        &delivered,
        &scope.join("inbox/history").join(&run_id).join("spec.md"),
    ] {
        assert_eq!(std::fs::read_to_string(path).unwrap(), SPEC_BODY);
    }
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(scope.join("inbox/manifest.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["files"][0]["flow_run"], json!(run_id));
    assert_eq!(manifest["files"][0]["attachment_id"], "fil_in");
    assert_eq!(manifest["files"][0]["path"], "current/spec.md");

    // 2. The step's run directory was found and its files listed.
    let probe = record
        .steps
        .iter()
        .find(|s| s.run.step_id == "probe")
        .expect("probe step");
    assert_eq!(probe.run.status, StepStatus::Completed);
    let out_uri = format!("devkitd:history/{RUN_NAME}/output/OUT.md");
    let out = probe
        .artifacts
        .iter()
        .find(|a| a.uri == out_uri)
        .unwrap_or_else(|| panic!("OUT.md not listed; got {:#?}", probe.artifacts));
    assert_eq!(out.role, "output");
    assert_eq!(out.size, OUT_BODY.len() as u64);
    assert!(
        probe
            .artifacts
            .iter()
            .any(|a| a.uri.ends_with("/response.md") && a.role == "log")
    );

    // 3. One produced file is uploaded on request, gzip-encoded.
    let pushed = files::fetch_file(
        store.clone(),
        scheduler.clone(),
        FetchFileRequest {
            run_id: run_id.clone(),
            file_id: "fil_out".into(),
            step_id: "probe".into(),
            attempt: 1,
            path: format!("history/{RUN_NAME}/output/OUT.md"),
        },
    )
    .await
    .expect("fetch_file");
    assert_eq!(pushed.size, OUT_BODY.len() as u64);
    assert!(pushed.gzip, "markdown is text-like, so scope-push gzips it");
    let c = captured.lock().unwrap();
    assert_eq!(c.put_content_encoding.as_deref(), Some("gzip"));
    let body = c.put_body.as_ref().expect("the platform received a PUT");
    assert_eq!(&body[..2], &[0x1f, 0x8b], "body is a gzip stream");

    eprintln!(
        "files-live: run {run_id} ok; delivered {delivered:?}, uploaded {} bytes",
        body.len()
    );
    let _ = std::fs::remove_dir_all(&scope);
}
