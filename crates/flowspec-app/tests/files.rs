//! Launch-attachment delivery: files are fetched into the inbox as the tail
//! of the `before_run` batch -- after the flow's own hooks, before the first
//! step -- and any failure gates the run.

use flowspec_app::ports::{
    AttachmentRef, DevkitdError, FilesSettings, HookStatus, RunId, SchedulerConfig, StateStore,
};
use flowspec_app::scheduler::Scheduler;
use flowspec_app::testkit::{FakeDevkitd, FakeFileUrls, InMemoryStateStore, Script};
use flowspec_app::use_cases::approvals::{self, ApprovalError, ApproveRequest, RejectRequest};
use flowspec_app::use_cases::files;
use flowspec_app::use_cases::queries;
use flowspec_app::use_cases::start_flow::{StartFlowRequestBase, start_flow_with_definition};
use flowspec_domain::flow::types::{FlowDefinition, FlowFile};
use flowspec_domain::run::types::{RunPhase, StepStatus};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout};

fn config() -> SchedulerConfig {
    SchedulerConfig {
        poll_interval_secs: 1,
        deadline_margin_secs: 1,
        default_step_timeout_secs: 3600,
        max_step_output_kb: 256,
        executor_cli_tool: "agent-run".to_string(),
        ..Default::default()
    }
}

fn load_fixture(rel: &str) -> FlowDefinition {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../flows-fixtures")
        .join(rel);
    let text = std::fs::read_to_string(path).unwrap();
    let file: FlowFile = serde_yaml_ng::from_str(&text).unwrap();
    file.into_definitions().into_iter().next().unwrap()
}

fn settings() -> FilesSettings {
    FilesSettings {
        receive_tool: "inbox-fetch".into(),
        list_tool: "scope-list".into(),
        send_tool: "scope-push".into(),
    }
}

fn att(id: &str, name: &str) -> AttachmentRef {
    AttachmentRef {
        id: id.into(),
        name: name.into(),
        mime: Some("text/markdown".into()),
        size: Some(12),
        sha256: Some("ab".repeat(32)),
        description: Some("my spec".into()),
        step_id: None,
    }
}

struct Harness {
    store: Arc<dyn StateStore>,
    scheduler: Arc<Scheduler>,
    devkitd: Arc<FakeDevkitd>,
}

impl Harness {
    fn new(scripts: HashMap<String, Script>, files: Option<FakeFileUrls>) -> Self {
        let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
        let devkitd =
            Arc::new(FakeDevkitd::new(scripts).with_poll_interval(Duration::from_millis(10)));
        let mut scheduler = Scheduler::new(store.clone(), devkitd.clone(), config());
        if let Some(urls) = files {
            scheduler = scheduler.with_files(settings(), Arc::new(urls));
        }
        Self {
            store,
            scheduler: Arc::new(scheduler),
            devkitd,
        }
    }

    async fn start(&self, fixture: &str, inputs: Value, attachments: Vec<AttachmentRef>) -> RunId {
        start_flow_with_definition(
            self.store.clone(),
            self.scheduler.clone(),
            load_fixture(fixture),
            StartFlowRequestBase {
                inputs,
                trigger: Value::Null,
                idempotency_key: None,
                attachments,
            },
        )
        .await
        .unwrap()
        .run_id
    }

    async fn wait_not_running(&self, run_id: &RunId) -> RunPhase {
        timeout(Duration::from_secs(3), async {
            loop {
                let phase = self.store.load_run(run_id).await.unwrap().phase;
                if phase != RunPhase::Running {
                    return phase;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("run did not finish in time")
    }

    async fn wait_waiting(&self, run_id: &RunId) {
        timeout(Duration::from_secs(3), async {
            loop {
                let record = self.store.load_run(run_id).await.unwrap();
                if record
                    .latest_steps()
                    .iter()
                    .any(|s| s.run.status == StepStatus::WaitingApproval)
                {
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("no step reached waiting_approval");
    }

    /// Dispatch order: hooks by tool name, steps as `step:<id>`.
    async fn dispatch_order(&self) -> Vec<String> {
        self.devkitd
            .invocations()
            .await
            .into_iter()
            .map(
                |(tool, args, _)| match args.get("step").and_then(|v| v.as_str()) {
                    Some(step) => format!("step:{step}"),
                    None => tool,
                },
            )
            .collect()
    }
}

#[tokio::test]
async fn launch_attachments_arrive_after_before_run_hooks_and_before_the_first_step() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start(
            "hooks.yaml",
            json!({ "message": "ship it", "adhoc": "demo" }),
            vec![att("fil_1", "spec.md"), att("fil_2", "notes.md")],
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let order = harness.dispatch_order().await;
    assert_eq!(
        &order[..4],
        ["audit", "inbox-fetch", "inbox-fetch", "step:build"],
        "full order was {order:?}"
    );

    // Arguments: run inputs reach the script by name, runtime keys win.
    let invocations = harness.devkitd.invocations().await;
    let first = &invocations[1].1;
    assert_eq!(first["flow_run"], json!(run_id));
    assert_eq!(first["attachment_id"], "fil_1");
    assert_eq!(first["name"], "spec.md");
    assert_eq!(first["url"], "http://files.test/fil_1");
    assert_eq!(first["sha256"], "ab".repeat(32));
    assert_eq!(first["description"], "my spec");
    assert_eq!(first["adhoc"], "demo");
    assert_eq!(invocations[2].1["attachment_id"], "fil_2");

    // Audit trail: one completed hook run per file, with the URL redacted.
    let hooks = harness.store.list_hook_runs(&run_id).await.unwrap();
    let receives: Vec<_> = hooks.iter().filter(|h| h.hook == "inbox-fetch").collect();
    assert_eq!(receives.len(), 2);
    for r in receives {
        assert_eq!(r.status, HookStatus::Completed);
        assert_eq!(r.args_resolved.as_ref().unwrap()["url"], "<redacted>");
    }
}

#[tokio::test]
async fn run_with_attachments_but_no_hooks_still_delivers_before_the_first_step() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go" }),
            vec![att("fil_1", "spec.md")],
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let order = harness.dispatch_order().await;
    assert_eq!(
        &order[..2],
        ["inbox-fetch", "step:plan"],
        "order was {order:?}"
    );
}

#[tokio::test]
async fn a_failed_receive_fails_the_run_before_any_step_starts() {
    let scripts: HashMap<String, Script> = [(
        "inbox-fetch".to_string(),
        Script::Fail(DevkitdError::ToolError {
            stdout: String::new(),
            stderr: "sha256 mismatch".into(),
            exit_code: 1,
        }),
    )]
    .into();
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go" }),
            vec![att("fil_1", "spec.md")],
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Failed);

    assert_eq!(harness.dispatch_order().await, ["inbox-fetch"]);
    let hooks = harness.store.list_hook_runs(&run_id).await.unwrap();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].status, HookStatus::Failed);
    let reason = hooks[0].failure_reason.as_deref().unwrap();
    assert!(
        reason.contains("spec.md"),
        "reason should name the file: {reason}"
    );
    assert!(reason.contains("sha256 mismatch"), "reason was: {reason}");
}

#[tokio::test]
async fn an_unavailable_url_fails_the_run_without_calling_devkitd() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new().failing("fil_1")));
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go" }),
            vec![att("fil_1", "spec.md")],
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Failed);

    assert!(harness.dispatch_order().await.is_empty());
    let hooks = harness.store.list_hook_runs(&run_id).await.unwrap();
    assert_eq!(hooks.len(), 1);
    assert!(
        hooks[0]
            .failure_reason
            .as_deref()
            .unwrap()
            .contains("no url for fil_1")
    );
}

#[tokio::test]
async fn attachments_without_files_support_fail_the_run() {
    let harness = Harness::new(HashMap::new(), None);
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go" }),
            vec![att("fil_1", "spec.md")],
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Failed);
    assert!(harness.dispatch_order().await.is_empty());
}

#[tokio::test]
async fn runs_without_attachments_are_unaffected_by_files_support() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);
    assert_eq!(&harness.dispatch_order().await[..1], ["step:plan"]);
}

fn approve_req(run_id: &RunId) -> ApproveRequest {
    ApproveRequest {
        run_id: run_id.clone(),
        step_id: None,
        comment: None,
    }
}

#[tokio::test]
async fn gate_attachments_are_delivered_before_the_step_is_approved() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start("human-loop.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    harness.wait_waiting(&run_id).await;

    approvals::approve_step_with_attachments(
        harness.store.clone(),
        harness.scheduler.clone(),
        approve_req(&run_id),
        vec![att("fil_g", "fix.md")],
    )
    .await
    .unwrap();
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let invocations = harness.devkitd.invocations().await;
    let receive = invocations
        .iter()
        .position(|(tool, _, _)| tool == "inbox-fetch")
        .expect("the gate file was fetched");
    let implement = invocations
        .iter()
        .position(|(_, args, _)| args.get("step").and_then(|v| v.as_str()) == Some("implement"))
        .expect("implement ran");
    assert!(
        receive < implement,
        "file must arrive before the next step starts"
    );

    let args = &invocations[receive].1;
    assert_eq!(args["flow_run"], json!(run_id));
    assert_eq!(args["attachment_id"], "fil_g");
    assert_eq!(args["step"], "plan", "the gate step is recorded for audit");

    let record = harness.store.load_run(&run_id).await.unwrap();
    assert_eq!(record.attachments.len(), 1);
    assert_eq!(record.attachments[0].step_id.as_deref(), Some("plan"));

    let hooks = harness.store.list_hook_runs(&run_id).await.unwrap();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].step_id.as_deref(), Some("plan"));
    assert_eq!(hooks[0].status, HookStatus::Completed);
}

#[tokio::test]
async fn a_failed_gate_delivery_leaves_the_step_waiting_so_the_human_can_answer_again() {
    let harness = Harness::new(HashMap::new(), Some(FakeFileUrls::new().failing("fil_g")));
    let run_id = harness
        .start("human-loop.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    harness.wait_waiting(&run_id).await;

    let err = approvals::reject_step_with_attachments(
        harness.store.clone(),
        harness.scheduler.clone(),
        RejectRequest {
            run_id: run_id.clone(),
            step_id: None,
            feedback: "see attached".into(),
        },
        vec![att("fil_g", "fix.md")],
    )
    .await
    .unwrap_err();
    match err {
        ApprovalError::AttachmentDelivery(reason) => {
            assert!(
                reason.contains("fix.md"),
                "reason should name the file: {reason}"
            )
        }
        other => panic!("expected AttachmentDelivery, got {other:?}"),
    }

    // Nothing was resolved: still waiting, nothing recorded, no re-run.
    let record = harness.store.load_run(&run_id).await.unwrap();
    assert_eq!(record.phase, RunPhase::Running);
    assert!(
        record
            .latest_steps()
            .iter()
            .any(|s| s.run.step_id == "plan" && s.run.status == StepStatus::WaitingApproval)
    );
    assert!(record.attachments.is_empty());
    assert!(
        harness
            .devkitd
            .invocations()
            .await
            .iter()
            .all(|(tool, _, _)| tool != "inbox-fetch")
    );
    let hooks = harness.store.list_hook_runs(&run_id).await.unwrap();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].status, HookStatus::Failed);

    // The human answers again, without the file: it goes through.
    approvals::approve_step(
        harness.store.clone(),
        harness.scheduler.clone(),
        approve_req(&run_id),
    )
    .await
    .unwrap();
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);
}

#[tokio::test]
async fn gate_attachments_without_files_support_are_refused() {
    let harness = Harness::new(HashMap::new(), None);
    let run_id = harness
        .start("human-loop.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    harness.wait_waiting(&run_id).await;

    let err = approvals::approve_step_with_attachments(
        harness.store.clone(),
        harness.scheduler.clone(),
        approve_req(&run_id),
        vec![att("fil_g", "fix.md")],
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ApprovalError::AttachmentDelivery(_)));
}

// ---------------------------------------------------------------------------
// Step artifacts: what each agent run left behind, listed after the step.
// ---------------------------------------------------------------------------

const PLAN_DIR: &str = "20261118-130500-plan-claude";
const IMPL_DIR: &str = "20261118-130700-implement-claude";

/// What `scope-list` prints for a scope holding both runs.
fn scope_listing() -> Value {
    json!({
        "scope": "adhoc/demo",
        "artifacts": [],
        "inbox": [],
        "runs": [
            {
                "id": PLAN_DIR,
                "files": [
                    { "path": format!("history/{PLAN_DIR}/response.md"), "size": 2100, "mtime": 1763484300 },
                    { "path": format!("history/{PLAN_DIR}/stream.jsonl"), "size": 900, "mtime": 1763484299 }
                ],
                "output": [
                    { "path": format!("history/{PLAN_DIR}/output/PLAN.md"), "size": 5300, "mtime": 1763484290 }
                ]
            },
            { "id": IMPL_DIR, "files": [], "output": [] }
        ]
    })
}

/// agent-flow prints the run directory as its last stdout line.
fn run_dir_stdout(name: &str) -> Value {
    Value::String(format!("/shared/runs/adhoc/demo/history/{name}\n"))
}

fn artifact_scripts() -> HashMap<String, Script> {
    [
        (
            "plan".to_string(),
            Script::Succeed(run_dir_stdout(PLAN_DIR)),
        ),
        (
            "implement".to_string(),
            Script::Succeed(run_dir_stdout(IMPL_DIR)),
        ),
        ("scope-list".to_string(), Script::Succeed(scope_listing())),
    ]
    .into()
}

#[tokio::test]
async fn a_finished_step_has_its_files_listed_and_reported() {
    let harness = Harness::new(artifact_scripts(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go", "adhoc": "demo" }),
            Vec::new(),
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    // The listing is asked for exactly that step's run directory.
    let invocations = harness.devkitd.invocations().await;
    let listing_call = invocations
        .iter()
        .find(|(tool, _, _)| tool == "scope-list")
        .expect("scope-list was called");
    assert_eq!(listing_call.1["run"], PLAN_DIR);
    assert_eq!(
        listing_call.1["adhoc"], "demo",
        "scope inputs are passed by name"
    );

    // Stored on the step attempt: logs first, then outputs.
    let record = harness.store.load_run(&run_id).await.unwrap();
    let plan = record
        .steps
        .iter()
        .find(|s| s.run.step_id == "plan" && s.run.attempt == 1)
        .unwrap();
    let uris: Vec<&str> = plan.artifacts.iter().map(|a| a.uri.as_str()).collect();
    assert_eq!(
        uris,
        [
            format!("devkitd:history/{PLAN_DIR}/response.md"),
            format!("devkitd:history/{PLAN_DIR}/stream.jsonl"),
            format!("devkitd:history/{PLAN_DIR}/output/PLAN.md"),
        ]
    );
    assert_eq!(plan.artifacts[0].role, "log");
    assert_eq!(plan.artifacts[2].role, "output");
    assert_eq!(plan.artifacts[2].size, 5300);

    // Reported in the state snapshot, with the stream log pulled out.
    let snapshot = queries::flow_run_snapshot(harness.store.clone(), &run_id)
        .await
        .unwrap();
    let plan_snapshot = snapshot.steps.iter().find(|s| s.step_id == "plan").unwrap();
    assert_eq!(plan_snapshot.artifacts.len(), 3);
    assert_eq!(
        plan_snapshot.stream_log_ref.as_deref(),
        Some(format!("devkitd:history/{PLAN_DIR}/stream.jsonl").as_str())
    );

    // ...and in the step_completed event, so every attempt stays visible.
    let events = harness.store.unpushed_events(100).await.unwrap();
    let completed = events
        .iter()
        .find(|(_, e)| {
            e.step_id.as_deref() == Some("plan")
                && e.event_type == flowspec_app::ports::RunEventType::StepCompleted
        })
        .expect("step_completed event for plan");
    assert_eq!(completed.1.payload["attempt"], 1);
    assert_eq!(
        completed.1.payload["artifacts"].as_array().unwrap().len(),
        3
    );
}

#[tokio::test]
async fn a_listing_failure_never_changes_the_step_result() {
    let mut scripts = artifact_scripts();
    scripts.insert(
        "scope-list".into(),
        Script::Fail(DevkitdError::ToolError {
            stdout: String::new(),
            stderr: "scope not found".into(),
            exit_code: 1,
        }),
    );
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let record = harness.store.load_run(&run_id).await.unwrap();
    assert!(record.steps.iter().all(|s| s.artifacts.is_empty()));
    assert!(
        record
            .latest_steps()
            .iter()
            .all(|s| s.run.status == StepStatus::Completed)
    );
}

#[tokio::test]
async fn a_failed_step_still_lists_its_logs() {
    let mut scripts = artifact_scripts();
    scripts.insert(
        "plan".into(),
        Script::Fail(DevkitdError::ToolError {
            stdout: format!("/shared/runs/adhoc/demo/history/{PLAN_DIR}\n"),
            stderr: "agent exited 1".into(),
            exit_code: 1,
        }),
    );
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Failed);

    let record = harness.store.load_run(&run_id).await.unwrap();
    let plan = record
        .steps
        .iter()
        .find(|s| s.run.step_id == "plan")
        .unwrap();
    assert_eq!(plan.run.status, StepStatus::Failed);
    assert_eq!(
        plan.artifacts.len(),
        3,
        "logs of a failed run are still listed"
    );

    let events = harness.store.unpushed_events(100).await.unwrap();
    let failed = events
        .iter()
        .find(|(_, e)| {
            e.event_type == flowspec_app::ports::RunEventType::StepFailed
                && e.step_id.as_deref() == Some("plan")
        })
        .expect("step_failed event");
    assert!(
        failed.1.payload["reason"]
            .as_str()
            .unwrap()
            .contains("exit_code=1")
    );
    assert_eq!(failed.1.payload["attempt"], 1);
    assert_eq!(failed.1.payload["artifacts"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn without_files_support_nothing_is_listed() {
    let harness = Harness::new(artifact_scripts(), None);
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    assert!(
        harness
            .devkitd
            .invocations()
            .await
            .iter()
            .all(|(tool, _, _)| tool != "scope-list")
    );
    let record = harness.store.load_run(&run_id).await.unwrap();
    assert!(record.steps.iter().all(|s| s.artifacts.is_empty()));
}

// ---------------------------------------------------------------------------
// fetch_file: only files the runtime itself listed can be uploaded.
// ---------------------------------------------------------------------------

fn push_scripts() -> HashMap<String, Script> {
    let mut scripts = artifact_scripts();
    scripts.insert(
        "scope-push".into(),
        Script::Succeed(json!({
            "path": format!("history/{PLAN_DIR}/output/PLAN.md"),
            "size": 5300,
            "sha256": "cd".repeat(32),
            "gzip": true,
            "content_type": "text/markdown"
        })),
    );
    scripts
}

fn fetch_req(run_id: &RunId, attempt: u32, path: &str) -> files::FetchFileRequest {
    files::FetchFileRequest {
        run_id: run_id.clone(),
        file_id: "fil_out".into(),
        step_id: "plan".into(),
        attempt,
        path: path.into(),
    }
}

#[tokio::test]
async fn a_listed_path_is_uploaded_through_the_send_tool() {
    let harness = Harness::new(push_scripts(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start(
            "linear.yaml",
            json!({ "message": "go", "adhoc": "demo" }),
            Vec::new(),
        )
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let path = format!("history/{PLAN_DIR}/output/PLAN.md");
    let pushed = files::fetch_file(
        harness.store.clone(),
        harness.scheduler.clone(),
        fetch_req(&run_id, 1, &path),
    )
    .await
    .unwrap();
    assert_eq!(pushed.size, 5300);
    assert!(pushed.gzip);
    assert_eq!(pushed.content_type.as_deref(), Some("text/markdown"));

    let invocations = harness.devkitd.invocations().await;
    let push = invocations
        .iter()
        .find(|(tool, _, _)| tool == "scope-push")
        .expect("scope-push was called");
    assert_eq!(push.1["path"], path);
    assert_eq!(push.1["url"], "http://files.test/fil_out");
    assert_eq!(push.1["gzip"], "auto");
    assert_eq!(push.1["adhoc"], "demo", "scope inputs are passed by name");
}

#[tokio::test]
async fn an_unlisted_path_or_attempt_never_reaches_devkitd() {
    let harness = Harness::new(push_scripts(), Some(FakeFileUrls::new()));
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let listed = format!("history/{PLAN_DIR}/output/PLAN.md");
    for req in [
        fetch_req(&run_id, 1, "history/../../../etc/passwd"),
        fetch_req(&run_id, 1, &format!("history/{PLAN_DIR}/response")), // prefix of a listed file
        fetch_req(&run_id, 2, &listed),                                 // wrong attempt
    ] {
        let err = files::fetch_file(harness.store.clone(), harness.scheduler.clone(), req)
            .await
            .unwrap_err();
        assert!(
            matches!(err, files::FetchError::UnknownPath(_)),
            "got {err:?}"
        );
    }
    assert!(
        harness
            .devkitd
            .invocations()
            .await
            .iter()
            .all(|(tool, _, _)| tool != "scope-push")
    );
}

#[tokio::test]
async fn an_upload_failure_carries_the_tool_error() {
    let mut scripts = push_scripts();
    scripts.insert(
        "scope-push".into(),
        Script::Fail(DevkitdError::ToolError {
            stdout: String::new(),
            stderr: "path not allowed".into(),
            exit_code: 1,
        }),
    );
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));
    let run_id = harness
        .start("linear.yaml", json!({ "message": "go" }), Vec::new())
        .await;
    assert_eq!(harness.wait_not_running(&run_id).await, RunPhase::Completed);

    let err = files::fetch_file(
        harness.store.clone(),
        harness.scheduler.clone(),
        fetch_req(&run_id, 1, &format!("history/{PLAN_DIR}/output/PLAN.md")),
    )
    .await
    .unwrap_err();
    match err {
        files::FetchError::Upload(reason) => assert!(reason.contains("path not allowed")),
        other => panic!("expected Upload, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Reject re-run: resume the rejected attempt's own agent session.
// ---------------------------------------------------------------------------

/// Runs `human-loop.yaml` to its gate with a listing that reports `session`
/// for the plan run, rejects with `feedback`, and returns the args the second
/// plan attempt was dispatched with.
async fn reject_rerun_args(session: Value, feedback: &str, reject_with: &[(&str, &str)]) -> Value {
    let mut listing = scope_listing();
    if let Some(fields) = session.as_object() {
        for (k, v) in fields {
            listing["runs"][0][k] = v.clone();
        }
    }
    let mut scripts = artifact_scripts();
    scripts.insert("scope-list".to_string(), Script::Succeed(listing));
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));

    let mut flow = load_fixture("human-loop.yaml");
    if !reject_with.is_empty() {
        let plan = flow.steps.iter_mut().find(|s| s.id == "plan").unwrap();
        plan.reject_with = Some(
            reject_with
                .iter()
                .map(|(k, v)| (k.to_string(), json!(v)))
                .collect(),
        );
    }
    let run_id = start_flow_with_definition(
        harness.store.clone(),
        harness.scheduler.clone(),
        flow,
        StartFlowRequestBase {
            inputs: json!({ "message": "add a cache", "adhoc": "demo" }),
            trigger: Value::Null,
            idempotency_key: None,
            attachments: Vec::new(),
        },
    )
    .await
    .unwrap()
    .run_id;
    harness.wait_waiting(&run_id).await;

    approvals::reject_step(
        harness.store.clone(),
        harness.scheduler.clone(),
        RejectRequest {
            run_id: run_id.clone(),
            step_id: None,
            feedback: feedback.into(),
        },
    )
    .await
    .unwrap();
    harness.wait_waiting(&run_id).await;

    let invocations = harness.devkitd.invocations().await;
    invocations
        .iter()
        .find(|(_, args, _)| args["step"] == "plan" && args["attempt"] == "2")
        .expect("the plan step was dispatched again")
        .1
        .clone()
}

fn own_session() -> Value {
    json!({ "session_id": "ses-plan", "cli": "claude-code" })
}

#[tokio::test]
async fn a_reject_rerun_resumes_its_own_session_and_sends_only_the_feedback() {
    let args = reject_rerun_args(own_session(), "use Postgres", &[]).await;
    assert_eq!(args["session"], "continue");
    assert_eq!(args["session_id"], "ses-plan");
    assert_eq!(args["input"], "use Postgres");
}

#[tokio::test]
async fn a_reject_rerun_without_a_resumable_session_resends_the_task() {
    let full = "add a cache\n\nFeedback: use Postgres";
    let cases: [(Value, &[(&str, &str)]); 4] = [
        // The listing recorded no session.
        (json!({ "cli": "claude-code" }), &[]),
        // The session belongs to another cli than the re-run uses.
        (json!({ "session_id": "ses-plan", "cli": "opencode" }), &[]),
        (own_session(), &[("cli", "opencode")]),
        (own_session(), &[("session", "fresh")]),
    ];
    for (session, reject_with) in cases {
        let args = reject_rerun_args(session.clone(), "use Postgres", reject_with).await;
        assert_eq!(args["input"], full, "{session} {reject_with:?}");
        assert!(
            args.get("session_id").is_none(),
            "{session} {reject_with:?}"
        );
    }
}

#[tokio::test]
async fn a_session_id_in_reject_with_is_left_alone() {
    let args = reject_rerun_args(own_session(), "retry", &[("session_id", "mine")]).await;
    assert_eq!(args["session_id"], "mine");
    assert_eq!(args["input"], "add a cache\n\nFeedback: retry");
}

#[tokio::test]
async fn braces_in_the_feedback_reach_the_agent_verbatim() {
    let feedback = "drop {{ steps.<id>.feedback }} and {{ inputs.nope }}";
    let args = reject_rerun_args(own_session(), feedback, &[]).await;
    assert_eq!(args["input"], feedback);
    let args = reject_rerun_args(json!({}), feedback, &[]).await;
    assert_eq!(
        args["input"],
        format!("add a cache\n\nFeedback: {feedback}")
    );
}

/// `human-loop.yaml` where successive plan jobs behave as `plan` says.
async fn start_plan(plan: Vec<Script>, edit: impl FnOnce(&mut FlowDefinition)) -> (Harness, RunId) {
    let mut listing = scope_listing();
    listing["runs"][0]["session_id"] = json!("ses-plan");
    listing["runs"][0]["cli"] = json!("claude-code");
    let mut scripts = artifact_scripts();
    scripts.insert("plan".to_string(), Script::Sequence(plan));
    scripts.insert("scope-list".to_string(), Script::Succeed(listing));
    let harness = Harness::new(scripts, Some(FakeFileUrls::new()));
    let mut flow = load_fixture("human-loop.yaml");
    edit(&mut flow);
    let run_id = start_flow_with_definition(
        harness.store.clone(),
        harness.scheduler.clone(),
        flow,
        StartFlowRequestBase {
            inputs: json!({ "message": "add a cache", "adhoc": "demo" }),
            trigger: Value::Null,
            idempotency_key: None,
            attachments: Vec::new(),
        },
    )
    .await
    .unwrap()
    .run_id;
    (harness, run_id)
}

fn done() -> Script {
    Script::Succeed(run_dir_stdout(PLAN_DIR))
}

/// A failed agent-flow run: it still prints its run directory.
fn broke() -> Script {
    Script::Fail(DevkitdError::ToolError {
        stdout: format!("/shared/runs/adhoc/demo/history/{PLAN_DIR}\n"),
        stderr: "boom".into(),
        exit_code: 1,
    })
}

async fn reject(harness: &Harness, run_id: &RunId, feedback: &str) -> Result<(), ApprovalError> {
    approvals::reject_step(
        harness.store.clone(),
        harness.scheduler.clone(),
        RejectRequest {
            run_id: run_id.clone(),
            step_id: None,
            feedback: feedback.into(),
        },
    )
    .await
    .map(|_| ())
}

async fn retry(harness: &Harness, run_id: &RunId) {
    assert_eq!(harness.wait_not_running(run_id).await, RunPhase::Failed);
    harness
        .scheduler
        .retry_step(run_id.clone(), None, None)
        .await
        .unwrap();
}

/// The args the plan step's `attempt` was dispatched with.
async fn plan_args(harness: &Harness, attempt: &str) -> Value {
    let invocations = harness.devkitd.invocations().await;
    invocations
        .iter()
        .find(|(_, args, _)| args["step"] == "plan" && args["attempt"] == attempt)
        .unwrap_or_else(|| panic!("attempt {attempt} was not dispatched"))
        .1
        .clone()
}

const NOTE: &str = "Note: this is a new attempt because";

#[tokio::test]
async fn retrying_a_failed_first_attempt_starts_over() {
    let (harness, run_id) = start_plan(vec![broke(), done()], |_| {}).await;
    retry(&harness, &run_id).await;
    harness.wait_waiting(&run_id).await;

    let args = plan_args(&harness, "2").await;
    assert_eq!(args["input"], "add a cache");
    assert!(args.get("session_id").is_none());
}

#[tokio::test]
async fn retrying_a_later_attempt_resumes_it_with_its_message_and_one_note() {
    let (harness, run_id) = start_plan(vec![done(), broke(), broke(), done()], |_| {}).await;
    harness.wait_waiting(&run_id).await;
    reject(&harness, &run_id, "use Postgres").await.unwrap();
    retry(&harness, &run_id).await;
    retry(&harness, &run_id).await;
    harness.wait_waiting(&run_id).await;

    for attempt in ["3", "4"] {
        let args = plan_args(&harness, attempt).await;
        let input = args["input"].as_str().unwrap();
        assert!(
            input.starts_with(&format!("use Postgres\n\n{NOTE}")),
            "{input}"
        );
        assert_eq!(input.matches(NOTE).count(), 1);
        assert_eq!(args["session"], "continue");
        assert_eq!(args["session_id"], "ses-plan");
    }
}

#[tokio::test]
async fn an_automatic_retry_of_a_later_attempt_resumes_it_too() {
    let (harness, run_id) = start_plan(vec![done(), broke(), done()], |flow| {
        flow.steps[0].retries = 2;
    })
    .await;
    harness.wait_waiting(&run_id).await;
    reject(&harness, &run_id, "use Postgres").await.unwrap();
    harness.wait_waiting(&run_id).await;

    let args = plan_args(&harness, "3").await;
    assert!(args["input"].as_str().unwrap().contains(NOTE));
    assert_eq!(args["session_id"], "ses-plan");
}

#[tokio::test]
async fn a_retry_with_no_session_restarts_with_the_task_and_the_feedback() {
    let killed = Script::Fail(DevkitdError::Timeout);
    let (harness, run_id) = start_plan(vec![done(), killed, done()], |_| {}).await;
    harness.wait_waiting(&run_id).await;
    reject(&harness, &run_id, "use Postgres").await.unwrap();
    retry(&harness, &run_id).await;
    harness.wait_waiting(&run_id).await;

    let args = plan_args(&harness, "3").await;
    assert_eq!(args["input"], "add a cache\n\nFeedback: use Postgres");
    assert!(args.get("session_id").is_none());
}

#[tokio::test]
async fn an_empty_reject_of_a_continuing_step_is_refused() {
    let (harness, run_id) = start_plan(vec![done()], |_| {}).await;
    harness.wait_waiting(&run_id).await;

    let err = reject(&harness, &run_id, "  ").await.unwrap_err();
    assert!(matches!(err, ApprovalError::EmptyFeedback), "{err}");
    harness.wait_waiting(&run_id).await;
}

#[tokio::test]
async fn an_answer_that_cannot_be_applied_is_reported_and_leaves_the_step_waiting() {
    let (harness, run_id) = start_plan(vec![done()], |flow| {
        let mut broken = flow.steps[0].clone();
        broken.reject_input = Some("{{ steps.nope.output }}".into());
        flow.steps[0] = broken;
    })
    .await;
    harness.wait_waiting(&run_id).await;

    let err = reject(&harness, &run_id, "again").await.unwrap_err();
    assert!(matches!(err, ApprovalError::Dispatch(_)), "{err}");
    let record = harness.store.load_run(&run_id).await.unwrap();
    assert_eq!(
        record.latest_steps()[0].run.status,
        StepStatus::WaitingApproval
    );
    // Nothing claims the answer was taken.
    let events = harness.store.unpushed_events(100).await.unwrap();
    assert!(
        !events
            .iter()
            .any(|(_, e)| { e.event_type == flowspec_app::ports::RunEventType::ApprovalResolved })
    );
}
