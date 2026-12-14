use crate::ports::{
    AgentSession, AttachmentRef, Devkitd, FileUrls, FilesSettings, HookPhase as PortHookPhase,
    HookRunRecord, HookStatus, JobHandle, LivenessSink, Mutation, RunEventRecord, RunEventType,
    RunId, RunRecord, SchedulerConfig, StartRequest, StateStore, StepRecord, StoreError,
};
use crate::recovery::{RecoveryAction, RecoveryReason, recovery_plan};
use crate::wire::JobFailure;
use flowspec_domain::flow::dag::is_self_reject_loop;
use flowspec_domain::flow::schema::parse_duration;
use flowspec_domain::flow::types::{FlowDefinition, HookCall, Step, StepWith};
use flowspec_domain::run::types::{
    ApprovalStatus, Command, Event, HookPhase, RunPhase, StepActivation, StepStatus,
};
use flowspec_domain::run::{decide, derive};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex as TokioMutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Map of in-flight step wait tasks keyed by run + step + attempt.
type InflightMap = Arc<Mutex<HashMap<(RunId, String, u32), JoinHandle<()>>>>;
/// Map of in-flight hook batch tasks keyed by run + phase descriptor.
type HookInflightMap = Arc<Mutex<HashMap<(RunId, String), JoinHandle<()>>>>;

/// The imperative shell around the domain engine. `submit(run_id, event)` is the
/// only entry point for runtime events; it serializes all state transitions for
/// a given run and spawns the long-running step/hook tasks outside the lock.
#[derive(Clone)]
pub struct Scheduler {
    store: Arc<dyn StateStore>,
    devkitd: Arc<dyn Devkitd>,
    config: SchedulerConfig,
    locks: Arc<Mutex<HashMap<RunId, Arc<TokioMutex<()>>>>>,
    liveness: Arc<Mutex<HashMap<(RunId, String), Instant>>>,
    inflight: InflightMap,
    hook_inflight: HookInflightMap,
    deadlines: Arc<Mutex<HashMap<RunId, JoinHandle<()>>>>,
    shutdown: CancellationToken,
    /// Present only when the `files:` config block is set.
    files: Option<FilesRuntime>,
}

/// What the scheduler needs to move user files: which devkitd tools to call
/// and where to get a short-lived URL for each file.
#[derive(Clone)]
struct FilesRuntime {
    settings: FilesSettings,
    urls: Arc<dyn FileUrls>,
}

/// Wall-clock budget for one `receive_tool` call (devkitd enforces it; the
/// script itself caps the download at 300 s).
const RECEIVE_TIMEOUT_SECS: u64 = 330;

/// Wall-clock budget for one `send_tool` upload (the script caps curl at 300 s).
const PUSH_TIMEOUT_SECS: u64 = 330;

/// Wall-clock budget for one `list_tool` call. It only reads a directory.
const LIST_TIMEOUT_SECS: u64 = 60;

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("store error: {0}")]
    Store(#[from] crate::ports::StoreError),
    #[error("engine error: {0}")]
    Engine(String),
    #[error("runtime is shutting down")]
    ShuttingDown,
}

impl Scheduler {
    pub fn new(
        store: Arc<dyn StateStore>,
        devkitd: Arc<dyn Devkitd>,
        config: SchedulerConfig,
    ) -> Self {
        Self {
            store,
            devkitd,
            config,
            locks: Arc::new(Mutex::new(HashMap::new())),
            liveness: Arc::new(Mutex::new(HashMap::new())),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            hook_inflight: Arc::new(Mutex::new(HashMap::new())),
            deadlines: Arc::new(Mutex::new(HashMap::new())),
            shutdown: CancellationToken::new(),
            files: None,
        }
    }

    /// Enable file attachments: `settings` names the devkitd tools, `urls`
    /// mints the URL each download/upload uses. Without this a run that
    /// carries attachments fails at its `before_run` gate.
    pub fn with_files(mut self, settings: FilesSettings, urls: Arc<dyn FileUrls>) -> Self {
        self.files = Some(FilesRuntime { settings, urls });
        self
    }

    /// Submit an event for a run. All state transitions for the run serialize
    /// through a per-run mutex; spawned step/hook tasks never hold that mutex
    /// while waiting on devkitd.
    pub async fn submit(&self, run_id: RunId, event: Event) {
        if let Err(e) = self.try_submit(run_id.clone(), event).await
            && !matches!(e, SchedulerError::ShuttingDown)
        {
            tracing::error!(run_id = %run_id, "error processing event: {e}");
        }
    }

    /// Like `submit`, for a caller that has to know the event did not apply.
    pub async fn try_submit(&self, run_id: RunId, event: Event) -> Result<(), SchedulerError> {
        if self.shutdown.is_cancelled() {
            return Err(SchedulerError::ShuttingDown);
        }
        let lock = self.run_lock(&run_id);
        let guard = lock.lock().await;
        let follow_ons = self.run_locked_event(run_id.clone(), event).await?;
        drop(guard);
        for follow_on in follow_ons {
            Box::pin(self.submit(run_id.clone(), follow_on)).await;
        }
        Ok(())
    }

    /// Run a failed step of a failed run again, with the run's stored flow and
    /// inputs, and let the flow continue from it. `before_run` hooks are not
    /// repeated. `failed_attempt`, when given, makes a redelivered request a
    /// no-op. Returns the step id.
    pub async fn retry_step(
        &self,
        run_id: RunId,
        step_id: Option<String>,
        failed_attempt: Option<u32>,
    ) -> Result<String, RetryError> {
        if self.shutdown.is_cancelled() {
            return Err(RetryError::Dispatch("runtime is shutting down".into()));
        }
        // Checked under the run lock so two requests cannot both dispatch.
        let lock = self.run_lock(&run_id);
        let _guard = lock.lock().await;
        let mut record = self.store.load_run(&run_id).await?;

        if let (Some(step), Some(attempt)) = (&step_id, failed_attempt)
            && record
                .steps
                .iter()
                .any(|s| &s.run.step_id == step && s.run.attempt > attempt)
        {
            return Ok(step.clone());
        }
        if record.phase != RunPhase::Failed {
            return Err(RetryError::RunNotFailed(record.phase));
        }
        let failed: Vec<String> = record
            .latest_steps()
            .into_iter()
            .filter(|s| s.run.status == StepStatus::Failed)
            .map(|s| s.run.step_id.clone())
            .collect();
        let step_id = match step_id {
            Some(id) if failed.contains(&id) => id,
            Some(id) => return Err(RetryError::StepNotFailed(id)),
            None => match failed.as_slice() {
                [] => return Err(RetryError::NoFailedStep),
                [only] => only.clone(),
                _ => return Err(RetryError::AmbiguousStep),
            },
        };

        let event = Event::RetryRequested {
            step_id: step_id.clone(),
        };
        let now = SystemTime::now();
        let commands = decide(&record.definition, &record.run_state(), event.clone(), now)
            .map_err(|e| RetryError::Dispatch(e.to_string()))?;
        self.store
            .apply(
                &run_id,
                vec![
                    Mutation::SetRunPhase(RunPhase::Running),
                    Mutation::SetRunRetried(now),
                ],
            )
            .await?;
        record.phase = RunPhase::Running;
        record.retried_at = Some(now);
        if let Err(e) = self
            .drive_commands(run_id.clone(), event, record.clone(), commands)
            .await
        {
            // Don't leave a running run with nothing running in it.
            self.store
                .apply(&run_id, vec![Mutation::SetRunPhase(RunPhase::Failed)])
                .await?;
            return Err(RetryError::Dispatch(e.to_string()));
        }
        self.start_deadline_for_record(&record).await;
        Ok(step_id)
    }

    /// Recovery at boot: turn every persisted running run into ordinary events.
    pub async fn recover(&self) {
        let running = match self.store.runs_in_phase(RunPhase::Running).await {
            Ok(r) => r,
            Err(e) => {
                tracing::error!("recovery failed to load running runs: {e}");
                return;
            }
        };
        for action in recovery_plan(running) {
            match action {
                RecoveryAction::ReattachStep {
                    run_id,
                    step_id,
                    attempt,
                    job_id,
                } => {
                    self.spawn_reattach_task(run_id, step_id, attempt, job_id);
                }
                RecoveryAction::FailStep {
                    run_id,
                    step_id,
                    attempt: _,
                    reason,
                } => {
                    let reason = match reason {
                        RecoveryReason::Interrupted => "interrupted",
                    };
                    self.submit(
                        run_id,
                        Event::StepFailed {
                            step_id,
                            reason: reason.into(),
                        },
                    )
                    .await;
                }
                RecoveryAction::LeaveWaitingApproval { .. } => {}
                RecoveryAction::RecheckSubflow { .. } => {
                    // Deferred to Phase 6.
                }
                RecoveryAction::ReissueRunStarted { run_id } => {
                    // A run interrupted mid gating-hook (before any step row).
                    // Re-issue RunStarted so the engine re-emits the gating
                    // hooks and entry activations and the run makes progress.
                    self.submit(run_id, Event::RunStarted).await;
                }
            }
        }
        for record in self
            .store
            .runs_in_phase(RunPhase::Running)
            .await
            .unwrap_or_default()
        {
            self.start_deadline_for_record(&record).await;
        }
    }

    /// Graceful shutdown: stop accepting new events and abort in-flight wait
    /// tasks without cancelling their devkitd jobs. Recovery will re-attach on
    /// the next boot.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
        let mut inflight = self.inflight.lock().unwrap();
        for (_, handle) in inflight.drain() {
            handle.abort();
        }
        // Hook wait tasks hold no run lock either; abort them on shutdown too.
        // Their devkitd jobs are *not* cancelled — recovery re-drives the run.
        let mut hook_inflight = self.hook_inflight.lock().unwrap();
        for (_, handle) in hook_inflight.drain() {
            handle.abort();
        }
    }

    /// How long ago did we last receive a liveness pulse for this step?
    pub fn liveness_ago(&self, run_id: &RunId, step_id: &str) -> Option<Duration> {
        self.liveness
            .lock()
            .unwrap()
            .get(&(run_id.clone(), step_id.to_string()))
            .map(|t| t.elapsed())
    }

    /// Start the run-level deadline timer for a run that has a flow `timeout`.
    pub async fn start_deadline_for_run(&self, run_id: &RunId) {
        let record = match self.store.load_run(run_id).await {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(run_id = %run_id, "failed to load run for deadline: {e}");
                return;
            }
        };
        self.start_deadline_for_record(&record).await;
    }

    // ------------------------------------------------------------------
    // internal helpers
    // ------------------------------------------------------------------

    fn run_lock(&self, run_id: &RunId) -> Arc<TokioMutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        locks
            .entry(run_id.clone())
            .or_insert_with(|| Arc::new(TokioMutex::new(())))
            .clone()
    }

    async fn run_locked_event(
        &self,
        run_id: RunId,
        event: Event,
    ) -> Result<Vec<Event>, SchedulerError> {
        let record = self.store.load_run(&run_id).await?;
        if is_terminal(record.phase) {
            return Ok(vec![]);
        }
        let state = record.run_state();
        let mut commands = decide(&record.definition, &state, event.clone(), SystemTime::now())
            .map_err(|e| SchedulerError::Engine(e.to_string()))?;
        // Launch attachments are delivered as the tail of the `before_run`
        // batch. The engine only emits that batch when the flow declares
        // hooks, so a run with attachments but no hooks gets an empty one.
        if matches!(event, Event::RunStarted)
            && record.attachments.iter().any(|a| a.step_id.is_none())
            && !commands.iter().any(|c| {
                matches!(
                    c,
                    Command::RunHooks {
                        phase: HookPhase::BeforeRun,
                        ..
                    }
                )
            })
        {
            commands.insert(
                0,
                Command::RunHooks {
                    phase: HookPhase::BeforeRun,
                    hooks: Vec::new(),
                },
            );
        }
        // The record we just loaded is authoritative for this turn of the loop;
        // `drive_commands` consumes it directly rather than reloading.
        self.drive_commands(run_id, event, record, commands).await
    }

    async fn run_locked_commands(
        &self,
        run_id: RunId,
        event: Event,
        continuation: Vec<Command>,
    ) -> Result<Vec<Event>, SchedulerError> {
        // Continuation entry from a hook batch: reload so post-hook state
        // (apply mutations persisted between split and now) is fresh.
        let record = self.store.load_run(&run_id).await?;
        if is_terminal(record.phase) {
            return Ok(vec![]);
        }
        self.drive_commands(run_id, event, record, continuation)
            .await
    }

    async fn drive_commands(
        &self,
        run_id: RunId,
        event: Event,
        record: RunRecord,
        commands: Vec<Command>,
    ) -> Result<Vec<Event>, SchedulerError> {
        let (pre, hooks_continuation) = split_at_hooks(commands);
        let follow_ons = self.execute_commands(&run_id, &record, &event, pre).await?;
        if let Some(HooksContinuation { phase, hooks, tail }) = hooks_continuation {
            self.spawn_hook_batch(run_id, event, phase, hooks, tail);
            return Ok(vec![]);
        }
        Ok(follow_ons)
    }

    async fn execute_commands(
        &self,
        run_id: &RunId,
        record: &RunRecord,
        event: &Event,
        commands: Vec<Command>,
    ) -> Result<Vec<Event>, SchedulerError> {
        let mut follow_ons = Vec::new();
        let mut mutations = Vec::new();

        for cmd in commands {
            match cmd {
                Command::ActivateSteps(activations) => {
                    self.activate_steps(run_id, record, activations, &mut mutations)
                        .await?;
                }
                Command::WaitApproval { step_id } => {
                    let attempt = self.step_attempt(record, &step_id)?;
                    mutations.push(Mutation::SetStepStatus {
                        step_id,
                        attempt,
                        status: StepStatus::WaitingApproval,
                    });
                }
                Command::StartChildRun { step_id } => {
                    // Phase 3 stub: mark the subflow step failed and route.
                    let now = SystemTime::now();
                    mutations.push(Mutation::InsertStepRun(StepRecord {
                        run: flowspec_domain::run::types::StepRun {
                            step_id: step_id.clone(),
                            status: StepStatus::Running,
                            attempt: 1,
                            started_at: Some(now),
                            completed_at: None,
                            input_resolved: None,
                            output: None,
                            approval_status: None,
                            feedback: None,
                            approval_comment: None,
                            failure_reason: None,
                            child_run_id: None,
                        },
                        job_id: None,
                        with_resolved: None,
                        failure_detail: None,
                        artifacts: Vec::new(),
                        session: None,
                    }));
                    mutations.push(event_mutation(
                        RunEventType::StepWaitingOnSubflow,
                        Some(step_id.clone()),
                        Value::Null,
                    ));
                    follow_ons.push(Event::StepFailed {
                        step_id,
                        reason: "subflows not yet supported".into(),
                    });
                }
                Command::RunHooks { .. } => {
                    // Hooks are always split out and handled by spawn_hook_batch.
                }
                Command::CancelSteps(step_ids) => {
                    let now = SystemTime::now();
                    for step_id in step_ids {
                        let Some((attempt, job_id)) = record
                            .latest_steps()
                            .into_iter()
                            .find(|s| s.run.step_id == step_id && s.run.status.is_active())
                            .map(|s| (s.run.attempt, s.job_id.clone()))
                        else {
                            continue;
                        };
                        if let Some(job_id) = job_id {
                            if let Err(e) = self.devkitd.cancel(&JobHandle(job_id)).await {
                                tracing::warn!(run_id = %run_id, step_id = %step_id, "cancel failed: {e}");
                            }
                            self.abort_inflight(run_id, &step_id, attempt);
                        }
                        mutations.push(Mutation::SetStepStatus {
                            step_id: step_id.clone(),
                            attempt,
                            status: StepStatus::Cancelled,
                        });
                        mutations.push(Mutation::SetStepTimestamps {
                            step_id: step_id.clone(),
                            attempt,
                            started_at: None,
                            completed_at: Some(now),
                        });
                        self.clear_liveness(run_id, &step_id);
                    }
                }
                Command::MarkStepStatus { step_id, status } => {
                    let attempt = match self.step_attempt(record, &step_id) {
                        Ok(a) => a,
                        Err(_) if status == StepStatus::Skipped => {
                            // Engine can mark an un-activated branch (e.g. the
                            // unused on_failure path) as skipped. There is no
                            // active attempt to update, so just record it.
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    mutations.push(Mutation::SetStepStatus {
                        step_id: step_id.clone(),
                        attempt,
                        status,
                    });
                    if status.is_terminal() {
                        let now = SystemTime::now();
                        mutations.push(Mutation::SetStepTimestamps {
                            step_id: step_id.clone(),
                            attempt,
                            started_at: None,
                            completed_at: Some(now),
                        });
                        self.clear_liveness(run_id, &step_id);
                        if status == StepStatus::Cancelled {
                            self.abort_inflight(run_id, &step_id, attempt);
                        }
                    }
                    self.add_event_data(event, &step_id, attempt, &mut mutations);
                    if let Some(payload) = approval_resolved_payload(event, &step_id) {
                        mutations.push(event_mutation(
                            RunEventType::ApprovalResolved,
                            Some(step_id.clone()),
                            payload,
                        ));
                    }
                    match status {
                        StepStatus::WaitingApproval => {
                            mutations.push(event_mutation(
                                RunEventType::StepWaitingApproval,
                                Some(step_id.clone()),
                                serde_json::json!({
                                    "attempt": attempt,
                                    "output": step_completed_output(event, &step_id).unwrap_or(Value::Null),
                                    "artifacts": step_artifacts_json(record, &step_id, attempt),
                                }),
                            ));
                        }
                        StepStatus::Completed => {
                            mutations.push(event_mutation(
                                RunEventType::StepCompleted,
                                Some(step_id.clone()),
                                serde_json::json!({
                                    "attempt": attempt,
                                    "output": step_completed_output(event, &step_id).unwrap_or(Value::Null),
                                    "artifacts": step_artifacts_json(record, &step_id, attempt),
                                }),
                            ));
                        }
                        StepStatus::Failed | StepStatus::FailedRejected => {
                            let mut payload = step_failed_payload(event, &step_id)
                                .unwrap_or_else(|| serde_json::json!({}));
                            if let Value::Object(map) = &mut payload {
                                map.insert("attempt".into(), Value::from(attempt));
                                map.insert(
                                    "artifacts".into(),
                                    step_artifacts_json(record, &step_id, attempt),
                                );
                            }
                            mutations.push(event_mutation(
                                RunEventType::StepFailed,
                                Some(step_id.clone()),
                                payload,
                            ));
                        }
                        // Skipped/Cancelled: no dedicated event type in the
                        // platform's RunEventTypeSchema; the state snapshot
                        // (Step 3) already surfaces the status.
                        _ => {}
                    }
                }
                Command::MarkRunTerminal(phase) => {
                    mutations.push(Mutation::SetRunPhase(phase));
                    if phase == RunPhase::Cancelled {
                        mutations.push(Mutation::SetRunCancelled);
                    }
                    let event_type = match phase {
                        RunPhase::Completed => RunEventType::RunCompleted,
                        RunPhase::Failed => RunEventType::RunFailed,
                        RunPhase::Cancelled => RunEventType::RunCancelled,
                        RunPhase::Running => unreachable!("MarkRunTerminal never carries Running"),
                    };
                    mutations.push(event_mutation(event_type, None, Value::Null));
                    self.abort_deadline(run_id);
                }
            }
        }

        if !mutations.is_empty() {
            self.store.apply(run_id, mutations).await?;
        }
        Ok(follow_ons)
    }

    async fn activate_steps(
        &self,
        run_id: &RunId,
        record: &RunRecord,
        activations: Vec<StepActivation>,
        mutations: &mut Vec<Mutation>,
    ) -> Result<(), SchedulerError> {
        let now = SystemTime::now();
        let mut step_records = Vec::new();
        let mut tasks = Vec::new();

        for mut activation in activations {
            let step = record.definition.step(&activation.step_id).ok_or_else(|| {
                SchedulerError::Engine(format!("unknown step {}", activation.step_id))
            })?;
            let state = record.run_state();
            let ctx =
                flowspec_domain::template::build_context(&record.definition, &state, Value::Null);
            let resumed = activation
                .retry
                .then(|| resumed_retry(record, &activation))
                .flatten();
            if let Some((_, input)) = &resumed {
                activation.input = input.clone();
            } else if activation.retry {
                activation.input = restart_input(record, step, &ctx, &activation)?;
            }
            let (mut with_resolved, tool, timeout_seconds) = build_step_request(
                step,
                &ctx,
                &record.definition,
                &activation.input,
                &self.config,
                activation.reject_rerun,
            )?;
            // Name the session to resume. Persisted with the args, so a
            // re-attach after a restart reports the same one.
            if activation.reject_rerun
                && let Some(id) = resumable_session(
                    record,
                    step,
                    &ctx,
                    &self.config,
                    activation.attempt.saturating_sub(1),
                )
                && let Value::Object(ref mut map) = with_resolved
            {
                map.insert("session_id".to_string(), Value::String(id));
            }
            if let Some((args, _)) = resumed {
                with_resolved = args;
            }

            let mut args = with_resolved.clone();
            if let Value::Object(ref mut map) = args {
                map.insert(
                    "step".to_string(),
                    Value::String(activation.step_id.clone()),
                );
                map.insert(
                    "flow".to_string(),
                    Value::String(record.definition.name.clone()),
                );
                // FlowSpec run id + attempt: lets scripts scope per-run data
                // (e.g. received files). devkitd drops args a plugin doesn't
                // map, so this is safe for every tool.
                map.insert("flow_run".to_string(), Value::String(record.run_id.clone()));
                map.insert(
                    "attempt".to_string(),
                    Value::String(activation.attempt.to_string()),
                );
            }

            step_records.push(StepRecord {
                run: flowspec_domain::run::types::StepRun {
                    step_id: activation.step_id.clone(),
                    status: StepStatus::Running,
                    attempt: activation.attempt,
                    started_at: Some(now),
                    completed_at: None,
                    input_resolved: Some(activation.input.clone()),
                    output: None,
                    approval_status: None,
                    feedback: None,
                    approval_comment: None,
                    failure_reason: None,
                    child_run_id: None,
                },
                job_id: None,
                with_resolved: Some(with_resolved),
                failure_detail: None,
                artifacts: Vec::new(),
                session: None,
            });
            tasks.push((
                activation,
                StartRequest {
                    tool,
                    args,
                    timeout_seconds,
                },
            ));
        }

        for rec in step_records {
            mutations.push(event_mutation(
                RunEventType::StepActivated,
                Some(rec.run.step_id.clone()),
                Value::Null,
            ));
            mutations.push(Mutation::InsertStepRun(rec));
        }
        if !mutations.is_empty() {
            self.store.apply(run_id, std::mem::take(mutations)).await?;
        }

        for (activation, request) in tasks {
            self.spawn_step_task(run_id.clone(), activation, request);
        }
        Ok(())
    }

    fn add_event_data(
        &self,
        event: &Event,
        step_id: &str,
        attempt: u32,
        mutations: &mut Vec<Mutation>,
    ) {
        match event {
            Event::StepCompleted {
                step_id: ev_step,
                output,
            } if ev_step == step_id => {
                mutations.push(Mutation::SetStepOutput {
                    step_id: step_id.into(),
                    attempt,
                    output: output.clone(),
                });
            }
            Event::StepFailed {
                step_id: ev_step,
                reason,
            } if ev_step == step_id => {
                mutations.push(Mutation::SetStepFailure {
                    step_id: step_id.into(),
                    attempt,
                    reason: reason.clone(),
                });
            }
            Event::StepApproved {
                step_id: ev_step,
                comment,
            } if ev_step == step_id => {
                mutations.push(Mutation::SetApproval {
                    step_id: step_id.into(),
                    attempt,
                    approval_status: ApprovalStatus::Approved,
                    comment: comment.clone(),
                    feedback: None,
                });
            }
            Event::StepRejected {
                step_id: ev_step,
                feedback,
                ..
            } if ev_step == step_id => {
                mutations.push(Mutation::SetApproval {
                    step_id: step_id.into(),
                    attempt,
                    approval_status: ApprovalStatus::Rejected,
                    comment: None,
                    feedback: Some(feedback.clone()),
                });
            }
            _ => {}
        }
    }

    // ------------------------------------------------------------------
    // step execution
    // ------------------------------------------------------------------

    /// Whether rejecting `step_id` with `feedback` will resume the waiting
    /// attempt's own session -- decides what the engine sends as input.
    pub(crate) async fn continues_session(
        &self,
        run_id: &RunId,
        step_id: &str,
        feedback: &str,
    ) -> bool {
        let Ok(record) = self.store.load_run(run_id).await else {
            return false;
        };
        let Some(step) = record.definition.step(step_id) else {
            return false;
        };
        let mut state = record.run_state();
        let mut attempt = 0;
        if let Some(current) = state.step_mut(step_id) {
            attempt = current.attempt;
            // So a `reject_with` template can read it, as at dispatch.
            current.feedback = Some(feedback.to_string());
        }
        let ctx = flowspec_domain::template::build_context(&record.definition, &state, Value::Null);
        resumable_session(&record, step, &ctx, &self.config, attempt).is_some()
    }

    /// Whether rejecting `step_id` re-runs it in a continued conversation,
    /// resumable by id or not. Such a re-run needs a message to send.
    pub(crate) async fn reject_continues(&self, run_id: &RunId, step_id: &str) -> bool {
        let Ok(record) = self.store.load_run(run_id).await else {
            return false;
        };
        let Some(step) = record.definition.step(step_id) else {
            return false;
        };
        if !is_self_reject_loop(step) {
            return false;
        }
        let mut state = record.run_state();
        if let Some(current) = state.step_mut(step_id) {
            current.feedback = Some(String::new());
        }
        let ctx = flowspec_domain::template::build_context(&record.definition, &state, Value::Null);
        build_step_request(step, &ctx, &record.definition, "", &self.config, true).is_ok_and(
            |(args, _, _)| args.get("session").and_then(Value::as_str) == Some("continue"),
        )
    }

    fn spawn_step_task(&self, run_id: RunId, activation: StepActivation, request: StartRequest) {
        let scheduler = self.clone();
        let run_id_for_insert = run_id.clone();
        let step_id_for_insert = activation.step_id.clone();
        let attempt_for_insert = activation.attempt;
        let timeout_seconds = request.timeout_seconds;
        let handle = tokio::spawn(async move {
            let step_id = activation.step_id.clone();
            let attempt = activation.attempt;
            match scheduler.devkitd.start(request).await {
                Ok(handle) => {
                    if let Err(e) = scheduler
                        .store
                        .apply(
                            &run_id,
                            vec![
                                Mutation::SetJobId {
                                    step_id: step_id.clone(),
                                    attempt,
                                    job_id: Some(handle.0.clone()),
                                },
                                event_mutation(
                                    RunEventType::StepStarted,
                                    Some(step_id.clone()),
                                    Value::Null,
                                ),
                            ],
                        )
                        .await
                    {
                        tracing::error!(run_id = %run_id, step_id = %step_id, "failed to persist job_id: {e}");
                        scheduler.remove_inflight(&run_id, &step_id, attempt);
                        scheduler
                            .submit(
                                run_id,
                                Event::StepFailed {
                                    step_id,
                                    reason: "failed to persist job_id".into(),
                                },
                            )
                            .await;
                        return;
                    }
                    let liveness = scheduler.liveness_sink(run_id.clone(), step_id.clone());
                    // The deadline backstop gives devkitd extra grace (its own
                    // server-side timeout fires first) before the runtime
                    // force-cancels the job.
                    let deadline = timeout_seconds.map(|s| {
                        SystemTime::now()
                            + Duration::from_secs(s)
                            + Duration::from_secs(scheduler.config.deadline_margin_secs)
                    });
                    match scheduler.devkitd.wait(&handle, deadline, liveness).await {
                        Ok(out) => {
                            // List what the agent left behind *before* the
                            // completion event, so the event (and the state
                            // snapshot it triggers) already carries it.
                            scheduler
                                .record_step_artifacts(
                                    &run_id,
                                    &step_id,
                                    attempt,
                                    out.output.as_str(),
                                )
                                .await;
                            scheduler.remove_inflight(&run_id, &step_id, attempt);
                            scheduler
                                .submit(
                                    run_id,
                                    Event::StepCompleted {
                                        step_id,
                                        output: out.output,
                                    },
                                )
                                .await;
                        }
                        Err(e) => {
                            // A failed run still wrote logs worth listing.
                            scheduler
                                .record_step_artifacts(&run_id, &step_id, attempt, error_stdout(&e))
                                .await;
                            scheduler.remove_inflight(&run_id, &step_id, attempt);
                            // Write the structured detail while `e` is still
                            // live -- `Event::StepFailed` only carries the
                            // flattened string, and this is the last point
                            // that has the original `DevkitdError`.
                            let _ = scheduler
                                .store
                                .apply(
                                    &run_id,
                                    vec![Mutation::SetStepFailureDetail {
                                        step_id: step_id.clone(),
                                        attempt,
                                        detail: JobFailure::from(&e),
                                    }],
                                )
                                .await;
                            scheduler
                                .submit(
                                    run_id,
                                    Event::StepFailed {
                                        step_id,
                                        reason: format!("{e}"),
                                    },
                                )
                                .await;
                        }
                    }
                }
                Err(e) => {
                    scheduler.remove_inflight(&run_id, &step_id, attempt);
                    let _ = scheduler
                        .store
                        .apply(
                            &run_id,
                            vec![Mutation::SetStepFailureDetail {
                                step_id: step_id.clone(),
                                attempt,
                                detail: JobFailure::from(&e),
                            }],
                        )
                        .await;
                    scheduler
                        .submit(
                            run_id,
                            Event::StepFailed {
                                step_id,
                                reason: format!("start failed: {e}"),
                            },
                        )
                        .await;
                }
            }
        });
        self.insert_inflight(
            run_id_for_insert,
            step_id_for_insert,
            attempt_for_insert,
            handle,
        );
    }

    fn spawn_reattach_task(&self, run_id: RunId, step_id: String, attempt: u32, job_id: String) {
        let scheduler = self.clone();
        let run_id_for_insert = run_id.clone();
        let step_id_for_insert = step_id.clone();
        let handle = tokio::spawn(async move {
            let record = match scheduler.store.load_run(&run_id).await {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!(run_id = %run_id, "reattach load failed: {e}");
                    return;
                }
            };
            let step = match record.definition.step(&step_id) {
                Some(s) => s,
                None => {
                    tracing::error!(run_id = %run_id, "reattach unknown step {step_id}");
                    return;
                }
            };
            let state = record.run_state();
            let ctx =
                flowspec_domain::template::build_context(&record.definition, &state, Value::Null);
            let persisted = record
                .steps
                .iter()
                .find(|s| s.run.step_id == step_id && s.run.attempt == attempt);
            let input = persisted
                .and_then(|s| s.run.input_resolved.clone())
                .unwrap_or_default();
            // `build_step_request` is still needed for `timeout_seconds` (derived
            // from the step definition and config, not from state), but its args
            // are only a fallback: the persisted `with_resolved` is what the job
            // actually went out with, and recomputing cannot reproduce a
            // per-attempt decision like `reject_rerun`. Same reason `input` is
            // read back from `input_resolved` rather than re-resolved.
            let (rebuilt_args, _tool, timeout_seconds) = match build_step_request(
                step,
                &ctx,
                &record.definition,
                &input,
                &scheduler.config,
                false,
            ) {
                Ok(x) => x,
                Err(e) => {
                    tracing::error!(run_id = %run_id, "reattach request build failed: {e}");
                    return;
                }
            };
            let mut args = persisted
                .and_then(|s| s.with_resolved.clone())
                .unwrap_or(rebuilt_args);
            if let Value::Object(ref mut map) = args {
                map.insert("step".to_string(), Value::String(step_id.clone()));
                map.insert(
                    "flow".to_string(),
                    Value::String(record.definition.name.clone()),
                );
            }
            let liveness = scheduler.liveness_sink(run_id.clone(), step_id.clone());
            let deadline = timeout_seconds.map(|s| SystemTime::now() + Duration::from_secs(s));
            let handle = JobHandle(job_id);
            match scheduler.devkitd.wait(&handle, deadline, liveness).await {
                Ok(out) => {
                    scheduler
                        .record_step_artifacts(&run_id, &step_id, attempt, out.output.as_str())
                        .await;
                    scheduler
                        .submit(
                            run_id,
                            Event::StepCompleted {
                                step_id,
                                output: out.output,
                            },
                        )
                        .await;
                }
                Err(e) => {
                    scheduler
                        .record_step_artifacts(&run_id, &step_id, attempt, error_stdout(&e))
                        .await;
                    scheduler
                        .submit(
                            run_id,
                            Event::StepFailed {
                                step_id,
                                reason: format!("{e}"),
                            },
                        )
                        .await;
                }
            }
        });
        self.insert_inflight(run_id_for_insert, step_id_for_insert, attempt, handle);
    }

    // ------------------------------------------------------------------
    // hook execution
    // ------------------------------------------------------------------

    fn spawn_hook_batch(
        &self,
        run_id: RunId,
        event: Event,
        phase: HookPhase,
        hooks: Vec<HookCall>,
        continuation: Vec<Command>,
    ) {
        let scheduler = self.clone();
        let key = hook_phase_key(&phase);
        let run_id_for_inflight = run_id.clone();
        let key_for_inflight = key.clone();
        let key_for_remove = key.clone();
        let run_id_for_remove = run_id.clone();
        let handle = tokio::spawn(async move {
            let mut failure: Option<(String, String)> = None;
            for hook in hooks {
                if let Err(e) = scheduler
                    .run_hook(run_id.clone(), phase.clone(), hook.clone())
                    .await
                {
                    let reason = format!("{e}");
                    // Does this failure abort the batch?
                    let aborts = match &phase {
                        // before_run gates the run: a failing hook aborts the
                        // gate unless `always_continue` says otherwise (audit-
                        // only failure, the gate lets the continuation through).
                        HookPhase::BeforeRun => !hook.always_continue,
                        // per-step gates route the step as failed on the first
                        // hook that fails; siblings are not run.
                        HookPhase::BeforeStep { .. } | HookPhase::AfterStep { .. } => true,
                        // after_run is pure audit on an already-decided terminal
                        // phase: each hook runs independently; failures never
                        // abort the batch (and the continuation must still drive
                        // `MarkRunTerminal`).
                        HookPhase::AfterRun => false,
                    };
                    if aborts {
                        failure = Some((hook.hook.clone(), reason));
                        break;
                    }
                    // Run already recorded the failure in `hook_runs`; keep
                    // going so the gate / portal can still drive the continuation.
                }
            }
            // Launch attachments are the last items of the before_run batch:
            // after the flow's own hooks (create-feature builds the worktree
            // the inbox lives in), before the first step.
            if failure.is_none() && matches!(phase, HookPhase::BeforeRun) {
                failure = scheduler.deliver_launch_attachments(&run_id).await;
            }
            scheduler
                .hook_batch_finished(run_id, phase, failure, continuation, event)
                .await;
            // Self-unregister from the in-flight map once the batch (and any
            // continuation it spawned synchronously) is fully drained. Aborted
            // by shutdown() before reaching here; the map is drained there too.
            scheduler.remove_hook_inflight(&run_id_for_remove, &key_for_remove);
        });
        self.insert_hook_inflight(run_id_for_inflight, key_for_inflight, handle);
    }

    async fn run_hook(
        &self,
        run_id: RunId,
        phase: HookPhase,
        hook: HookCall,
    ) -> Result<Value, crate::ports::DevkitdError> {
        let store = self.store.clone();
        let devkitd = self.devkitd.clone();
        let started_at = SystemTime::now();
        let step_id = match &phase {
            HookPhase::BeforeStep { step_id } | HookPhase::AfterStep { step_id } => {
                Some(step_id.clone())
            }
            _ => None,
        };
        let record = store
            .load_run(&run_id)
            .await
            .map_err(|_| crate::ports::DevkitdError::Interrupted)?;
        let state = record.run_state();
        let attempt = step_id.as_deref().and_then(|s| record.latest_attempt(s));
        // Every exit from here on -- however early -- funnels through this
        // one closure so a hook that fails before `devkitd.start` (a bad
        // template, an unreachable devkitd) still gets a `hook_runs` row.
        // Previously those two paths `?`-ed straight out of `run_hook` with
        // no row written at all: the worst case for a tool meant to explain
        // *why* a hook failed.
        let record_failure = |args_resolved: Option<Value>,
                              job_id: Option<String>,
                              e: &crate::ports::DevkitdError| {
            tracing::warn!(run_id = %run_id, hook = %hook.hook, "hook failed: {e}");
            Mutation::RecordHookRun(HookRunRecord {
                hook: hook.hook.clone(),
                phase: map_hook_phase(&phase),
                step_id: step_id.clone(),
                attempt,
                status: HookStatus::Failed,
                started_at,
                completed_at: Some(SystemTime::now()),
                args_resolved,
                output_ref: None,
                failure_reason: Some(e.to_string()),
                failure_detail: Some(JobFailure::from(e)),
                job_id,
            })
        };

        let ctx = flowspec_domain::template::build_context(&record.definition, &state, Value::Null);
        let args_value = Value::Object(
            hook.args
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let args_resolved =
            match flowspec_domain::template::resolve_value(&args_value, &ctx, &hook.hook) {
                Ok(v) => v,
                Err(e) => {
                    let e = crate::ports::DevkitdError::ToolError {
                        stdout: String::new(),
                        stderr: e.to_string(),
                        exit_code: 1,
                    };
                    let _ = store
                        .apply(&run_id, vec![record_failure(None, None, &e)])
                        .await;
                    return Err(e);
                }
            };
        let timeout_seconds = hook.timeout.as_ref().and_then(|s| parse_duration(s));
        let handle = match devkitd
            .start(StartRequest {
                tool: hook.hook.clone(),
                args: args_resolved.clone(),
                timeout_seconds,
            })
            .await
        {
            Ok(h) => h,
            Err(e) => {
                let _ = store
                    .apply(&run_id, vec![record_failure(Some(args_resolved), None, &e)])
                    .await;
                return Err(e);
            }
        };
        let noop_liveness: LivenessSink = Arc::new(|| {});
        let deadline = timeout_seconds.map(|s| SystemTime::now() + Duration::from_secs(s));
        let result = devkitd.wait(&handle, deadline, noop_liveness).await;
        let status = match &result {
            Ok(_) => HookStatus::Completed,
            Err(_) => HookStatus::Failed,
        };
        if let Err(e) = &result {
            tracing::warn!(run_id = %run_id, hook = %hook.hook, "hook failed: {e}");
        }
        let completed_at = SystemTime::now();
        let hook_record = HookRunRecord {
            hook: hook.hook.clone(),
            phase: map_hook_phase(&phase),
            step_id,
            attempt,
            status,
            started_at,
            completed_at: Some(completed_at),
            args_resolved: Some(args_resolved),
            output_ref: None,
            failure_reason: result.as_ref().err().map(|e| e.to_string()),
            failure_detail: result.as_ref().err().map(JobFailure::from),
            job_id: Some(handle.0.clone()),
        };
        let _ = store
            .apply(&run_id, vec![Mutation::RecordHookRun(hook_record)])
            .await;
        result.map(|out| out.output)
    }

    /// After a `cli` step ends, list the files its agent run left on the
    /// devkitd host and store them on the step attempt. `stdout` is the
    /// executor's stdout (agent-flow/agent-run print the run directory as
    /// their last line). Best effort by design: any problem is a warning and
    /// the step result is never affected.
    async fn record_step_artifacts(
        &self,
        run_id: &RunId,
        step_id: &str,
        attempt: u32,
        stdout: Option<&str>,
    ) {
        let Some(files) = &self.files else {
            return;
        };
        let Some(run_name) = stdout.and_then(run_dir_name) else {
            tracing::debug!(run_id = %run_id, step_id, "no run directory in step stdout; nothing to list");
            return;
        };
        let record = match self.store.load_run(run_id).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(run_id = %run_id, step_id, "artifact listing: could not load run: {e}");
                return;
            }
        };
        let mut args = match &record.inputs {
            Value::Object(map) => map.clone(),
            _ => serde_json::Map::new(),
        };
        args.insert("run".into(), Value::String(run_name.clone()));

        let handle = match self
            .devkitd
            .start(StartRequest {
                tool: files.settings.list_tool.clone(),
                args: Value::Object(args),
                timeout_seconds: Some(LIST_TIMEOUT_SECS),
            })
            .await
        {
            Ok(h) => h,
            Err(e) => {
                tracing::warn!(run_id = %run_id, step_id, "artifact listing failed to start: {e}");
                return;
            }
        };
        let noop_liveness: LivenessSink = Arc::new(|| {});
        let deadline = SystemTime::now()
            + Duration::from_secs(LIST_TIMEOUT_SECS + self.config.deadline_margin_secs);
        let listing = match self
            .devkitd
            .wait(&handle, Some(deadline), noop_liveness)
            .await
        {
            Ok(out) => out.output,
            Err(e) => {
                tracing::warn!(run_id = %run_id, step_id, "artifact listing failed: {e}");
                return;
            }
        };
        let mut mutations = vec![Mutation::SetStepArtifacts {
            step_id: step_id.to_string(),
            attempt,
            artifacts: parse_scope_listing(&listing, &run_name),
        }];
        if let Some(session) = parse_run_session(&listing, &run_name) {
            mutations.push(Mutation::SetStepSession {
                step_id: step_id.to_string(),
                attempt,
                session,
            });
        }
        if let Err(e) = self.store.apply(run_id, mutations).await {
            tracing::warn!(run_id = %run_id, step_id, "could not store step artifacts: {e}");
        }
    }

    /// Upload one file the agent produced to a platform-provided URL through
    /// `send_tool`. The caller has already checked that `path` is one the
    /// runtime itself listed (`files::fetch_file`); the script enforces its
    /// own whitelist too. The error string is what the user will see.
    pub async fn push_file(
        &self,
        record: &RunRecord,
        file_id: &str,
        path: &str,
    ) -> Result<crate::wire::PushedFile, String> {
        let Some(files) = &self.files else {
            return Err("this runtime has no files support (set the `files:` config block)".into());
        };
        let url = files
            .urls
            .url_for(record, file_id)
            .await
            .map_err(|e| e.to_string())?;
        let mut args = match &record.inputs {
            Value::Object(map) => map.clone(),
            _ => serde_json::Map::new(),
        };
        args.insert("path".into(), Value::String(path.to_string()));
        args.insert("url".into(), Value::String(url));
        args.insert("gzip".into(), Value::String("auto".into()));

        let tool = files.settings.send_tool.clone();
        let handle = self
            .devkitd
            .start(StartRequest {
                tool: tool.clone(),
                args: Value::Object(args),
                timeout_seconds: Some(PUSH_TIMEOUT_SECS),
            })
            .await
            .map_err(|e| e.to_string())?;
        let noop_liveness: LivenessSink = Arc::new(|| {});
        let deadline = SystemTime::now()
            + Duration::from_secs(PUSH_TIMEOUT_SECS + self.config.deadline_margin_secs);
        let out = self
            .devkitd
            .wait(&handle, Some(deadline), noop_liveness)
            .await
            .map_err(|e| e.to_string())?;
        crate::wire::PushedFile::from_scope_push(&out.output)
            .ok_or_else(|| format!("unexpected {tool} output: {}", out.output))
    }

    /// Deliver every launch attachment (`step_id: None`) of the run, in
    /// order, stopping at the first failure. Returns `(tool, reason)` in the
    /// shape `hook_batch_finished` expects, or `None` when all arrived (or
    /// there was nothing to deliver).
    async fn deliver_launch_attachments(&self, run_id: &RunId) -> Option<(String, String)> {
        let record = match self.store.load_run(run_id).await {
            Ok(r) => r,
            Err(e) => return Some(("attachments".into(), format!("could not load run: {e}"))),
        };
        let pending: Vec<AttachmentRef> = record
            .attachments
            .iter()
            .filter(|a| a.step_id.is_none())
            .cloned()
            .collect();
        if pending.is_empty() {
            return None;
        }
        let Some(files) = &self.files else {
            return Some((
                "attachments".into(),
                "run has attachments but this runtime has no files support (set the `files:` config block)".into(),
            ));
        };
        for att in &pending {
            if let Err(reason) = self
                .deliver_attachment(&record, files, att, PortHookPhase::BeforeRun)
                .await
            {
                return Some((files.settings.receive_tool.clone(), reason));
            }
        }
        None
    }

    /// Deliver files attached while answering a human gate. Called by the
    /// approvals use case *before* the decision is applied, so on failure the
    /// step simply stays `waiting_approval` and the human can answer again.
    /// The attachments are recorded on the run only once all have arrived.
    pub async fn deliver_gate_attachments(
        &self,
        run_id: &RunId,
        step_id: &str,
        attachments: &[AttachmentRef],
    ) -> Result<(), String> {
        if attachments.is_empty() {
            return Ok(());
        }
        let Some(files) = &self.files else {
            return Err("this runtime has no files support (set the `files:` config block)".into());
        };
        let record = self
            .store
            .load_run(run_id)
            .await
            .map_err(|e| format!("could not load run: {e}"))?;
        let staged: Vec<AttachmentRef> = attachments
            .iter()
            .map(|a| AttachmentRef {
                step_id: Some(step_id.to_string()),
                ..a.clone()
            })
            .collect();
        for att in &staged {
            self.deliver_attachment(&record, files, att, PortHookPhase::BeforeStep)
                .await?;
        }
        self.store
            .apply(run_id, vec![Mutation::AddAttachments(staged)])
            .await
            .map_err(|e| format!("could not record attachments: {e}"))?;
        Ok(())
    }

    /// Fetch one attachment into the inbox through `receive_tool`. Always
    /// leaves a `hook_runs` row (success or failure) so the outcome is visible
    /// in `get_run_status`. The error string names the file.
    async fn deliver_attachment(
        &self,
        record: &RunRecord,
        files: &FilesRuntime,
        att: &AttachmentRef,
        phase: PortHookPhase,
    ) -> Result<(), String> {
        let started_at = SystemTime::now();
        let tool = files.settings.receive_tool.clone();
        let mut args = receive_args(&record.inputs, &record.run_id, att);
        // The signed URL is a credential for its lifetime: never persist it.
        let mut redacted = args.clone();
        redacted.insert("url".into(), Value::String("<redacted>".into()));
        let args_resolved = Value::Object(redacted);

        let hook_row = |status: HookStatus,
                        job_id: Option<String>,
                        error: Option<&crate::ports::DevkitdError>,
                        reason: Option<String>| {
            Mutation::RecordHookRun(HookRunRecord {
                hook: tool.clone(),
                phase,
                step_id: att.step_id.clone(),
                attempt: att
                    .step_id
                    .as_deref()
                    .and_then(|s| record.latest_attempt(s)),
                status,
                started_at,
                completed_at: Some(SystemTime::now()),
                args_resolved: Some(args_resolved.clone()),
                output_ref: None,
                failure_reason: reason,
                failure_detail: error.map(JobFailure::from),
                job_id,
            })
        };

        let url = match files.urls.url_for(record, &att.id).await {
            Ok(u) => u,
            Err(e) => {
                let reason = format!("attachment '{}': {e}", att.name);
                tracing::warn!(run_id = %record.run_id, "{reason}");
                let _ = self
                    .store
                    .apply(
                        &record.run_id,
                        vec![hook_row(
                            HookStatus::Failed,
                            None,
                            None,
                            Some(reason.clone()),
                        )],
                    )
                    .await;
                return Err(reason);
            }
        };
        args.insert("url".into(), Value::String(url));

        let handle = match self
            .devkitd
            .start(StartRequest {
                tool: tool.clone(),
                args: Value::Object(args),
                timeout_seconds: Some(RECEIVE_TIMEOUT_SECS),
            })
            .await
        {
            Ok(h) => h,
            Err(e) => {
                let reason = format!("attachment '{}': {e}", att.name);
                tracing::warn!(run_id = %record.run_id, "{reason}");
                let _ = self
                    .store
                    .apply(
                        &record.run_id,
                        vec![hook_row(
                            HookStatus::Failed,
                            None,
                            Some(&e),
                            Some(reason.clone()),
                        )],
                    )
                    .await;
                return Err(reason);
            }
        };
        let noop_liveness: LivenessSink = Arc::new(|| {});
        let deadline = SystemTime::now()
            + Duration::from_secs(RECEIVE_TIMEOUT_SECS + self.config.deadline_margin_secs);
        match self
            .devkitd
            .wait(&handle, Some(deadline), noop_liveness)
            .await
        {
            Ok(_) => {
                let _ = self
                    .store
                    .apply(
                        &record.run_id,
                        vec![hook_row(
                            HookStatus::Completed,
                            Some(handle.0.clone()),
                            None,
                            None,
                        )],
                    )
                    .await;
                Ok(())
            }
            Err(e) => {
                let reason = format!("attachment '{}': {e}", att.name);
                tracing::warn!(run_id = %record.run_id, "{reason}");
                let _ = self
                    .store
                    .apply(
                        &record.run_id,
                        vec![hook_row(
                            HookStatus::Failed,
                            Some(handle.0.clone()),
                            Some(&e),
                            Some(reason.clone()),
                        )],
                    )
                    .await;
                Err(reason)
            }
        }
    }

    async fn hook_batch_finished(
        &self,
        run_id: RunId,
        phase: HookPhase,
        failure: Option<(String, String)>,
        continuation: Vec<Command>,
        event: Event,
    ) {
        match (&phase, failure) {
            (HookPhase::BeforeRun, Some((hook, reason))) => {
                // The reason is not lost here -- `run_hook` already wrote it
                // (with full structured detail) to `hook_runs` before this
                // was ever called. This just makes it visible without a
                // `get_run_status`/`list_hook_runs` round trip.
                tracing::warn!(run_id = %run_id, hook = %hook, "before_run hook failed, run marked failed: {reason}");
                let lock = self.run_lock(&run_id);
                let _guard = lock.lock().await;
                let _ = self
                    .store
                    .apply(
                        &run_id,
                        vec![
                            Mutation::SetRunPhase(RunPhase::Failed),
                            event_mutation(
                                RunEventType::RunFailed,
                                None,
                                serde_json::json!({ "reason": reason }),
                            ),
                        ],
                    )
                    .await;
                self.abort_deadline(&run_id);
            }
            (HookPhase::BeforeStep { step_id }, Some((_, reason)))
            | (HookPhase::AfterStep { step_id }, Some((_, reason))) => {
                self.submit(
                    run_id,
                    Event::StepFailed {
                        step_id: step_id.clone(),
                        reason,
                    },
                )
                .await;
            }
            // AfterRun failure is audit-only in the sense that it doesn't flip
            // the run phase itself -- the engine already decided the terminal
            // phase. But the continuation (which applies `MarkRunTerminal`)
            // must still be driven, or the run would be stuck `Running` after a
            // failing post-completion hook. Falling through to the catch-all
            // below does exactly that.
            _ => {
                let lock = self.run_lock(&run_id);
                let guard = lock.lock().await;
                let follow_ons = match self
                    .run_locked_commands(run_id.clone(), event.clone(), continuation)
                    .await
                {
                    Ok(f) => f,
                    Err(e) => {
                        tracing::error!(run_id = %run_id, "hook continuation failed: {e}");
                        return;
                    }
                };
                drop(guard);
                for follow_on in follow_ons {
                    self.submit(run_id.clone(), follow_on).await;
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // deadlines and liveness bookkeeping
    // ------------------------------------------------------------------

    async fn start_deadline_for_record(&self, record: &RunRecord) {
        let Some(timeout_str) = &record.definition.timeout else {
            return;
        };
        let Some(secs) = parse_duration(timeout_str.as_str()) else {
            return;
        };
        let started = record.retried_at.unwrap_or(record.created_at);
        let deadline = started + Duration::from_secs(secs);
        let now = SystemTime::now();
        let delay = deadline.duration_since(now).unwrap_or(Duration::ZERO);
        let run_id = record.run_id.clone();
        let scheduler = self.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if !scheduler.shutdown.is_cancelled() {
                scheduler.submit(run_id, Event::RunDeadlineExceeded).await;
            }
        });
        self.deadlines
            .lock()
            .unwrap()
            .insert(record.run_id.clone(), handle);
    }

    fn abort_deadline(&self, run_id: &RunId) {
        if let Some(handle) = self.deadlines.lock().unwrap().remove(run_id) {
            handle.abort();
        }
    }

    fn liveness_sink(&self, run_id: RunId, step_id: String) -> LivenessSink {
        let liveness = self.liveness.clone();
        Arc::new(move || {
            liveness
                .lock()
                .unwrap()
                .insert((run_id.clone(), step_id.clone()), Instant::now());
        })
    }

    fn clear_liveness(&self, run_id: &RunId, step_id: &str) {
        self.liveness
            .lock()
            .unwrap()
            .remove(&(run_id.clone(), step_id.to_string()));
    }

    // ------------------------------------------------------------------
    // in-flight task bookkeeping
    // ------------------------------------------------------------------

    fn insert_inflight(
        &self,
        run_id: RunId,
        step_id: String,
        attempt: u32,
        handle: JoinHandle<()>,
    ) {
        self.inflight
            .lock()
            .unwrap()
            .insert((run_id, step_id, attempt), handle);
    }

    fn remove_inflight(&self, run_id: &RunId, step_id: &str, attempt: u32) {
        self.inflight
            .lock()
            .unwrap()
            .remove(&(run_id.clone(), step_id.to_string(), attempt));
    }

    fn abort_inflight(&self, run_id: &RunId, step_id: &str, attempt: u32) {
        if let Some(handle) =
            self.inflight
                .lock()
                .unwrap()
                .remove(&(run_id.clone(), step_id.to_string(), attempt))
        {
            handle.abort();
        }
    }

    fn insert_hook_inflight(&self, run_id: RunId, key: String, handle: JoinHandle<()>) {
        self.hook_inflight
            .lock()
            .unwrap()
            .insert((run_id, key), handle);
    }

    fn remove_hook_inflight(&self, run_id: &RunId, key: &str) {
        self.hook_inflight
            .lock()
            .unwrap()
            .remove(&(run_id.clone(), key.to_string()));
    }

    // ------------------------------------------------------------------
    // run record helpers
    // ------------------------------------------------------------------

    fn step_attempt(&self, record: &RunRecord, step_id: &str) -> Result<u32, SchedulerError> {
        record
            .latest_steps()
            .into_iter()
            .find(|s| s.run.step_id == step_id)
            .map(|s| s.run.attempt)
            .ok_or_else(|| SchedulerError::Engine(format!("step {step_id} not found")))
    }
}

/// Builds a `Mutation::AppendEvent` for the platform run-event outbox.
/// `timestamp` is always "now" -- events are pushed live, never backdated.
fn event_mutation(event_type: RunEventType, step_id: Option<String>, payload: Value) -> Mutation {
    Mutation::AppendEvent(RunEventRecord {
        event_type,
        step_id,
        timestamp: SystemTime::now(),
        payload,
    })
}

/// The step's output, for `step_completed`/`step_waiting_approval` event
/// payloads -- `None` unless `event` is the `StepCompleted` that triggered
/// this status transition for `step_id`.
/// The stdout of a failed tool call, when there is one (only `ToolError`
/// carries it). Used to recover the run directory of a failed agent run.
fn error_stdout(e: &crate::ports::DevkitdError) -> Option<&str> {
    match e {
        crate::ports::DevkitdError::ToolError { stdout, .. } => Some(stdout.as_str()),
        _ => None,
    }
}

/// The run directory's name (`<ts>-<label>`) from an executor's stdout:
/// the last non-empty line is a path, and its final component is the name.
/// `None` when stdout is empty or the name is not a plain component.
fn run_dir_name(stdout: &str) -> Option<String> {
    let line = stdout
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())?;
    let name = line.trim_end_matches('/').rsplit('/').next()?;
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        && name.chars().next().is_some_and(|c| c.is_ascii_digit());
    valid.then(|| name.to_string())
}

fn listed_run<'a>(listing: &'a Value, run_name: &str) -> Option<&'a Value> {
    listing
        .get("runs")
        .and_then(|r| r.as_array())?
        .iter()
        .find(|r| r.get("id").and_then(|i| i.as_str()) == Some(run_name))
}

/// The session `scope-list` reports for a run, if it recorded one.
fn parse_run_session(listing: &Value, run_name: &str) -> Option<AgentSession> {
    let run = listed_run(listing, run_name)?;
    let field = |key: &str| {
        run.get(key)
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    };
    Some(AgentSession {
        id: field("session_id")?,
        cli: field("cli")?,
    })
}

/// Turn `scope-list`'s JSON into artifacts for run `run_name`: the run's
/// top-level files are `log`s, everything under its `output/` is `output`.
/// Paths in the listing are already relative to the feature scope. A shape
/// that does not match yields an empty list rather than an error.
fn parse_scope_listing(listing: &Value, run_name: &str) -> Vec<crate::wire::StepArtifact> {
    let Some(run) = listed_run(listing, run_name) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, role) in [("files", "log"), ("output", "output")] {
        let Some(entries) = run.get(key).and_then(|v| v.as_array()) else {
            continue;
        };
        for entry in entries {
            let Some(path) = entry.get("path").and_then(|p| p.as_str()) else {
                continue;
            };
            out.push(crate::wire::StepArtifact {
                uri: format!("devkitd:{path}"),
                kind: "file".into(),
                role: role.into(),
                size: entry.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                mtime: entry.get("mtime").and_then(|v| v.as_i64()).unwrap_or(0),
            });
        }
    }
    out
}

/// The artifacts recorded for one step attempt, as event-payload JSON.
fn step_artifacts_json(record: &RunRecord, step_id: &str, attempt: u32) -> Value {
    let artifacts = record
        .steps
        .iter()
        .find(|s| s.run.step_id == step_id && s.run.attempt == attempt)
        .map(|s| s.artifacts.clone())
        .unwrap_or_default();
    serde_json::to_value(artifacts).unwrap_or(Value::Array(Vec::new()))
}

/// The `approval_resolved` payload, when `event` is a human's answer for
/// `step_id`.
fn approval_resolved_payload(event: &Event, step_id: &str) -> Option<Value> {
    match event {
        Event::StepApproved {
            step_id: ev_step,
            comment,
        } if ev_step == step_id => {
            Some(serde_json::json!({ "decision": "approved", "comment": comment }))
        }
        Event::StepRejected {
            step_id: ev_step,
            feedback,
            ..
        } if ev_step == step_id => {
            Some(serde_json::json!({ "decision": "rejected", "feedback": feedback }))
        }
        _ => None,
    }
}

fn step_completed_output(event: &Event, step_id: &str) -> Option<Value> {
    match event {
        Event::StepCompleted {
            step_id: ev_step,
            output,
        } if ev_step == step_id => Some(output.clone()),
        _ => None,
    }
}

/// The failure reason, for `step_failed` event payloads -- `None` unless
/// `event` is the `StepFailed` that triggered this status transition.
fn step_failed_payload(event: &Event, step_id: &str) -> Option<Value> {
    match event {
        Event::StepFailed {
            step_id: ev_step,
            reason,
        } if ev_step == step_id => Some(serde_json::json!({ "reason": reason })),
        _ => None,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RetryError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("the run is {0:?}; only a failed run can be retried")]
    RunNotFailed(RunPhase),
    #[error("this run has no failed step to retry")]
    NoFailedStep,
    #[error("more than one step failed; step_id is required")]
    AmbiguousStep,
    #[error("step '{0}' is not in a failed state")]
    StepNotFailed(String),
    #[error("the retry could not start: {0}")]
    Dispatch(String),
}

fn is_terminal(phase: RunPhase) -> bool {
    !matches!(phase, RunPhase::Running)
}

fn split_at_hooks(commands: Vec<Command>) -> (Vec<Command>, Option<HooksContinuation>) {
    for (i, cmd) in commands.iter().enumerate() {
        if let Command::RunHooks { phase, hooks } = cmd {
            let pre = commands[..i].to_vec();
            let post = commands[i + 1..].to_vec();
            return (
                pre,
                Some(HooksContinuation {
                    phase: phase.clone(),
                    hooks: hooks.clone(),
                    tail: post,
                }),
            );
        }
    }
    (commands, None)
}

/// The split halves of a command stream around its first `RunHooks`.
struct HooksContinuation {
    phase: HookPhase,
    hooks: Vec<HookCall>,
    tail: Vec<Command>,
}

/// Arguments for `receive_tool`: the run inputs (so scope params like
/// project/feature/adhoc reach the script by name) overlaid with the
/// runtime's own keys, which always win. `url` is added by the caller.
/// Unknown keys are dropped by devkitd, so extra inputs are harmless.
fn receive_args(
    inputs: &Value,
    flow_run: &str,
    att: &AttachmentRef,
) -> serde_json::Map<String, Value> {
    let mut args = match inputs {
        Value::Object(map) => map.clone(),
        _ => serde_json::Map::new(),
    };
    let mut put = |key: &str, value: &str| {
        args.insert(key.to_string(), Value::String(value.to_string()));
    };
    put("flow_run", flow_run);
    put("attachment_id", &att.id);
    put("name", &att.name);
    if let Some(sha) = &att.sha256 {
        put("sha256", sha);
    }
    if let Some(mime) = &att.mime {
        put("mime", mime);
    }
    if let Some(desc) = &att.description {
        put("description", desc);
    }
    if let Some(step) = &att.step_id {
        put("step", step);
    }
    args
}

fn map_hook_phase(phase: &HookPhase) -> PortHookPhase {
    match phase {
        HookPhase::BeforeRun => PortHookPhase::BeforeRun,
        HookPhase::AfterRun => PortHookPhase::AfterRun,
        HookPhase::BeforeStep { .. } => PortHookPhase::BeforeStep,
        HookPhase::AfterStep { .. } => PortHookPhase::AfterStep,
    }
}

/// A stable string key for one in-flight hook batch, used by `hook_inflight`.
fn hook_phase_key(phase: &HookPhase) -> String {
    match phase {
        HookPhase::BeforeRun => "before_run".into(),
        HookPhase::AfterRun => "after_run".into(),
        HookPhase::BeforeStep { step_id } => format!("before_step:{step_id}"),
        HookPhase::AfterStep { step_id } => format!("after_step:{step_id}"),
    }
}

/// The session id a reject re-run of `step` may resume: the one the rejected
/// `attempt` ran in, provided the re-run continues a conversation on the same
/// cli. A `session_id` the flow sets in `reject_with` is the author's choice
/// and is left alone.
fn resumable_session(
    record: &RunRecord,
    step: &Step,
    ctx: &flowspec_domain::template::TemplateContext,
    config: &SchedulerConfig,
    attempt: u32,
) -> Option<String> {
    if step
        .reject_with
        .as_ref()
        .is_some_and(|w| w.contains_key("session_id"))
    {
        return None;
    }
    let session = record
        .steps
        .iter()
        .find(|s| s.run.step_id == step.id && s.run.attempt == attempt)?
        .session
        .as_ref()?;
    let (args, _, _) = build_step_request(step, ctx, &record.definition, "", config, true).ok()?;
    let arg = |key: &str| args.get(key).and_then(Value::as_str);
    (arg("session") == Some("continue") && arg("cli") == Some(session.cli.as_str()))
        .then(|| session.id.clone())
}

/// How much longer devkitd waits than the timeout the agent itself is given.
const AGENT_STOP_GRACE_SECS: u64 = 120;

/// Appended to the input of a retry that resumes the failed attempt's session.
const RETRY_NOTE: &str = "Note: this is a new attempt because the previous one hit a problem \
    in the session. Part of the work may already be done, so check the current state before \
    continuing.";

fn with_retry_note(input: &str) -> String {
    let base = without_retry_note(input);
    format!("{base}\n\n{RETRY_NOTE}")
}

fn without_retry_note(input: &str) -> &str {
    input
        .strip_suffix(RETRY_NOTE)
        .map(str::trim_end)
        .unwrap_or(input)
}

/// A retry of attempt 2 or later continues that attempt's own conversation:
/// the same executor args and message, plus a note. Attempt 1 starts over, and
/// so does an attempt that recorded no session.
fn resumed_retry(record: &RunRecord, activation: &StepActivation) -> Option<(Value, String)> {
    let failed = activation.attempt.checked_sub(1).filter(|a| *a >= 2)?;
    let previous = record
        .steps
        .iter()
        .find(|s| s.run.step_id == activation.step_id && s.run.attempt == failed)?;
    let session = previous.session.as_ref()?;
    let mut args = previous.with_resolved.clone()?;
    if args.get("cli").and_then(Value::as_str) != Some(session.cli.as_str()) {
        return None;
    }
    let input = with_retry_note(previous.run.input_resolved.as_deref()?);
    let map = args.as_object_mut()?;
    map.insert("session".into(), Value::String("continue".into()));
    map.insert("session_id".into(), Value::String(session.id.clone()));
    map.insert("input".into(), Value::String(input.clone()));
    Some((args, input))
}

/// The task for a retry that starts over. A new conversation has to be told
/// what a reviewer already asked for.
fn restart_input(
    record: &RunRecord,
    step: &Step,
    ctx: &flowspec_domain::template::TemplateContext,
    activation: &StepActivation,
) -> Result<String, SchedulerError> {
    let feedback = record
        .steps
        .iter()
        .filter(|s| s.run.step_id == activation.step_id)
        .filter_map(|s| Some((s.run.attempt, s.run.feedback.as_deref()?)))
        .max_by_key(|(attempt, _)| *attempt)
        .map(|(_, feedback)| feedback);
    let (Some(feedback), Some(StepWith::Cli { with })) = (feedback, step.kind()) else {
        return Ok(without_retry_note(&activation.input).to_string());
    };
    let task = flowspec_domain::template::resolve(&with.input, ctx, &step.id)
        .map_err(|e| SchedulerError::Engine(e.to_string()))?;
    Ok(format!("{task}\n\nFeedback: {feedback}"))
}

/// `defaults` keys that, like `model`, only apply to the defaults' own stack.
const MODEL_SPECIFIC_KEYS: &[&str] = &["effort", "variant"];

fn build_step_request(
    step: &Step,
    ctx: &flowspec_domain::template::TemplateContext,
    flow: &FlowDefinition,
    input: &str,
    config: &SchedulerConfig,
    reject_rerun: bool,
) -> Result<(Value, String, Option<u64>), SchedulerError> {
    match step.kind() {
        Some(StepWith::Cli { with }) => {
            let mut obj = serde_json::Map::new();
            if let Some(cli) = with.cli.as_ref().filter(|c| !c.is_empty()) {
                obj.insert("cli".to_string(), Value::String(cli.clone()));
            }
            if let Some(role) = &with.role {
                obj.insert("role".to_string(), Value::String(role.clone()));
            }
            if let Some(output) = &with.output {
                obj.insert("output".to_string(), Value::String(output.clone()));
            }
            for (k, v) in &with.extra {
                obj.insert(k.clone(), v.clone());
            }
            // The two merges that *overwrite*, and only on the re-run a human
            // rejection produced. Both must beat `with:` -- the whole point is to
            // replace what it already said (session fresh -> continue) -- so
            // `insert`, not `entry().or_insert()`. Final precedence:
            //   reject_with (step) > executor_reject_args (deployment) > with > defaults
            if reject_rerun {
                for (k, v) in &config.executor_reject_args {
                    obj.insert(k.clone(), v.clone());
                }
                if let Some(reject_with) = &step.reject_with {
                    for (k, v) in reject_with {
                        obj.insert(k.clone(), v.clone());
                    }
                }
            }
            // Defaults only fill gaps, and come after the overrides above so the
            // stack comparison sees the cli/provider that will actually run.
            if let Some(cli) = &flow.defaults.cli {
                obj.entry("cli")
                    .or_insert_with(|| Value::String(cli.clone()));
            }
            if let Some(provider) = &flow.defaults.provider {
                obj.entry("provider")
                    .or_insert_with(|| Value::String(provider.clone()));
            }
            // A model is only meaningful for the cli/provider it was chosen for.
            let same_stack = [
                ("cli", &flow.defaults.cli),
                ("provider", &flow.defaults.provider),
            ]
            .iter()
            .all(|(key, default)| {
                default
                    .as_deref()
                    .is_none_or(|d| obj.get(*key).and_then(Value::as_str) == Some(d))
            });
            if same_stack && let Some(model) = &flow.defaults.model {
                obj.entry("model")
                    .or_insert_with(|| Value::String(model.clone()));
            }
            // Arbitrary flow-wide executor args (e.g. agent-flow's
            // project/feature).
            for (k, v) in &flow.defaults.extra {
                if same_stack || !MODEL_SPECIFIC_KEYS.contains(&k.as_str()) {
                    obj.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            let mut resolved =
                flowspec_domain::template::resolve_value(&Value::Object(obj), ctx, &step.id)
                    .map_err(|e| SchedulerError::Engine(e.to_string()))?;
            // Added after the templating pass: it is already resolved, and
            // carries text (reviewer feedback, step outputs) that may contain
            // braces of its own.
            if let Some(args) = resolved.as_object_mut() {
                args.insert("input".to_string(), Value::String(input.to_string()));
            }
            // "No model" means no key at all, so the CLI picks its own default.
            // Checked after resolution so a templated model is covered too.
            if let Some(args) = resolved.as_object_mut() {
                let unset = args
                    .get("model")
                    .is_some_and(|m| m.is_null() || matches!(m.as_str(), Some("" | "default")));
                if unset {
                    args.remove("model");
                }
            }
            let timeout_seconds = step
                .timeout
                .as_ref()
                .and_then(|s| parse_duration(s))
                .unwrap_or(config.default_step_timeout_secs);
            // The agent gets the step's timeout and devkitd a little longer, so
            // the agent stops itself first: a devkitd kill returns no stdout,
            // which loses the run directory and with it the session to resume.
            if let Some(args) = resolved.as_object_mut() {
                args.entry("timeout")
                    .or_insert_with(|| Value::String(format!("{timeout_seconds}s")));
            }
            Ok((
                resolved,
                config.executor_cli_tool.clone(),
                Some(timeout_seconds.saturating_add(AGENT_STOP_GRACE_SECS)),
            ))
        }
        _ => Err(SchedulerError::Engine(format!(
            "step {} is not executable",
            step.id
        ))),
    }
}

// Re-export derive helpers so use cases can compute status without importing domain directly.
pub use derive::active_steps as run_active_steps;
pub use derive::phase as run_phase;

#[cfg(test)]
mod artifact_helper_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn run_dir_name_is_the_last_path_component_of_the_last_line() {
        assert_eq!(
            run_dir_name("/shared/runs/p/f/history/20261118-130500-plan-claude\n").as_deref(),
            Some("20261118-130500-plan-claude")
        );
        assert_eq!(
            run_dir_name("warming up...\n/x/history/20261118-130500-plan-claude/\n\n").as_deref(),
            Some("20261118-130500-plan-claude")
        );
    }

    #[test]
    fn run_dir_name_rejects_anything_that_is_not_a_run_directory() {
        assert_eq!(run_dir_name(""), None);
        assert_eq!(run_dir_name("   \n"), None);
        assert_eq!(run_dir_name("all done, thanks"), None);
        assert_eq!(run_dir_name("/x/history/../../etc"), None);
    }

    #[test]
    fn scope_listing_maps_files_to_logs_and_output_to_outputs() {
        let listing = json!({
            "runs": [
                { "id": "other", "files": [{ "path": "history/other/meta.json", "size": 1, "mtime": 2 }], "output": [] },
                { "id": "20261118-130500-plan-claude",
                  "files": [{ "path": "history/20261118-130500-plan-claude/meta.json", "size": 10, "mtime": 20 }],
                  "output": [{ "path": "history/20261118-130500-plan-claude/output/A.md", "size": 30, "mtime": 40 }] }
            ]
        });
        let artifacts = parse_scope_listing(&listing, "20261118-130500-plan-claude");
        assert_eq!(artifacts.len(), 2);
        assert_eq!(artifacts[0].role, "log");
        assert_eq!(
            artifacts[0].uri,
            "devkitd:history/20261118-130500-plan-claude/meta.json"
        );
        assert_eq!(
            (
                artifacts[1].role.as_str(),
                artifacts[1].size,
                artifacts[1].mtime
            ),
            ("output", 30, 40)
        );
    }

    #[test]
    fn scope_listing_of_an_unexpected_shape_is_empty_not_an_error() {
        assert!(parse_scope_listing(&json!("nope"), "x").is_empty());
        assert!(parse_scope_listing(&json!({ "runs": [] }), "x").is_empty());
        assert!(parse_scope_listing(&json!({ "runs": [{ "id": "y" }] }), "x").is_empty());
    }
}

#[cfg(test)]
mod defaults_inheritance_tests {
    use super::*;
    use flowspec_domain::flow::types::FlowFile;
    use flowspec_domain::template::TemplateContext;
    use serde_json::json;

    fn flow(defaults: Value, with: Value) -> FlowDefinition {
        let mut with = with;
        with["input"] = json!("go");
        let file: FlowFile = serde_json::from_value(json!({ "flow": {
            "name": "t", "version": "1.0.0", "defaults": defaults,
            "steps": [{ "id": "s", "type": "cli", "with": with }]
        }}))
        .unwrap();
        file.into_definitions().remove(0)
    }

    fn args_of(flow: &FlowDefinition, step_id: &str) -> Value {
        let step = flow.steps.iter().find(|s| s.id == step_id).unwrap();
        let ctx = TemplateContext {
            inputs: json!({ "feature": "f", "group": "g", "project": "p", "message": "m" }),
            trigger: json!({}),
            env: json!({}),
            steps: Default::default(),
            run: json!({}),
        };
        build_step_request(step, &ctx, flow, "go", &SchedulerConfig::default(), false)
            .unwrap()
            .0
    }

    fn args(with: Value) -> Value {
        let defaults = json!({
            "cli": "claude", "provider": "anthropic", "model": "opus",
            "effort": "high", "project": "p"
        });
        args_of(&flow(defaults, with), "s")
    }

    #[test]
    fn same_cli_and_provider_inherits_the_model() {
        let a = args(json!({ "cli": "claude", "provider": "anthropic" }));
        assert_eq!(a["model"], "opus");
        assert_eq!(a["effort"], "high");
        // An unset provider is filled from defaults, so it is the same stack.
        assert_eq!(args(json!({ "cli": "claude" }))["model"], "opus");
    }

    #[test]
    fn step_without_cli_inherits_cli_provider_and_model() {
        let a = args(json!({}));
        assert_eq!(a["cli"], "claude");
        assert_eq!(a["provider"], "anthropic");
        assert_eq!(a["model"], "opus");
    }

    #[test]
    fn different_cli_or_provider_gets_no_model() {
        for with in [
            json!({ "cli": "opencode" }),
            json!({ "cli": "claude", "provider": "bedrock" }),
            json!({ "provider": "bedrock" }),
        ] {
            let a = args(with.clone());
            assert!(a.get("model").is_none(), "{with}: {a}");
            assert!(a.get("effort").is_none(), "{with}: {a}");
            assert_eq!(a["project"], "p", "non-model args are still inherited");
        }
    }

    #[test]
    fn explicit_step_model_always_wins() {
        for with in [
            json!({ "model": "sonnet" }),
            json!({ "cli": "claude", "provider": "anthropic", "model": "sonnet" }),
            json!({ "cli": "opencode", "model": "sonnet" }),
            json!({ "cli": "claude", "provider": "bedrock", "model": "sonnet" }),
        ] {
            assert_eq!(args(with.clone())["model"], "sonnet", "{with}");
        }
    }

    #[test]
    fn empty_or_default_model_is_omitted() {
        for model in ["", "default"] {
            assert!(args(json!({ "model": model })).get("model").is_none());
            let f = flow(json!({ "cli": "claude", "model": model }), json!({}));
            assert!(args_of(&f, "s").get("model").is_none());
        }
    }

    #[test]
    fn medium_change_opencode_steps_get_no_model() {
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../flows-fixtures/medium-change.yaml");
        let text = std::fs::read_to_string(path).unwrap();
        let file: FlowFile = serde_yaml_ng::from_str(&text).unwrap();
        let flow = file.into_definitions().remove(0);
        for id in ["implement", "pullrequest"] {
            assert!(args_of(&flow, id).get("model").is_none(), "{id}");
        }
        assert_eq!(args_of(&flow, "plan")["model"], "opus");
        assert_eq!(args_of(&flow, "spec")["model"], "sonnet");
        assert_eq!(args_of(&flow, "verify")["model"], "sonnet");
    }
}

#[cfg(test)]
mod agent_timeout_tests {
    use super::*;
    use flowspec_domain::flow::types::FlowFile;

    #[test]
    fn the_agent_is_told_to_stop_before_devkitd_would_kill_it() {
        let file: FlowFile = serde_json::from_value(serde_json::json!({ "flow": {
            "name": "t", "version": "1.0.0",
            "steps": [{ "id": "s", "type": "cli", "timeout": "10m",
                        "with": { "cli": "claude", "input": "go" } }]
        }}))
        .unwrap();
        let flow = file.into_definitions().remove(0);
        let ctx = flowspec_domain::template::build_context(&flow, &Default::default(), Value::Null);
        let (args, _, timeout) = build_step_request(
            &flow.steps[0],
            &ctx,
            &flow,
            "go",
            &SchedulerConfig::default(),
            false,
        )
        .unwrap();
        assert_eq!(args["timeout"], "600s");
        assert_eq!(timeout, Some(720));
    }
}
