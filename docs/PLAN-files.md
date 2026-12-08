> **Corrections (2026-11-25).** This is the plan as approved before the platform side was built.
> The platform's own plan and the contract as implemented live in
> `platform/docs/PLAN-files.md` and `platform/docs/platform-agent-api.md` (Files). Where they
> differ, those win. What changed in the shared contract (§1) when the platform was built:
>
> - **§1.4 blobs:** outputs are capped by `FILES_OUTPUT_MAX_BYTES` (50 MiB); `FILES_MAX_BYTES`
>   (25 MiB) caps user uploads. Whether a stored body is gzip is decided from its first two bytes
>   (`1f 8b`), not from `Content-Encoding`. Downloads are served *decompressed*.
> - **§1.3 URL origin** is the origin of the request that asked for the URL (override:
>   `FILES_PUBLIC_ORIGIN`); the signing key is derived from `BETTER_AUTH_SECRET`.
> - **§1.7 DELETE with a reason:** besides storing it, the platform marks the action's attachments
>   `failed` (approve/reject) or the requested file `failed` (fetch_file), and shows the reason.
> - **`fetch_file` asks for files the runtime listed only:** the platform refuses to enqueue a
>   path that is not in the step attempt's artifacts (snapshot for the latest attempt, event
>   payloads for earlier ones).
> - Uploads are validated against the runtime's reported capabilities (`max_bytes`,
>   `allowed_ext`) before they are accepted, so an attachment the runtime would refuse never
>   reaches it.

# File attachments & agent outputs — execution plan (devkitd scripts + flowspec-devkitd + platform)

## Context
Users need to attach files to a run (at launch and when answering a human gate) so the agents can read them. They also need to see and download what each agent step produced. The two draft plans were reviewed against the real code and revised to reuse existing mechanisms:
- hook batches, for delivery;
- `StepRun.artifacts`, for listings;
- the action ack/DELETE lifecycle, for fetch results;
- an R2 binding with platform-signed URLs, for storage (chosen by the user).

Two bugs in the drafts are fixed here:
- delivery must happen **after** `before_run`, because `inbox-fetch.sh:79` needs the worktree that `create-feature` creates;
- `flow_run` is never sent to devkitd today.

**Execution constraint:** Claude's sandbox has no Rust toolchain, no devkitd and no live environment.
- **Platform:** Claude runs the pnpm checks itself (typecheck, `db:generate`, local migrate, build) and fixes failures before handing over.
- **devkitd scripts and flowspec-devkitd:** Claude writes the code; **the user runs the cargo/just checkpoints** and pastes failures back.
- **Everything live is done by the user:** the devkitd checkpoint, `just tracer` / `just files`, the mock-runtime e2e in a browser, and the full live test.

Each phase is sized so it can be checked on its own.

On approval, Claude first writes this plan as `flowspec-devkitd/docs/PLAN-files.md` and `platform/docs/PLAN-files.md`. Both copies share §1 word for word.

---

## 1. Contract (shared, identical in both repos)

All endpoints are under `/api/agent/v1` and use bearer `dvf_…` auth, except the blob endpoints, which are authorized by their signature.

**1.1 Capabilities.** `PUT /runtime` with body `{ "capabilities": { "files": { "max_bytes": 26214400, "allowed_ext": ["md","txt",…] } } }` returns `204`.
- The runtime sends it at startup, only when files are configured.
- An absent `files` key means the runtime does not support files.

**1.2 Attachments in actions** (metadata only, never URLs):
```json
"attachments": [ { "id": "fil_…", "name": "spec.md", "mime": "text/markdown", "size": 1234, "sha256": "…", "description": "…" } ]
```
- Added to the `trigger_run` payload (`{ run_id, flow_doc, inputs, attachments? }`).
- Added to the `approve` / `reject` payloads (`{ step_id?, comment|feedback?, attachments? }`).

**1.3 URL on demand.** `POST /runs/:runId/files/:fileId/url` returns `{ "url": "…", "method": "GET"|"PUT", "expires_at": "…" }`.
- An input attached to that run gets a GET URL.
- An output row of that run with status `requested` gets a PUT URL.
- Anything else gets `404`.
- The runtime calls it immediately before each download or upload.

**1.4 Blobs.** `GET|PUT /blobs/:fileId?exp=<unix>&sig=<hex>`.
- The signature is an HMAC-SHA256 of `"<METHOD>\n<fileId>\n<exp>"`. No bearer token is needed.
- PUT stores the body as-is, keeping the `Content-Type` and `Content-Encoding` headers.
- Bodies are capped at `FILES_MAX_BYTES`. The default is 50 MiB, matching scope-push's `PUSH_MAX_BYTES`; this cap applies to outputs.

**1.5 Step artifacts.** `StepRun.artifacts` is the field the spec already defines, with extra fields that the platform's passthrough schema accepts:
```json
{ "uri": "devkitd:history/20261118-130500-plan-claude/output/PLAN.md", "kind": "file", "role": "output", "size": 5300, "mtime": 1763484290 }
```
- `role` is `output` (under `output/`) or `log` (prompt, meta, response, stream, container log, build).
- `stream_log_ref` is the `uri` of the `stream.jsonl` entry.
- The `step_completed` and `step_failed` event payloads change:
  - `step_completed` becomes `{ "attempt": n, "output": <as today>, "artifacts": [...] }`;
  - `step_failed` becomes `{ "attempt": n, "reason": "…", "artifacts": [...] }`.
- The event payloads keep every attempt; the state snapshot carries only the latest one.

**1.6 `fetch_file` action.** Payload: `{ "file_id": "fil_…", "step_id": "plan", "attempt": 1, "path": "history/…/output/PLAN.md" }`.
- On success the runtime acks: `POST /actions/:id/ack` with `{ "size", "sha256", "gzip", "content_type" }`.
- On failure it deletes: `DELETE /actions/:id` with `{ "reason": "…" }`.

**1.7 DELETE with a reason (all kinds).** `DELETE /actions/:id` accepts an optional `{ "reason" }`.
- The platform stores it on the action.
- `approve` / `reject`: the UI shows it ("attachment spec.md failed: …; the step is still waiting").
- `fetch_file`: the file row becomes `failed`.

---

## 2. devkitd scripts (`/home/agent/devaiflow/devkitd`)

| File | Change |
|---|---|
| `scripts/files/inbox-fetch.sh` + `plugins/inbox-fetch.json` | Params become `group, project, feature, adhoc, flow_run (req), attachment_id (req), url (req), name (req), sha256, mime, description, step` (optional, the gate step for audit). Remove `scope`, `run_id`, `step_id`. Destination is `inbox/current/<name>` (latest version) plus `inbox/history/<flow_run>/<name>` (revised from `inbox/<flow_run>/<attachment_id>/<name>`; the platform refuses two files with one name in the same launch or answer). Manifest entries carry `flow_run`, `attachment_id`, `step`. Keep the idempotency, sha256 check, size and extension limits, and the worktree check. |
| `scripts/agents/context-build.sh` | Filter "Received files" on the manifest field `flow_run` (renamed from `run_id`). Keep the logic that lists only new files on `continue` sessions. |
| `scripts/agents/agent-flow.sh` + `plugins/agent-flow.json` | Accept `attempt` as informational and pass it to context-build if useful. `flow_run` and `step` already exist. |
| `scope-list`, `scope-push` | No change. Confirm the exact JSON shape of `runs[].files` / `runs[].output` paths (relative to the scope, prefixed `history/<run>/`) and record it in the runtime parser's doc comment. |

**Checkpoint (user):**
- Restart devkitd.
- Run `inbox-fetch` through devkitd against a file served by `python -m http.server`.
- Check that the file lands in `inbox/current/` and `inbox/history/<flow_run>/` and that the manifest entry is correct.
- Run `context-build` with `--flow-run` and check that the file is listed.

---

## 3. flowspec-devkitd (`/home/agent/devaiflow/flowspec-devkitd`)

### 3.1 Config and startup
- `crates/flowspec-server/src/config.rs`: add `files: Option<FilesConfig>`. Absent means the feature is off, the same pattern as `platform:`.
  ```rust
  pub struct FilesConfig { receive_tool: String /*"inbox-fetch"*/, list_tool: String /*"scope-list"*/,
                           send_tool: String /*"scope-push"*/, max_bytes: u64 /*26214400*/, allowed_ext: Vec<String> }
  ```
  Env vars use the existing double-underscore nesting (`FLOWSPEC_FILES__RECEIVE_TOOL`).
- `ports.rs` `Devkitd` trait: add `async fn list_tools(&self) -> Result<Vec<String>, DevkitdError>`. Implement it in `devkitd/client.rs` with rmcp `list_tools`, and in testkit `FakeDevkitd` with a configurable list.
- `main.rs` / `container.rs`:
  - if `files` is set and any of its three tools is missing from `list_tools`, fail fast with a config error;
  - if `platform` is also set, send `PUT /runtime` with the capabilities (§1.1).

### 3.2 Scheduler sends `flow_run` and `attempt`
- `scheduler.rs:448-458` (where `step` and `flow` are added): also insert `flow_run` (the flowspec `run_id` string) and `attempt` (stringified).
- Update the args-shape assertions in the existing tests.

### 3.3 Attachments on the run
- Add a domain-neutral app type in `ports.rs`: `AttachmentRef { id, name, mime, size, sha256, description: Option, step_id: Option<String> }`. `step_id` is `None` for launch attachments and the gate step for gate attachments.
- Add `RunRecord.attachments: Vec<AttachmentRef>` and a `Mutation::AddAttachments(Vec<AttachmentRef>)`.
- SQLite: add a `runs.attachments TEXT NULL` JSON column through `ensure_column` (`sqlite_store.rs:99-126`). Update `InMemoryStateStore` too.
- Extend the migration test `opening_a_pre_migration_database_adds_the_missing_columns` to cover the new columns.
- `start_flow_with_definition` gains `attachments: Vec<AttachmentRef>`. The MCP `start_flow` passes an empty list; MCP attachments are out of scope.

### 3.4 Port for URLs
- `ports.rs`: add
  ```rust
  #[async_trait] pub trait FileUrls: Send + Sync {
      async fn url_for(&self, run: &RunRecord, file_id: &str) -> Result<String, FileUrlError>;
  }
  ```
  Implementations:
  - `flowspec-server/src/platform/` implements it with `POST /runs/{platform_run_id}/files/{file_id}/url`;
  - testkit has `FakeFileUrls`;
  - `NoFileUrls` (always an error) is used when the platform is not configured.
- This keeps `reqwest` out of `flowspec-app`, as the layering rule requires.

### 3.5 Delivery at run start: implicit hooks after `before_run`
- In `spawn_hook_batch` (`scheduler.rs:788-842`), introduce an internal batch item `enum BatchItem { Flow(HookCall), Receive(AttachmentRef) }`. For `HookPhase::BeforeRun`, the batch is the flow's `before_run` hooks followed by one `Receive` per launch attachment.
- A `Receive` item:
  1. calls `file_urls.url_for` first;
  2. builds the args as run inputs ∪ `{ flow_run, attachment_id, url, name, sha256, mime, description }`, with runtime keys winning and nulls dropped (the client already drops nulls);
  3. starts and waits on `files.receive_tool`;
  4. records a `HookRunRecord` (hook = receive_tool, phase `before_run`).
- A failure gates the run like any before_run hook (no `always_continue`), and the reason names the file.
- If the run has attachments but `files` is not configured, fail the run at the same gate with the reason "runtime has no files support".
- Recovery needs nothing new: `ReissueRunStarted` re-runs the whole batch, `inbox-fetch` is idempotent, and every attempt requests a fresh URL.

### 3.6 Gate attachments
- Poller `ApproveRejectPayload` (`poller.rs:36-41`) gains `#[serde(default)] attachments: Vec<AttachmentPayload>`. `TriggerRunPayload` gains the same field.
- In `use_cases/approvals.rs`, for `approve_step` / `reject_step` with attachments:
  1. `resolve_step_id`; it must be waiting, and the existing leave-pending behavior is kept;
  2. apply `AddAttachments` with `step_id = gate`;
  3. call `scheduler.deliver_attachments(run_id, gate_step, &atts)`, which uses the same `Receive` path and records hook runs with `step_id = gate`;
  4. only then append `ApprovalResolved` and `submit`.
- If delivery fails, return a new error, `ApprovalError::AttachmentDelivery { name, reason }`. The step stays `waiting_approval`, and the poller sends DELETE with the reason (§1.7).
- Exclude receive hook runs from the `failed_in` derivation in `queries.rs`.

### 3.7 Listing after each `cli` step → artifacts
- Add `StepArtifact { uri, kind: "file", role, size, mtime }` in `wire.rs`, plus `Mutation::SetStepArtifacts { step_id, attempt, artifacts }`.
- Add a `step_runs.artifacts TEXT NULL` column through `ensure_column`.
- In `spawn_step_task`, after `wait()` returns (success or `ToolError`), when `files` is set and the step is a `cli` step:
  1. compute `run_dir`: the last non-empty trimmed line of the stdout (from the output string on success, from `ToolError.stdout` on failure);
  2. call `list_tool` with inputs ∪ `{ run: basename(run_dir) }` and a short deadline (60 s);
  3. parse `runs[]` for that id: `files` become role `log` and `output` becomes role `output`;
  4. apply `SetStepArtifacts` **before** submitting the completion event. This follows the same direct-apply pattern as `SetStepFailureDetail`.
- If the listing fails, log a `warn!` and record no artifacts. The step result does not change.
- Expose the artifacts:
  - in `StepRunSnapshot` (`queries.rs`) as `artifacts` and `stream_log_ref`;
  - in MCP `StepInfo` / `get_step_output`, which needs a re-snapshot of `tests/snapshots/mcp_tools__tool_schema.snap`;
  - in the `step_completed` / `step_failed` event payloads, in the §1.5 shape (scheduler emission sites `scheduler.rs:375,382` and the step_failed site).

### 3.8 `fetch_file`
- Add a new use case, `use_cases/files.rs::fetch_file(run_id, step_id, attempt, path, file_id)`:
  - the path must match a persisted artifact `uri` of that `(step, attempt)`; otherwise return `FetchError::UnknownPath`, and devkitd is not called;
  - get the PUT URL from `file_urls.url_for`;
  - call `send_tool` with inputs ∪ `{ path, url, gzip: "auto" }`;
  - parse the stdout `{size, sha256, gzip, content_type}`.
- Poller dispatch (`poller.rs:91-101`) gains `"fetch_file"`:
  - it finds the run by its platform id (`find_by_idempotency_key`);
  - success → `ack_with_body`;
  - any error → `delete_action_with_reason`.
- `platform/client.rs` gains `put_runtime`, `file_url`, an `ack` with an arbitrary body, and `delete_action` with an optional reason. DELETE with a reason is also used for the existing trigger/approve failure paths.

### 3.9 Tests (FakeDevkitd + FakeFileUrls)
- `flowspec-app/tests/scheduler.rs`:
  - with 2 attachments, the receive calls happen after the flow's before_run hooks and before the entry step;
  - a receive failure fails the run and leaves a `hook_runs` record;
  - attachments without a files config fail the run;
  - the args include `flow_run`, `attempt` and the url from `FakeFileUrls`.
- Recovery: a run interrupted mid-batch re-runs it and the run completes.
- Approvals: gate attachments are delivered before routing; on a delivery failure the step stays `waiting_approval` and the use case returns `AttachmentDelivery`.
- Artifacts:
  - after a cli step, artifacts are persisted and present in the snapshot and in the event payload;
  - a listing failure leaves the step `completed`;
  - on a failed step, `run_dir` is parsed from the `ToolError` stdout.
- `files::fetch_file`: a listed path calls send_tool; an unlisted path makes no devkitd call.
- `platform_connector.rs` (axum stub):
  - `fetch_file` is acked with its body;
  - a failure is deleted with a reason;
  - the capabilities PUT happens at startup.
- `config.rs`: the files block is parsed, and its env nesting works.
- Real-devkitd fixture `flows-fixtures/files.yaml`: `create-feature` before_run, then an `echo-test` step. Add a `just files` recipe; it is `#[ignore]`d like the tracer.

**Checkpoint (user):**
- Run `cargo build --workspace`, `just test` and `just lint`.
- Review the insta snapshot diff with `INSTA_UPDATE=always cargo test -p flowspec-server --test mcp_tools tool_schema_snapshot`.
- Then run `just tracer` and `just files` against a live devkitd.

---

## 4. Platform (`/home/agent/devaiflow/platform`)

### 4.1 Storage
- `wrangler.jsonc`:
  - add `"r2_buckets": [{ "binding": "FILES", "bucket_name": "devaiflow-files" }]`;
  - add vars `FILES_MAX_BYTES=26214400` (inputs), `FILES_OUTPUT_MAX_BYTES=52428800`, `FILES_URL_TTL_SECONDS=600`, `FILES_OUTPUT_TTL_SECONDS=86400`.
- Secret `FILES_SIGNING_SECRET`: put it in `.dev.vars` / `.env` and its example files, and as a Worker secret in production. It must never go in `wrangler.jsonc`.
- Run `pnpm cf-typegen` to regenerate the binding types.
- New file `src/server/storage.ts`:
  - `putObject(key, body, {contentType, contentEncoding})`, `getObject(key)`, `deleteObjects(keys)`, over `env.FILES`;
  - `signBlobUrl(origin, fileId, method, ttl)`, `verifyBlobSig(method, fileId, exp, sig)`, using HMAC through `crypto.subtle` with a constant-time compare.
  - The origin comes from `BETTER_AUTH_URL`, because the runtime has to reach the public host.
- Object keys: `inputs/<org_id>/<file_id>` and `outputs/<run_id>/<file_id>`.
- No RustFS, no aws4fetch, no S3 env vars. In dev and staging, `wrangler dev --persist-to /data` emulates R2.

### 4.2 Schema (`src/server/db/schema.ts`, then `pnpm db:generate` → `migrations/0001_*.sql`)
- `runtimes.capabilities` text (JSON), nullable.
- `actions.reason` text, nullable.
- `run_files`: `id (fil_)`, `organization_id`, `run_id` (FK runs, cascade, nullable while staged), `direction` (`input|output`), `step_id`, `attempt`, `name`, `path` (outputs), `mime`, `size`, `sha256`, `description`, `object_key`, `gzip` (bool), `status` (`staged|attached|requested|ready|failed`), `error`, `expires_at`, `created_by`, `created_at`.
  - Indexes: `(run_id, direction)`, `(status, expires_at)`, and a unique `(run_id, step_id, attempt, path)` for outputs.
- `src/server/id.ts`: add the `fil` prefix.

### 4.3 User routes (session auth, through `access.ts`, NOT_FOUND outside the workspace)
- `src/pages/api/files/index.ts`, `POST ?name=&description=&run_id=&step_id=` with a raw body:
  - reject when the size exceeds `FILES_MAX_BYTES` or the extension is not in the target runtime's `allowed_ext`. The runtime comes from `run_id`, or from `?runtime_id=` at launch;
  - otherwise `arrayBuffer` → sha256 → `putObject` → a row with status `staged`, or `attached` when it's for a gate.
- `src/pages/api/files/[id].ts`:
  - GET streams the object. When `gzip` is set, respond with `Content-Encoding: gzip` and `encodeBody: "manual"` so the body isn't compressed twice;
  - DELETE removes staged inputs only.

### 4.4 Agent API
- `api/agent/v1/runtime.ts`, PUT: validate the body with zod and store `capabilities`.
- `api/agent/v1/runs/[runId]/files/[fileId]/url.ts`, POST: check the run belongs to this runtime and the file to the run (§1.3), then `signBlobUrl`.
- `api/agent/v1/blobs/[fileId].ts`, GET/PUT: authorized only by `verifyBlobSig`.
  - PUT checks the size against `FILES_OUTPUT_MAX_BYTES` and stores the body with its content headers.
  - **Verify (user):** a PUT sent with `Content-Encoding: gzip` must reach the Worker still compressed, both under `wrangler dev` and when deployed.
- `actions/[id]/ack.ts`: for `fetch_file`, parse `{size, sha256, gzip, content_type}`, set the row `ready`, and set `expires_at = now + FILES_OUTPUT_TTL_SECONDS`.
- `actions/[id]/index.ts` (DELETE): parse an optional `{reason}` and store it in `actions.reason`; for `fetch_file`, set the row `failed` with the error.
- `src/lib/run-schemas.ts`:
  - `ActionKindSchema` gains `fetch_file`;
  - add schemas for the attachment and `fetch_file` payloads;
  - extend the `StepRunSchema` artifacts entry with `role`, `size` and `mtime`, all optional.
  - The event type enum does not change.

### 4.5 tRPC (`src/server/routers/runs.ts`, `runtimes.ts`)
- `enqueueAction`'s kind union gains `fetch_file`.
- `launch`, `approve` and `reject` take `attachmentIds?: string[]`:
  - the files must be staged, in the same org, and created by the caller;
  - the runtime must have `capabilities.files`;
  - attach them (set `run_id`, `step_id`, status `attached`) and put their metadata in the payload (§1.2).
- `runs.files({runId})`: the inputs plus the output cache rows.
- `runs.fetchFile({runId, stepId, attempt, path})`:
  - a `ready` row that hasn't expired: return it;
  - a `requested` row: return it (idempotent);
  - otherwise: upsert the row as `requested`, set `object_key`, and enqueue `fetch_file`.
- `runtimes.list/get` return `capabilities`.
- Approval and file errors: `runs.get` exposes the latest removed action and its `reason` for each step.
- Cleanup, opportunistic: from `fetchFile` and uploads, run at most once a minute (a timestamp kept in isolate memory):
  - delete output objects past `expires_at` and reset those rows (delete them, so they can be listed and fetched again);
  - delete staged inputs older than 24 h.
  - In production, add an R2 lifecycle rule on `outputs/` (2 days) as a backstop. No cron.

### 4.6 UI
- `runs/RunLaunchView.tsx`: a multi-file picker with an optional description per file.
  - Files upload immediately and show progress, and can be removed before launch.
  - The picker is hidden when the selected runtime has no files capability.
  - The `max_bytes` and extension limits are checked client-side too.
- `live-run/parts/RunInspector.tsx`, approval widget: the same picker next to the textarea.
  - `onApprove` / `onReject` also pass the attachment ids (`useLiveRun.ts:154-156`).
  - Show the removed-action `reason` with `aria-live`.
- Step details, a "Files" section:
  - Outputs and Logs for the latest attempt, from `run_record.steps[].artifacts`;
  - earlier attempts from the `step_completed` / `step_failed` event payloads;
  - that gate's attachments.
- Clicking a file calls `fetchFile`; the row shows a spinner while `requested`, and the existing 2 s polling picks up `ready`. Then open `/api/files/:id`: md, json and text preview inline, other types download.
- Run Overview: the list of launch inputs.
- Status uses `StatusPill`.
- `RunStream.tsx`: confirm it still renders `step_completed` now that the payload is an object.

### 4.7 Mock runtime (`scripts/mock-runtime.mjs`)
- At startup, send `PUT /runtime` with the files capability.
- For each attachment: get a URL, GET the file, and check its sha256.
- After each mocked step, send artifacts in the state snapshot and the event payload.
- `fetch_file`: get a PUT URL, PUT a generated (gzip) body, then ack with its body.
- Add an env flag to make delivery fail, so the DELETE-with-reason path can be tested.

**Checkpoint (Claude runs it):** `pnpm typecheck`, `pnpm db:generate` (Claude reviews the SQL), `pnpm db:migrate:local`, `pnpm build`. Fix until green.

**Checkpoint (user):** the end-to-end test in the browser with `scripts/mock-runtime.mjs`:
  - launch with 2 files; the mock verifies their hashes;
  - answer a gate with a file;
  - trigger a forced delivery failure and check the reason appears and the step is still waiting;
  - open a step's outputs and logs, and fetch and preview them;
  - wait past the expiry (shorten the TTL) and fetch again.

---

## 5. Execution order
1. Write `PLAN-files.md` into both repos.
2. devkitd scripts (§2). **User checkpoint.**
3. flowspec-devkitd §3.1–3.2, then 3.3–3.5, then 3.6, then 3.7, then 3.8. Each is a separate commit-sized chunk, and the user runs the **cargo checkpoint after each**.
4. Platform §4.1–4.2, then 4.3–4.4, then 4.5, then 4.6–4.7. **Claude runs the pnpm checkpoint after each.** At the end, the user runs the mock-runtime e2e.
5. Full live test (**user**): a real platform, flowspec-devkitd and devkitd, running `files.yaml` (create-feature, then an agent step that reads an attachment, then a gate with a file, then fetching the output).
6. Update the docs:
   - `flowspec-devkitd/docs/notes.md`: a new phase section, and remove the "`artifacts[]` deferred" item;
   - `docs/devkitd-dev.md`: the files plugins;
   - `platform/docs/platform-agent-api.md`: §1;
   - `platform/docs/PROJECT.md`;
   - `flowspec-spec.md`: the spec direction. Attachments are optional on trigger and approve/reject; the runtime delivers them after `before_run` and before entry steps, and delivers gate files before routing.

## 6. Out of scope
Attachments over MCP `start_flow`; validating every hook name against `list_tools` at flow load (the port now makes it possible); streaming outputs while a step runs; showing feature-level `artifacts/` in the UI; virus scanning.
