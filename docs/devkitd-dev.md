# Running devkitd for Phase 4 development

devkitd (`~/work/projects/devaiflow/devkitd`, branch `feat-refactor`) is **not
modified by us** except for one line documented below. This is the manual
setup for running it locally against flowspec's real `DevkitdClient`.

## Starting the server

```bash
cd ~/work/projects/devaiflow/devkitd
cargo run
```

- Binds `127.0.0.1:9000`; MCP endpoint is `http://127.0.0.1:9000/mcp`
  (**the full path, including `/mcp`** — that's what `devkitd_url` must be).
- **cwd matters.** `plugins_dir`/`scripts_dir` in `devkitd.toml` are relative
  to the working directory devkitd is started from. Always `cd` into the
  devkitd repo root first.
- Loopback bind needs no auth token. Set `DEVKITD_MCP_TOKEN=<token>` to
  require bearer auth (mandatory for any non-loopback bind — devkitd refuses
  to start without one in that case). `devkitd_auth_token` in flowspec's
  config is the raw token, no `"Bearer "` prefix.
- Plugins load at boot and on every `tools/list` (full directory rescan).
  **Restart devkitd after editing a plugin manifest.**

## The one required manifest edit

flowspec's scheduler always sends a cli step's prompt as an arg named
`input` (`CliWith.input`, `flowspec-app/src/scheduler.rs`), but devkitd's
`agent-run` plugin only mapped `prompt`. One line bridges them:

```json
// devkitd/plugins/agent-run.json — args_mapping
"input": { "flag": "--prompt", "required": false },
```

(Already applied in this checkout, alongside the existing `prompt` mapping —
either arg name reaches `--prompt`.)

## Operational constraints worth knowing

- **`_timeout_seconds` is authoritative, with no server-side cap.** The
  step's `timeout:` (parsed + `deadline_margin_secs`) is what flowspec sends;
  devkitd's own `[execution] timeout_seconds` (600s) only applies when the
  caller omits an override.
- **Terminal job retention is 24h**, purged opportunistically on the next job
  insert (no background sweeper; running jobs are never purged). Re-attach
  is effectively infallible short of a devkitd restart.
- **`max_parallel = 5`** (a global `tokio::Semaphore`). A 6th concurrent job
  still gets a `job_id` and reports `running` immediately — that state does
  not guarantee a live process, only that the job was accepted.
- **Unmapped args are silently dropped.** A typo'd `with:` key (or an
  optional key the plugin manifest doesn't map) is a silent no-op, not an
  error — check the manifest, not just the fixture, when a step "ignores" an
  argument.
- **`null`-valued args become `""` server-side**, which corrupts bool-flag
  parsing in the shell scripts (e.g. `verbose`). The flowspec adapter omits
  `null`-valued keys before sending rather than passing them through.
- The tool named `containers-up` is what starts feature containers; its
  *executable* is `containers-start.sh` — the tool name and script name
  differ (a footgun when writing fixtures from memory).

## Available plugins used by the Phase 4 fixtures

| tool | used by | notes |
| --- | --- | --- |
| `echo-test` | `tracer.yaml` (hook + cli step) | required arg `id`; ignores unrecognized argv, so no arg-mapping edits were needed |
| `create-feature` | `devkit-chain.yaml` (before_run) | `-p`/`-f` for project/feature; defaults to embedded infra |
| `containers-up` | `devkit-chain.yaml` (before_run) | reads `COMPOSE_FILE`/`COMPOSE_PROFILES`/`ROUTING` from the worktree `.env` |
| `agent-run` | `devkit-chain.yaml` (steps) | `input`/`prompt` → `--prompt`; stdout is the run directory path, not the response text — the actual output lives in `<run_dir>/response.md`, `meta.json`, `stream.jsonl` |

## Running the fixtures

```bash
just tracer   # flows-fixtures/tracer.yaml — cheap, no agent tokens, run first
just chain    # flows-fixtures/devkit-chain.yaml — real worktree + containers + agents
```

Both assume devkitd is already running per the above. `devkit-chain` creates
the `pro-rails/feat-testing-x` worktree and its containers and deliberately
does **not** clean them up — inspect `summary.md` / `blog.md` under
`/workspaces/projects/pro-rails/feat-testing-x` afterward, and tear down
manually (`clean-feature` via devkitd, or the project's own tooling) when
done with it.

## Resuming a session on reject (Phase 5.8)

`agent-flow` takes `session_id` (with `session: continue`) and `scope-list` reports each run's
`session_id`; flowspec uses both to resume the rejected attempt's own conversation. Update devkitd
before flowspec: unmapped args are silently dropped.

## File attachments and agent outputs (Phase 5.7)

Three more devkitd tools are used when flowspec's `files:` config block is set (all three must be
loaded in devkitd, or flowspec refuses to start):

| tool | used for | notes |
| --- | --- | --- |
| `inbox-fetch` | delivering one attachment | required: `flow_run`, `attachment_id`, `url`, `name`. Stores the latest version at `<scope>/inbox/current/<name>` and each run's copy at `<scope>/inbox/history/<flow_run>/<name>` (`-2`, `-3` for a repeated name with new content); needs the feature worktree unless `adhoc`; limits `INBOX_MAX_BYTES` (25 MiB) / `INBOX_ALLOWED_EXT` |
| `scope-list` | listing what an agent run produced | flowspec passes the run inputs (scope) plus `run=<run dir name>` |
| `scope-push` | uploading one produced file to a URL | `path` must be under `artifacts/` or `history/<run>/…`; gzips text; `PUSH_MAX_BYTES` (50 MiB) |

```yaml
# ~/.flowspec/config.yaml
files:
  receive_tool: inbox-fetch
  list_tool: scope-list
  send_tool: scope-push
  # max_bytes / allowed_ext default to inbox-fetch's limits; keep them equal
```

Live check (real scripts, in-process stand-in for the platform's storage, no agent tokens):

```bash
export FLOWSPEC_FILES_SHARED_ROOT=/workspaces/homelab-agents-shared   # devkitd's SHARED_ROOT
just files   # tests/files_live.rs + flows-fixtures/files-live.yaml
```

The test writes under `$FLOWSPEC_FILES_SHARED_ROOT/runs/adhoc/files-live-<pid>/` as the user running
cargo and devkitd's scripts read/write it as theirs: make sure both can.

## `agent-flow.conf`

`agent-run.sh` sources `/workspaces/agent-flow.conf` for overrides. If it
doesn't exist, the script's built-in defaults apply: image `coding-agent:latest`,
network `homelab-agents`. Both must exist on the host running devkitd (`docker
images` / `docker network ls`) before running `devkit-chain` — this is the
most likely first-run failure, and it's worth checking before spending agent
tokens on a run that can't start its containers.

## Running the three repos in Docker (platform + flowspec-devkitd + devkitd)

One feature name gives three linked environments, so a feature that spans the
platform and flowspec-devkitd (and devkitd's example plugins) is testable
end to end with no model and no side effects.

**Who calls whom.** flowspec-devkitd is the *consumer*: it polls the platform
and runs its steps through devkitd. The platform calls nobody, and devkitd
neither. So only flowspec-devkitd declares `DEPS`
(`platform:platform,devkitd:devkitd` in its `.env.traefik.example`); the others
are providers and declare nothing. `deps-link` attaches each provider's service
to flowspec's `<name>-deps` network under the alias, so flowspec always uses
`http://platform:4321` and `http://devkitd:9000/mcp`.

```bash
# once: the baselines every feature falls back to
for p in platform devkitd; do
  create-feature.sh -g devaiflow -p $p -f main && containers-start.sh -g devaiflow -p $p -f main
done

# a feature across the repos: providers first, flowspec last
for p in platform devkitd flowspec-devkitd; do create-feature.sh -g devaiflow -p $p -f feat-x; done
containers-start.sh -g devaiflow -p platform         -f feat-x
containers-start.sh -g devaiflow -p devkitd          -f feat-x
containers-start.sh -g devaiflow -p flowspec-devkitd -f feat-x   # links platform + devkitd of feat-x
```

**Which version of a provider.** Per dependency: `DEP_<REPO>=<feature>` in the
feature's `.env`; without it, the feature of the same name in that repo, else its
`main`. Pin one when creating (`create-feature.sh ... --dep platform=feat-y`) or
later (`containers-start.sh ... --dep platform=feat-y`). A provider that isn't
running stops the start before anything comes up. After a provider is
restarted, its running consumers are relinked automatically.

**The dev credentials are fixed and shared** (`dvf_dev_runtime_token`,
`dev-devkitd-token`), written into the three `.env.traefik.example` files. The
platform registers the runtime with that token in its dev seed, so there is
nothing to copy by hand. Dev only: never use them in staging.

**Making it fail on purpose** (devkitd's `.env`, then restart it):
`MOCK_AGENT_FAIL=build` fails that step, `STUB_FAIL=clean-feature` fails that
hook, `MOCK_AGENT_DELAY=20` slows the agent. A real agent on a free model:
see `examples/README.md` in the devkitd repo.

flowspec's `files:` is left unset here: it would require `inbox-fetch`,
`scope-list` and `scope-push` in devkitd, which the examples don't provide.
