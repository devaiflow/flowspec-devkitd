use figment::{
    Figment,
    providers::{Env, Format, Yaml},
};
use serde::Deserialize;

/// Wraps a credential so it can never leak through a derived `Debug` --
/// `Config` (and `PlatformConfig`) are logged wholesale at startup for
/// diagnostics, and a plain `Option<String>` would print the token in that
/// output. Retrofit of `devkitd_auth_token`, which did exactly that before
/// this type existed.
#[derive(Clone, Deserialize)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Secret(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecutorConfig {
    #[serde(default = "default_cli_tool")]
    pub cli_tool: String,
    /// Args merged into the re-run a human rejection produces, overriding the
    /// step's `with:`. Defaults to `{ session: continue }` for devkitd's
    /// agent-run/agent-flow; set to `{}` to disable, or override per step with
    /// `reject_with:` in the flow.
    #[serde(default = "default_reject_args")]
    pub reject_args: serde_json::Map<String, serde_json::Value>,
}

fn default_cli_tool() -> String {
    "agent-run".to_string()
}

fn default_reject_args() -> serde_json::Map<String, serde_json::Value> {
    flowspec_app::ports::default_executor_reject_args()
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        ExecutorConfig {
            cli_tool: default_cli_tool(),
            reject_args: default_reject_args(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    /// Authorities accepted in the inbound `Host` header for the MCP
    /// Streamable HTTP endpoint (DNS-rebinding protection). Must include the
    /// exact `host:port` a remote MCP client (e.g. OpenClaw over Tailscale)
    /// dials, or rmcp returns 403 Forbidden. Defaults to loopback only.
    #[serde(default = "default_allowed_hosts")]
    pub allowed_hosts: Vec<String>,
    pub devkitd_url: String,
    pub devkitd_auth_token: Option<Secret>,
    #[serde(default = "default_flows_dir")]
    pub flows_dir: String,
    #[serde(default = "default_db_path")]
    pub db_path: String,
    #[serde(default = "default_step_timeout_secs")]
    pub default_step_timeout_secs: u64,
    #[serde(default = "default_deadline_margin_secs")]
    pub deadline_margin_secs: u64,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_max_step_output_kb")]
    pub max_step_output_kb: u64,
    #[serde(default = "default_max_subflow_depth")]
    pub max_subflow_depth: u32,
    #[serde(default)]
    pub executor: ExecutorConfig,
    /// Absent = the platform connector is disabled entirely -- nothing
    /// changes for a pure-OpenClaw deployment. Set via a `platform:` block
    /// in the YAML file, or `FLOWSPEC_PLATFORM__URL` / `FLOWSPEC_PLATFORM__TOKEN`
    /// / etc. (double underscore -- see `Env::prefixed(..).split("__")` below).
    #[serde(default)]
    pub platform: Option<PlatformConfig>,
    /// Absent = file attachments and agent-output listings are disabled.
    /// When set, the three tools must exist in devkitd or startup fails.
    /// Env: `FLOWSPEC_FILES__RECEIVE_TOOL` etc.
    #[serde(default)]
    pub files: Option<FilesConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FilesConfig {
    #[serde(default = "default_receive_tool")]
    pub receive_tool: String,
    #[serde(default = "default_list_tool")]
    pub list_tool: String,
    #[serde(default = "default_send_tool")]
    pub send_tool: String,
    /// Largest attachment accepted, reported to the platform as a capability.
    /// Keep it equal to devkitd's `INBOX_MAX_BYTES`.
    #[serde(default = "default_files_max_bytes")]
    pub max_bytes: u64,
    /// Extensions accepted (lowercase, no dot), reported to the platform.
    /// Keep it equal to devkitd's `INBOX_ALLOWED_EXT`; empty = any.
    #[serde(default = "default_files_allowed_ext")]
    pub allowed_ext: Vec<String>,
}

impl FilesConfig {
    pub fn settings(&self) -> flowspec_app::ports::FilesSettings {
        flowspec_app::ports::FilesSettings {
            receive_tool: self.receive_tool.clone(),
            list_tool: self.list_tool.clone(),
            send_tool: self.send_tool.clone(),
        }
    }

    /// Body of `PUT /api/agent/v1/runtime`.
    pub fn capabilities(&self) -> serde_json::Value {
        serde_json::json!({
            "files": { "max_bytes": self.max_bytes, "allowed_ext": self.allowed_ext }
        })
    }
}

fn default_receive_tool() -> String {
    "inbox-fetch".to_string()
}
fn default_list_tool() -> String {
    "scope-list".to_string()
}
fn default_send_tool() -> String {
    "scope-push".to_string()
}
fn default_files_max_bytes() -> u64 {
    26_214_400
}
fn default_files_allowed_ext() -> Vec<String> {
    "md,markdown,txt,pdf,png,jpg,jpeg,gif,webp,svg,json,jsonl,yaml,yml,toml,csv,tsv,html,xml,log,diff,patch"
        .split(',')
        .map(String::from)
        .collect()
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    /// Base URL of the devaiflow-platform instance, e.g. `https://devaiflow.example`.
    pub url: String,
    /// Runtime bearer token (`dvf_...`) from the platform's `/runtimes` page.
    pub token: Secret,
    /// Must stay under 15s: `/runtimes` shows "Connected" only while
    /// `last_seen_at` (bumped on every authenticated poll) is within a 15s
    /// window that the platform's UI itself refreshes every 10s.
    #[serde(default = "default_platform_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_platform_event_batch_size")]
    pub event_batch_size: usize,
}

fn default_platform_poll_interval_secs() -> u64 {
    5
}
fn default_platform_event_batch_size() -> usize {
    100
}

fn default_listen_addr() -> String {
    "127.0.0.1:8080".to_string()
}
fn default_allowed_hosts() -> Vec<String> {
    vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ]
}
fn default_flows_dir() -> String {
    "./flows".to_string()
}
fn default_db_path() -> String {
    "./flowspec.db".to_string()
}
fn default_step_timeout_secs() -> u64 {
    3600
}
fn default_deadline_margin_secs() -> u64 {
    30
}
fn default_poll_interval_secs() -> u64 {
    5
}
fn default_max_step_output_kb() -> u64 {
    256
}
fn default_max_subflow_depth() -> u32 {
    8
}

#[derive(Debug, thiserror::Error)]
#[error("configuration error: {0}")]
pub struct ConfigError(Box<figment::Error>);

impl From<figment::Error> for ConfigError {
    fn from(e: figment::Error) -> Self {
        ConfigError(Box::new(e))
    }
}

impl Config {
    /// Layers `~/.flowspec/config.yaml` under `FLOWSPEC_`-prefixed environment
    /// variables (env wins). Fails fast with the figment error pretty-printed.
    pub fn load() -> Result<Config, ConfigError> {
        Self::from_yaml_file(&dirs_home_config_path())
    }

    /// Same layering as `load`, but against an explicit YAML file path. Exists so
    /// tests can exercise the file-then-env layering without touching `$HOME`.
    pub fn from_yaml_file(path: &str) -> Result<Config, ConfigError> {
        Figment::new()
            .merge(Yaml::file(path))
            // "__" (double underscore) nests into sub-tables, e.g.
            // FLOWSPEC_PLATFORM__URL -> platform.url. Plain "_" keys
            // (FLOWSPEC_DEVKITD_URL, FLOWSPEC_POLL_INTERVAL_SECS, ...) are
            // unaffected -- split() only acts where the separator appears.
            .merge(Env::prefixed("FLOWSPEC_").split("__"))
            .extract()
            .map_err(ConfigError::from)
    }
}

fn dirs_home_config_path() -> String {
    match std::env::var_os("HOME") {
        Some(home) => format!("{}/.flowspec/config.yaml", home.to_string_lossy()),
        None => ".flowspec/config.yaml".to_string(),
    }
}
