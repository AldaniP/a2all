//! a2all engine runtime: owns harnesses, drives turns (sync and streaming),
//! persists sessions/messages/activities/usage to the doc store, persists
//! provider/harness configuration under `~/.a2all`, and exposes a concurrent
//! JSON-RPC service for local clients.

use a2all_core::{
    ActivityKind, Error as CoreError, HealthStatus, Message, ProviderHealth, Result, RoutingPolicy,
    SessionSettings, TokenUsage, TurnEvent, TurnOptions,
};
use a2all_doc::{DocStore, Session, SessionFilter};
use a2all_harness::{
    AcpConfig, AcpDriver, ClaudeCodeConfig, ClaudeCodeDriver, Harness, MockHarness,
    OpenAiCompatibleConfig, OpenAiCompatibleDriver, RunContext, TurnOutput,
};
use a2all_plugin::{Plugin, PluginContext, PluginRegistry};
use a2all_rpc::{
    internal_error, invalid_params, method_not_found, ConcurrentService, RpcError, Service,
    StreamWriter,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};

const DEFAULT_FREELLMAPI_URL: &str = "http://127.0.0.1:31415/v1";
const DEFAULT_OPENAI_URL: &str = "https://api.openai.com/v1";
const DEFAULT_MODEL: &str = "auto";
const DEFAULT_OPENAI_MODEL: &str = "gpt-4o-mini";
const DEFAULT_CLAUDE_BINARY: &str = "claude";
const DEFAULT_ACP_COMMAND: &str = "acp-agent";
const MAX_ACTIVITY_LIMIT: usize = 500;
const MAX_DETAIL_CHARS: usize = 2000;

fn default_true() -> bool {
    true
}

fn default_model_name() -> String {
    DEFAULT_MODEL.to_string()
}

fn default_claude_binary() -> String {
    DEFAULT_CLAUDE_BINARY.to_string()
}

fn default_acp_command() -> String {
    DEFAULT_ACP_COMMAND.to_string()
}

/// Default config directory: `$HOME/.a2all` (fallback `/tmp/.a2all`).
pub fn default_config_dir() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".a2all")
}

/// Format current UTC wall-clock time as RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ`) without extra deps.
fn utc_now_rfc3339() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

fn mask_api_key(key: &str) -> Option<String> {
    let trimmed = key.trim();
    if trimmed.is_empty() {
        return None;
    }
    let count = trimmed.chars().count();
    if count <= 8 {
        return Some("••••".to_string());
    }
    let suffix: String = trimmed
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    Some(format!("••••{suffix}"))
}

fn write_config_file(path: &Path, content: &str, secret: bool) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.json");
    let tmp_path = path.with_file_name(format!(".{file_name}.{}.tmp", std::process::id()));

    let write_res = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        if secret {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        #[cfg(unix)]
        if secret {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }
    #[cfg(not(unix))]
    let _ = secret;
    Ok(())
}

/// Persisted record for an OpenAI-compatible provider.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProviderRecord {
    pub id: String,
    pub name: String,
    pub base_url: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_model_name")]
    pub model: String,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl ProviderRecord {
    fn to_openai_config(&self) -> OpenAiCompatibleConfig {
        let mut cfg = OpenAiCompatibleConfig::new(&self.base_url, &self.api_key, &self.model);
        cfg.temperature = self.temperature;
        cfg.max_tokens = self.max_tokens;
        cfg.system_prompt = self.system_prompt.clone();
        cfg
    }

    fn to_public(&self, health: Option<ProviderHealth>) -> PublicProviderInfo {
        PublicProviderInfo {
            id: self.id.clone(),
            name: self.name.clone(),
            base_url: self.base_url.clone(),
            has_api_key: !self.api_key.trim().is_empty(),
            api_key_preview: mask_api_key(&self.api_key),
            model: self.model.clone(),
            temperature: self.temperature,
            max_tokens: self.max_tokens,
            system_prompt: self.system_prompt.clone(),
            priority: self.priority,
            enabled: self.enabled,
            health,
        }
    }
}

/// Redacted view of a provider returned over RPC (never exposes raw `api_key`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PublicProviderInfo {
    pub id: String,
    pub name: String,
    pub base_url: String,
    pub has_api_key: bool,
    pub api_key_preview: Option<String>,
    pub model: String,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub system_prompt: Option<String>,
    pub priority: i32,
    pub enabled: bool,
    pub health: Option<ProviderHealth>,
}

/// Provider routing policy and fallback order.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutingConfig {
    #[serde(default)]
    pub policy: RoutingPolicy,
    #[serde(default)]
    pub fallback_order: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ProviderFileConfig {
    #[serde(default)]
    providers: Vec<ProviderRecord>,
    #[serde(default)]
    routing_policy: Option<RoutingPolicy>,
    #[serde(default)]
    fallback_order: Vec<String>,
}

/// Persisted configuration for a Claude Code harness instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClaudeHarnessRecord {
    #[serde(default = "default_claude_binary")]
    pub binary: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for ClaudeHarnessRecord {
    fn default() -> Self {
        Self {
            binary: default_claude_binary(),
            cwd: None,
            model: None,
            extra_args: Vec::new(),
            enabled: true,
        }
    }
}

impl ClaudeHarnessRecord {
    fn to_config(&self) -> ClaudeCodeConfig {
        ClaudeCodeConfig {
            binary: self.binary.clone(),
            cwd: self
                .cwd
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from),
            model: self.model.clone().filter(|s| !s.trim().is_empty()),
            extra_args: self.extra_args.clone(),
        }
    }
}

/// Persisted configuration for an ACP harness instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AcpHarnessRecord {
    #[serde(default = "default_acp_command")]
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: Vec<(String, String)>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for AcpHarnessRecord {
    fn default() -> Self {
        Self {
            command: default_acp_command(),
            args: Vec::new(),
            cwd: None,
            env: Vec::new(),
            timeout_secs: None,
            enabled: true,
        }
    }
}

impl AcpHarnessRecord {
    fn to_config(&self) -> AcpConfig {
        AcpConfig {
            command: self.command.clone(),
            args: self.args.clone(),
            cwd: self
                .cwd
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from),
            env: self.env.clone(),
            timeout: self.timeout_secs.map(Duration::from_secs),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct HarnessesFileConfig {
    #[serde(default)]
    claude_code: Option<ClaudeHarnessRecord>,
    #[serde(default)]
    acp: Option<AcpHarnessRecord>,
}

/// Parse `provider.json`, supporting both legacy single-provider and new multi-provider schemas.
fn parse_provider_file(raw: &str) -> Option<(Vec<ProviderRecord>, Option<RoutingConfig>)> {
    let value: Value = serde_json::from_str(raw).ok()?;
    let obj = value.as_object()?;
    if obj.contains_key("providers") {
        let parsed: ProviderFileConfig = serde_json::from_value(value).ok()?;
        let routing = parsed.routing_policy.map(|policy| RoutingConfig {
            policy,
            fallback_order: parsed.fallback_order,
        });
        return Some((parsed.providers, routing));
    }
    // Legacy single-provider format: { api_key, base_url?, model? }.
    let api_key = obj
        .get("api_key")
        .and_then(Value::as_str)
        .filter(|k| !k.trim().is_empty())?
        .to_string();
    let base_url = obj
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_FREELLMAPI_URL)
        .trim_end_matches('/')
        .to_string();
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_MODEL)
        .to_string();
    Some((
        vec![ProviderRecord {
            id: "freellmapi".to_string(),
            name: "FreeLLMAPI".to_string(),
            base_url,
            api_key,
            model,
            temperature: None,
            max_tokens: None,
            system_prompt: None,
            priority: 0,
            enabled: true,
        }],
        None,
    ))
}

fn load_provider_file(config_dir: &Path) -> Option<(Vec<ProviderRecord>, Option<RoutingConfig>)> {
    let path = config_dir.join("provider.json");
    let raw = std::fs::read_to_string(path).ok()?;
    parse_provider_file(&raw)
}

fn load_harnesses_file(config_dir: &Path) -> HarnessesFileConfig {
    let path = config_dir.join("harnesses.json");
    let Ok(raw) = std::fs::read_to_string(path) else {
        return HarnessesFileConfig::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

fn freellmapi_key_from_app() -> Option<String> {
    let home = std::env::var("HOME").ok()?;
    let path = Path::new(&home).join("Library/Application Support/FreeLLMAPI/freeapi.db");
    if !path.exists() {
        return None;
    }
    let conn = rusqlite::Connection::open(path).ok()?;
    conn.query_row(
        "SELECT value FROM settings WHERE key = 'unified_api_key'",
        [],
        |row| row.get::<_, String>(0),
    )
    .ok()
    .filter(|k| !k.trim().is_empty())
}

fn split_args_env(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.starts_with('[') {
        if let Ok(parsed) = serde_json::from_str::<Vec<String>>(trimmed) {
            return parsed;
        }
    }
    trimmed.split_whitespace().map(str::to_string).collect()
}

struct ActiveTurn {
    turn_id: String,
    harness_id: String,
    started_at: String,
    cancel_tx: watch::Sender<bool>,
}

/// Public snapshot of a currently executing turn.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActiveTurnInfo {
    pub session_id: i64,
    pub turn_id: String,
    pub harness_id: String,
    pub started_at: String,
}

struct ActiveTurnGuard<'a> {
    active_turns: &'a tokio::sync::RwLock<HashMap<i64, ActiveTurn>>,
    session_id: i64,
    turn_id: String,
    cleaned: bool,
}

impl ActiveTurnGuard<'_> {
    async fn cleanup(&mut self) {
        if !self.cleaned {
            let mut map = self.active_turns.write().await;
            if map
                .get(&self.session_id)
                .is_some_and(|t| t.turn_id == self.turn_id)
            {
                map.remove(&self.session_id);
            }
            self.cleaned = true;
        }
    }
}

impl Drop for ActiveTurnGuard<'_> {
    fn drop(&mut self) {
        if !self.cleaned {
            if let Ok(mut map) = self.active_turns.try_write() {
                if map
                    .get(&self.session_id)
                    .is_some_and(|t| t.turn_id == self.turn_id)
                {
                    map.remove(&self.session_id);
                }
            }
        }
    }
}

/// Request payload for [`Engine::run_turn_stream`].
#[derive(Debug, Clone, Default)]
pub struct StreamTurnRequest {
    pub session_id: Option<i64>,
    pub harness_id: Option<String>,
    pub role: Option<String>,
    pub content: Option<String>,
    pub options: TurnOptions,
    pub regenerate: bool,
    pub resend_seq: Option<i64>,
}

/// Final response produced by [`Engine::run_turn_stream`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamTurnResult {
    pub session_id: i64,
    pub harness_id: String,
    pub turn_id: String,
    pub message: Message,
    pub usage: Option<TokenUsage>,
    pub cancelled: bool,
}

/// Result returned when cancelling a session turn.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelTurnResult {
    pub cancelled: bool,
    pub session_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

/// The engine runtime: owns harnesses and drives turns concurrently.
pub struct Engine {
    harnesses: std::sync::RwLock<Vec<std::sync::Arc<dyn Harness>>>,
    store: DocStore,
    plugins: PluginRegistry,
    active_turns: tokio::sync::RwLock<std::collections::HashMap<i64, ActiveTurn>>,
    providers: std::sync::RwLock<Vec<ProviderRecord>>,
    routing: std::sync::RwLock<RoutingConfig>,
    cached_health: std::sync::RwLock<std::collections::HashMap<String, a2all_core::ProviderHealth>>,
    disabled_harnesses: std::sync::RwLock<std::collections::HashSet<String>>,
    started_at: std::time::Instant,
    turn_counter: std::sync::atomic::AtomicU64,
    config_dir: std::path::PathBuf,
}

impl Engine {
    pub fn new(store: DocStore) -> Self {
        Self {
            harnesses: RwLock::new(Vec::new()),
            store,
            plugins: PluginRegistry::new(),
            active_turns: tokio::sync::RwLock::new(HashMap::new()),
            providers: RwLock::new(Vec::new()),
            routing: RwLock::new(RoutingConfig::default()),
            cached_health: RwLock::new(HashMap::new()),
            disabled_harnesses: RwLock::new(HashSet::new()),
            started_at: Instant::now(),
            turn_counter: AtomicU64::new(0),
            config_dir: default_config_dir(),
        }
    }

    /// Override the directory used for `provider.json` and `harnesses.json`.
    pub fn with_config_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.config_dir = dir.into();
        self
    }

    pub fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    /// Register a plugin with the engine.
    pub fn with_plugin(mut self, plugin: Box<dyn Plugin>) -> Self {
        self.plugins.register(plugin);
        self
    }

    pub fn plugins(&self) -> &PluginRegistry {
        &self.plugins
    }

    /// Register a harness; turns are routed by harness id.
    pub fn register(self, harness: Box<dyn Harness>) -> Self {
        self.register_arc(Arc::from(harness));
        self
    }

    /// Register a shared harness instance directly (useful for steerable/test handles).
    pub fn register_arc(&self, harness: Arc<dyn Harness>) {
        let id = harness.id().to_string();
        let mut harnesses = self.harnesses.write().unwrap();
        if let Some(slot) = harnesses.iter_mut().find(|h| h.id() == id) {
            *slot = harness;
        } else {
            harnesses.push(harness);
        }
    }

    /// Register a mock harness for offline/demo use.
    pub fn with_mock(self, id: impl Into<String>) -> Self {
        self.register(Box::new(MockHarness::new(id)))
    }

    /// Register a Claude Code driver instance.
    pub fn with_claude_code(self, id: impl Into<String>, config: ClaudeCodeConfig) -> Self {
        self.register(Box::new(ClaudeCodeDriver::new(id, config)))
    }

    /// Register an ACP driver instance.
    pub fn with_acp(self, id: impl Into<String>, config: AcpConfig) -> Self {
        self.register(Box::new(AcpDriver::new(id, config)))
    }

    /// Register an OpenAI-compatible API harness and record its provider metadata.
    pub fn with_openai_compatible(
        self,
        id: impl Into<String>,
        config: OpenAiCompatibleConfig,
    ) -> Self {
        let id = id.into();
        self.upsert_provider_in_memory(ProviderRecord {
            id: id.clone(),
            name: display_name_for_provider(&id),
            base_url: config.base_url.clone(),
            api_key: config.api_key.clone(),
            model: config.model.clone(),
            temperature: config.temperature,
            max_tokens: config.max_tokens,
            system_prompt: config.system_prompt.clone(),
            priority: self.providers.read().unwrap().len() as i32,
            enabled: true,
        });
        if !config.api_key.trim().is_empty() {
            self.register_arc(Arc::new(OpenAiCompatibleDriver::new(id, config)));
        }
        self
    }

    pub fn configure_openai_compatible(
        &self,
        id: impl Into<String>,
        config: OpenAiCompatibleConfig,
    ) {
        let id = id.into();
        let priority = self
            .providers
            .read()
            .unwrap()
            .iter()
            .find(|p| p.id == id)
            .map(|p| p.priority)
            .unwrap_or_else(|| self.providers.read().unwrap().len() as i32);
        let record = ProviderRecord {
            id: id.clone(),
            name: display_name_for_provider(&id),
            base_url: config.base_url.clone(),
            api_key: config.api_key.clone(),
            model: config.model.clone(),
            temperature: config.temperature,
            max_tokens: config.max_tokens,
            system_prompt: config.system_prompt.clone(),
            priority,
            enabled: true,
        };
        self.upsert_provider_in_memory(record);
        self.disabled_harnesses.write().unwrap().remove(&id);
        self.cached_health.write().unwrap().remove(&id);
        if !config.api_key.trim().is_empty() {
            self.register_arc(Arc::new(OpenAiCompatibleDriver::new(id, config)));
        } else {
            self.harnesses.write().unwrap().retain(|h| h.id() != id);
        }
    }

    pub fn clear_openai_compatible(&self, id: &str) {
        self.harnesses.write().unwrap().retain(|h| h.id() != id);
        self.providers.write().unwrap().retain(|p| p.id != id);
        self.cached_health.write().unwrap().remove(id);
        self.disabled_harnesses.write().unwrap().remove(id);
    }

    fn upsert_provider_in_memory(&self, record: ProviderRecord) {
        let mut providers = self.providers.write().unwrap();
        if let Some(slot) = providers.iter_mut().find(|p| p.id == record.id) {
            *slot = record;
        } else {
            providers.push(record);
        }
    }

    fn set_harness_enabled(&self, id: &str, enabled: bool) {
        let mut disabled = self.disabled_harnesses.write().unwrap();
        if enabled {
            disabled.remove(id);
        } else {
            disabled.insert(id.to_string());
        }
    }

    fn is_harness_disabled(&self, id: &str) -> bool {
        self.disabled_harnesses.read().unwrap().contains(id)
    }

    pub fn store(&self) -> &DocStore {
        &self.store
    }

    pub fn routing_config(&self) -> RoutingConfig {
        self.routing.read().unwrap().clone()
    }

    pub fn set_routing_config(&self, config: RoutingConfig) {
        *self.routing.write().unwrap() = config;
    }

    fn persist_provider_config(&self) -> std::io::Result<()> {
        let providers = self.providers.read().unwrap().clone();
        let routing = self.routing.read().unwrap().clone();
        let payload = ProviderFileConfig {
            providers,
            routing_policy: Some(routing.policy),
            fallback_order: routing.fallback_order,
        };
        let json = serde_json::to_string_pretty(&payload)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        write_config_file(&self.config_dir.join("provider.json"), &json, true)
    }

    fn persist_harnesses_config(&self, cfg: &HarnessesFileConfig) -> std::io::Result<()> {
        let json = serde_json::to_string_pretty(cfg)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        write_config_file(&self.config_dir.join("harnesses.json"), &json, false)
    }

    fn get_harness(&self, id: &str) -> Option<Arc<dyn Harness>> {
        self.harnesses
            .read()
            .unwrap()
            .iter()
            .find(|h| h.id() == id)
            .cloned()
    }

    fn harnesses_snapshot(&self) -> Vec<Arc<dyn Harness>> {
        self.harnesses.read().unwrap().clone()
    }

    fn provider_record(&self, id: &str) -> Option<ProviderRecord> {
        self.providers
            .read()
            .unwrap()
            .iter()
            .find(|p| p.id == id)
            .cloned()
    }

    fn sorted_enabled_provider_ids(&self, fallback_order: &[String]) -> Vec<String> {
        let harnesses = self.harnesses.read().unwrap();
        let registered: HashSet<&str> = harnesses.iter().map(|h| h.id()).collect();
        let disabled = self.disabled_harnesses.read().unwrap();
        let mut providers: Vec<ProviderRecord> = self
            .providers
            .read()
            .unwrap()
            .iter()
            .filter(|p| {
                p.enabled
                    && !p.api_key.trim().is_empty()
                    && registered.contains(p.id.as_str())
                    && !disabled.contains(&p.id)
            })
            .cloned()
            .collect();
        providers.sort_by_key(|p| {
            let order_pos = fallback_order
                .iter()
                .position(|id| id == &p.id)
                .unwrap_or(usize::MAX);
            (p.priority, order_pos)
        });
        providers.into_iter().map(|p| p.id).collect()
    }

    fn quick_is_healthy(&self, harness: &Arc<dyn Harness>) -> bool {
        if self.is_harness_disabled(harness.id()) {
            return false;
        }
        if let Some(cached) = self.cached_health.read().unwrap().get(harness.id()) {
            return cached.status == HealthStatus::Healthy;
        }
        match harness.name() {
            "mock" | "steerable-mock" => true,
            "claude-code" | "acp" => false,
            "openai-compatible" => self
                .provider_record(harness.id())
                .is_some_and(|p| p.enabled && !p.api_key.trim().is_empty()),
            _ => true,
        }
    }

    /// Preferred default harness id according to `routing.policy`.
    pub fn preferred_harness_id(&self) -> Option<String> {
        let routing = self.routing.read().unwrap().clone();
        let harnesses = self.harnesses_snapshot();
        if harnesses.is_empty() {
            return None;
        }
        if routing.policy == RoutingPolicy::Manual {
            return harnesses.first().map(|h| h.id().to_string());
        }

        // 1. First enabled configured provider (sorted by priority, then fallback_order).
        if let Some(id) = self
            .sorted_enabled_provider_ids(&routing.fallback_order)
            .into_iter()
            .next()
        {
            return Some(id);
        }

        // 2. First healthy harness in explicit fallback_order.
        for id in &routing.fallback_order {
            if let Some(h) = harnesses.iter().find(|h| h.id() == id) {
                if self.quick_is_healthy(h) {
                    return Some(h.id().to_string());
                }
            }
        }

        // 3. First healthy non-disabled harness.
        if let Some(h) = harnesses.iter().find(|h| self.quick_is_healthy(h)) {
            return Some(h.id().to_string());
        }

        // 4. First non-disabled harness, else first registered harness.
        let disabled = self.disabled_harnesses.read().unwrap();
        harnesses
            .iter()
            .find(|h| !disabled.contains(h.id()))
            .or_else(|| harnesses.first())
            .map(|h| h.id().to_string())
    }

    /// The preferred harness id according to routing policy (first registered under `Manual`).
    pub fn default_harness_id(&self) -> Option<String> {
        self.preferred_harness_id()
    }

    fn resolve_candidates(
        &self,
        explicit_harness: Option<&str>,
        session_harness: Option<&str>,
        policy: RoutingPolicy,
    ) -> Result<Vec<String>> {
        let routing = self.routing_config();
        let mut candidates: Vec<String> = Vec::new();
        let push_unique = |list: &mut Vec<String>, id: String| {
            if !list.iter().any(|existing| existing == &id) {
                list.push(id);
            }
        };

        if let Some(explicit) = explicit_harness {
            if self.get_harness(explicit).is_none() {
                return Err(CoreError::Harness(format!("unknown harness: {explicit}")));
            }
            if self.is_harness_disabled(explicit) {
                return Err(CoreError::Harness(format!(
                    "harness `{explicit}` is disabled"
                )));
            }
            push_unique(&mut candidates, explicit.to_string());
            if policy != RoutingPolicy::PriorityFallback {
                return Ok(candidates);
            }
        } else if policy == RoutingPolicy::Manual {
            if let Some(sh) = session_harness.filter(|s| self.get_harness(s).is_some()) {
                if self.is_harness_disabled(sh) {
                    return Err(CoreError::Harness(format!("harness `{sh}` is disabled")));
                }
                push_unique(&mut candidates, sh.to_string());
                return Ok(candidates);
            }
            let default_id = self
                .default_harness_id()
                .ok_or_else(|| CoreError::Harness("no harness registered".into()))?;
            if self.is_harness_disabled(&default_id) {
                return Err(CoreError::Harness(format!(
                    "harness `{default_id}` is disabled"
                )));
            }
            return Ok(vec![default_id]);
        } else if let Some(preferred) = self.preferred_harness_id() {
            push_unique(&mut candidates, preferred);
        }

        if policy == RoutingPolicy::PriorityFallback {
            for id in self.sorted_enabled_provider_ids(&routing.fallback_order) {
                push_unique(&mut candidates, id);
            }
            for id in &routing.fallback_order {
                if self.get_harness(id).is_some() && !self.is_harness_disabled(id) {
                    push_unique(&mut candidates, id.clone());
                }
            }
        }

        if candidates.is_empty() {
            return Err(CoreError::Harness("no harness registered".into()));
        }
        Ok(candidates)
    }

    fn merge_options(
        &self,
        base: &TurnOptions,
        session: Option<&Session>,
        provider: Option<&ProviderRecord>,
    ) -> TurnOptions {
        TurnOptions {
            model: base
                .model
                .clone()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    session
                        .and_then(|s| s.model.clone())
                        .filter(|s| !s.trim().is_empty())
                })
                .or_else(|| {
                    provider
                        .map(|p| p.model.clone())
                        .filter(|s| !s.trim().is_empty())
                }),
            temperature: base
                .temperature
                .or_else(|| session.and_then(|s| s.temperature))
                .or_else(|| provider.and_then(|p| p.temperature)),
            max_tokens: base
                .max_tokens
                .or_else(|| session.and_then(|s| s.max_tokens))
                .or_else(|| provider.and_then(|p| p.max_tokens)),
            system_prompt: base
                .system_prompt
                .clone()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    session
                        .and_then(|s| s.system_prompt.clone())
                        .filter(|s| !s.trim().is_empty())
                })
                .or_else(|| {
                    provider
                        .and_then(|p| p.system_prompt.clone())
                        .filter(|s| !s.trim().is_empty())
                }),
            attachments: base.attachments.clone(),
            routing_policy: base.routing_policy,
        }
    }

    /// Drive one turn on harness `harness_id`, persisting both messages.
    pub async fn run_turn(
        &self,
        harness_id: &str,
        session_id: i64,
        prompt: Message,
    ) -> Result<Message> {
        self.run_turn_with_options(harness_id, session_id, prompt, TurnOptions::default())
            .await
    }

    /// Drive one turn on harness `harness_id` with optional settings/attachments.
    pub async fn run_turn_with_options(
        &self,
        harness_id: &str,
        session_id: i64,
        prompt: Message,
        options: TurnOptions,
    ) -> Result<Message> {
        let harness = self
            .get_harness(harness_id)
            .ok_or_else(|| CoreError::Harness(format!("unknown harness: {harness_id}")))?;
        if self.is_harness_disabled(harness_id) {
            return Err(CoreError::Harness(format!(
                "harness `{harness_id}` is disabled"
            )));
        }

        let mut ctx = PluginContext::new();
        ctx.harness_id = Some(harness_id.to_string());
        ctx.session_id = Some(session_id);

        let user_meta = attachment_summary_meta(&options);
        self.store
            .append_message_with_meta(session_id, &prompt, user_meta.as_ref())?;

        let mut prompt = prompt;
        self.plugins.on_before_run(&mut ctx, &mut prompt).await;

        let started = Instant::now();
        let has_overrides = options.model.is_some()
            || options.temperature.is_some()
            || options.max_tokens.is_some()
            || options.system_prompt.is_some()
            || !options.attachments.is_empty();
        let result = if has_overrides {
            let (tx, _rx) = mpsc::unbounded_channel();
            let (_cancel_tx, cancel_rx) = watch::channel(false);
            let session = self.store.get_session(session_id)?;
            let provider = self.provider_record(harness_id);
            let merged = self.merge_options(&options, session.as_ref(), provider.as_ref());
            let mut history = self
                .store
                .list_messages(session_id)?
                .into_iter()
                .map(|m| Message {
                    role: m.role,
                    content: m.content,
                })
                .collect::<Vec<_>>();
            // Drop the prompt we just appended so history holds only prior turns.
            if !history.is_empty() {
                history.pop();
            }
            let turn_seq = self.turn_counter.fetch_add(1, Ordering::Relaxed) + 1;
            harness
                .run_stream(RunContext {
                    turn_id: format!("turn-{session_id}-{turn_seq}"),
                    session_id,
                    prompt: prompt.clone(),
                    history,
                    options: merged,
                    events: tx,
                    cancel: cancel_rx,
                })
                .await
                .map(|o| (o.message, o.usage))
        } else {
            harness.run(prompt).await.map(|m| (m, None))
        };

        let latency_ms = started.elapsed().as_millis() as u64;
        match result {
            Ok((out, usage)) => {
                let model = usage
                    .as_ref()
                    .and_then(|u| u.model.clone())
                    .or_else(|| options.model.clone())
                    .or_else(|| harness.default_model());
                let (in_tok, out_tok, tot_tok) = usage
                    .as_ref()
                    .map(|u| (u.input_tokens, u.output_tokens, u.total_tokens))
                    .unwrap_or((0, 0, 0));
                let _ = self.store.record_usage(
                    Some(session_id),
                    harness_id,
                    model.as_deref(),
                    in_tok,
                    out_tok,
                    tot_tok,
                    Some(latency_ms),
                    true,
                    None,
                );
                self.plugins.on_after_run(&mut ctx, &out).await;
                let meta = json!({
                    "harness_id": harness_id,
                    "usage": usage,
                    "cancelled": false,
                });
                self.store
                    .append_message_with_meta(session_id, &out, Some(&meta))?;
                Ok(out)
            }
            Err(err) => {
                let model = options.model.clone().or_else(|| harness.default_model());
                let _ = self.store.record_usage(
                    Some(session_id),
                    harness_id,
                    model.as_deref(),
                    0,
                    0,
                    0,
                    Some(latency_ms),
                    false,
                    Some(&err.to_string()),
                );
                Err(err)
            }
        }
    }

    /// Execute a streaming turn, emitting `turn.event` notifications and persisting activity/usage.
    pub async fn run_turn_stream(
        &self,
        req: StreamTurnRequest,
        notify: StreamWriter,
    ) -> Result<StreamTurnResult> {
        let routing_policy = req
            .options
            .routing_policy
            .unwrap_or_else(|| self.routing.read().unwrap().policy);

        let role = req
            .role
            .as_deref()
            .filter(|r| !r.trim().is_empty())
            .unwrap_or("user")
            .to_string();

        let (session_id, session_obj, prompt_text, history, append_user) = if req.regenerate {
            let sid = req.session_id.ok_or_else(|| {
                CoreError::Harness("session.regenerate requires session_id".into())
            })?;
            let session = self
                .store
                .get_session(sid)?
                .ok_or_else(|| CoreError::Harness(format!("session not found: {sid}")))?;
            let _ = self.store.delete_last_assistant_message(sid)?;
            let msgs = self.store.list_messages(sid)?;
            let last_user_idx = msgs
                .iter()
                .rposition(|m| m.role == "user")
                .ok_or_else(|| CoreError::Harness("no user message to regenerate".into()))?;
            let prompt_content = msgs[last_user_idx].content.clone();
            let history: Vec<Message> = msgs[..last_user_idx]
                .iter()
                .map(|m| Message {
                    role: m.role.clone(),
                    content: m.content.clone(),
                })
                .collect();
            (sid, session, prompt_content, history, false)
        } else if let Some(resend_seq) = req.resend_seq {
            let sid = req
                .session_id
                .ok_or_else(|| CoreError::Harness("session.resend requires session_id".into()))?;
            let session = self
                .store
                .get_session(sid)?
                .ok_or_else(|| CoreError::Harness(format!("session not found: {sid}")))?;
            let existing = self.store.list_messages(sid)?;
            let saved_content = existing
                .iter()
                .find(|m| m.seq == resend_seq)
                .map(|m| m.content.clone());
            let prompt_content = req
                .content
                .as_deref()
                .map(str::to_string)
                .filter(|s| !s.trim().is_empty())
                .or(saved_content)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| CoreError::Harness("resend requires non-empty content".into()))?;
            let _ = self.store.delete_messages_from_seq(sid, resend_seq)?;
            let history: Vec<Message> = self
                .store
                .list_messages(sid)?
                .into_iter()
                .map(|m| Message {
                    role: m.role,
                    content: m.content,
                })
                .collect();
            (sid, session, prompt_content, history, true)
        } else {
            let prompt_content = req
                .content
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| CoreError::Harness("run.stream requires non-empty content".into()))?
                .to_string();
            match req.session_id {
                Some(sid) => {
                    let session = self
                        .store
                        .get_session(sid)?
                        .ok_or_else(|| CoreError::Harness(format!("session not found: {sid}")))?;
                    let history: Vec<Message> = self
                        .store
                        .list_messages(sid)?
                        .into_iter()
                        .map(|m| Message {
                            role: m.role,
                            content: m.content,
                        })
                        .collect();
                    (sid, session, prompt_content, history, true)
                }
                None => {
                    let candidates =
                        self.resolve_candidates(req.harness_id.as_deref(), None, routing_policy)?;
                    let initial_harness = candidates[0].clone();
                    let title = session_title_from_prompt(&prompt_content);
                    let sid = self.store.create_session(&title, &initial_harness)?;
                    let mut create_ctx = PluginContext::new();
                    create_ctx.session_id = Some(sid);
                    create_ctx.harness_id = Some(initial_harness);
                    self.plugins.on_session_create(&mut create_ctx).await;
                    let session = self.store.get_session(sid)?.ok_or_else(|| {
                        CoreError::Harness("failed to load created session".into())
                    })?;
                    (sid, session, prompt_content, Vec::new(), true)
                }
            }
        };

        let candidates = self.resolve_candidates(
            req.harness_id.as_deref(),
            Some(&session_obj.harness_id),
            routing_policy,
        )?;
        let primary_harness_id = candidates[0].clone();

        // Reject overlapping active turns on the same session.
        {
            let active = self.active_turns.read().await;
            if active.contains_key(&session_id) {
                return Err(CoreError::Harness(format!(
                    "session {session_id} already has an active turn"
                )));
            }
        }

        let mut prompt = Message {
            role,
            content: prompt_text,
        };
        if append_user {
            let user_meta = attachment_summary_meta(&req.options);
            self.store
                .append_message_with_meta(session_id, &prompt, user_meta.as_ref())?;
        }

        let turn_seq = self.turn_counter.fetch_add(1, Ordering::Relaxed) + 1;
        let turn_id = format!("turn-{session_id}-{turn_seq}");
        let mut ctx = PluginContext::new();
        ctx.session_id = Some(session_id);
        ctx.harness_id = Some(primary_harness_id.clone());
        self.plugins.on_before_run(&mut ctx, &mut prompt).await;

        let (cancel_tx, cancel_rx) = watch::channel(false);
        {
            let mut active = self.active_turns.write().await;
            active.insert(
                session_id,
                ActiveTurn {
                    turn_id: turn_id.clone(),
                    harness_id: primary_harness_id.clone(),
                    started_at: utc_now_rfc3339(),
                    cancel_tx: cancel_tx.clone(),
                },
            );
        }
        let mut guard = ActiveTurnGuard {
            active_turns: &self.active_turns,
            session_id,
            turn_id: turn_id.clone(),
            cleaned: false,
        };

        let started_event = TurnEvent::Started {
            session_id,
            harness_id: primary_harness_id.clone(),
            turn_id: turn_id.clone(),
        };
        emit_event(&notify, &self.plugins, &ctx, &started_event).await;

        let saw_completed = Arc::new(AtomicBool::new(false));
        let saw_cancelled = Arc::new(AtomicBool::new(false));
        let (event_tx, mut event_rx) = mpsc::unbounded_channel::<TurnEvent>();

        let forward_notify = notify.clone();
        let forward_saw_completed = Arc::clone(&saw_completed);
        let forward_saw_cancelled = Arc::clone(&saw_cancelled);
        let forward_turn_id = turn_id.clone();
        // Forward events in real time without holding Engine borrows inside spawn.
        let mut last_progress: Option<(String, String)> = None;
        let mut active_harness_id = primary_harness_id.clone();
        let mut final_outcome: Option<std::result::Result<(String, TurnOutput), CoreError>> = None;

        for (idx, candidate_id) in candidates.iter().enumerate() {
            let Some(harness) = self.get_harness(candidate_id) else {
                continue;
            };
            active_harness_id = candidate_id.clone();
            {
                let mut active = self.active_turns.write().await;
                if let Some(entry) = active.get_mut(&session_id) {
                    entry.harness_id = candidate_id.clone();
                }
            }
            ctx.harness_id = Some(candidate_id.clone());

            let provider = self.provider_record(candidate_id);
            let merged_options =
                self.merge_options(&req.options, Some(&session_obj), provider.as_ref());
            let run_ctx = RunContext {
                turn_id: turn_id.clone(),
                session_id,
                prompt: prompt.clone(),
                history: history.clone(),
                options: merged_options.clone(),
                events: event_tx.clone(),
                cancel: cancel_rx.clone(),
            };

            let attempt_started = Instant::now();
            let harness_handle = Arc::clone(&harness);
            let mut run_task =
                tokio::spawn(async move { harness_handle.run_stream(run_ctx).await });

            let attempt_res = loop {
                tokio::select! {
                    biased;
                    maybe_ev = event_rx.recv() => {
                        if let Some(ev) = maybe_ev {
                            self.handle_stream_event(
                                &forward_notify,
                                &ctx,
                                session_id,
                                &forward_turn_id,
                                &ev,
                                &forward_saw_completed,
                                &forward_saw_cancelled,
                                &mut last_progress,
                            ).await;
                        }
                    }
                    join_res = &mut run_task => {
                        break join_res;
                    }
                }
            };

            // Drain any events queued right before the driver returned.
            while let Ok(ev) = event_rx.try_recv() {
                self.handle_stream_event(
                    &forward_notify,
                    &ctx,
                    session_id,
                    &forward_turn_id,
                    &ev,
                    &forward_saw_completed,
                    &forward_saw_cancelled,
                    &mut last_progress,
                )
                .await;
            }

            let elapsed_ms = attempt_started.elapsed().as_millis() as u64;
            let res = match attempt_res {
                Ok(inner) => inner,
                Err(join_err) => Err(CoreError::Harness(format!(
                    "turn task panicked: {join_err}"
                ))),
            };

            match res {
                Ok(out) => {
                    let model = out
                        .usage
                        .as_ref()
                        .and_then(|u| u.model.clone())
                        .or_else(|| merged_options.model.clone())
                        .or_else(|| harness.default_model());
                    let (in_tok, out_tok, tot_tok) = out
                        .usage
                        .as_ref()
                        .map(|u| (u.input_tokens, u.output_tokens, u.total_tokens))
                        .unwrap_or((0, 0, 0));
                    let _ = self.store.record_usage(
                        Some(session_id),
                        candidate_id,
                        model.as_deref(),
                        in_tok,
                        out_tok,
                        tot_tok,
                        Some(elapsed_ms),
                        !out.cancelled,
                        out.cancelled.then_some("cancelled"),
                    );
                    final_outcome = Some(Ok((candidate_id.clone(), out)));
                    break;
                }
                Err(err) => {
                    let model = merged_options
                        .model
                        .clone()
                        .or_else(|| harness.default_model());
                    let _ = self.store.record_usage(
                        Some(session_id),
                        candidate_id,
                        model.as_deref(),
                        0,
                        0,
                        0,
                        Some(elapsed_ms),
                        false,
                        Some(&err.to_string()),
                    );
                    let was_cancelled = *cancel_rx.borrow();
                    if !was_cancelled && idx + 1 < candidates.len() {
                        let next_id = &candidates[idx + 1];
                        let fallback_ev = TurnEvent::Progress {
                            stage: "fallback".to_string(),
                            detail: format!(
                                "{candidate_id} failed ({err}); falling back to {next_id}"
                            ),
                        };
                        self.handle_stream_event(
                            &forward_notify,
                            &ctx,
                            session_id,
                            &forward_turn_id,
                            &fallback_ev,
                            &forward_saw_completed,
                            &forward_saw_cancelled,
                            &mut last_progress,
                        )
                        .await;
                        continue;
                    }
                    final_outcome = Some(Err(err));
                    break;
                }
            }
        }

        drop(event_tx);
        while let Ok(ev) = event_rx.try_recv() {
            self.handle_stream_event(
                &forward_notify,
                &ctx,
                session_id,
                &forward_turn_id,
                &ev,
                &forward_saw_completed,
                &forward_saw_cancelled,
                &mut last_progress,
            )
            .await;
        }

        guard.cleanup().await;

        match final_outcome.unwrap_or_else(|| Err(CoreError::Harness("no harness ran".into()))) {
            Ok((used_harness_id, out)) => {
                ctx.harness_id = Some(used_harness_id.clone());
                let meta = json!({
                    "turn_id": turn_id,
                    "harness_id": used_harness_id,
                    "usage": out.usage,
                    "cancelled": out.cancelled,
                });
                if !out.cancelled || !out.message.content.is_empty() {
                    self.store
                        .append_message_with_meta(session_id, &out.message, Some(&meta))?;
                }
                if out.cancelled && !saw_cancelled.load(Ordering::Relaxed) {
                    let ev = TurnEvent::Cancelled {
                        reason: "cancelled by user".into(),
                    };
                    self.handle_stream_event(
                        &notify,
                        &ctx,
                        session_id,
                        &turn_id,
                        &ev,
                        &saw_completed,
                        &saw_cancelled,
                        &mut last_progress,
                    )
                    .await;
                } else if !out.cancelled && !saw_completed.load(Ordering::Relaxed) {
                    let ev = TurnEvent::Completed {
                        message: out.message.clone(),
                        usage: out.usage.clone(),
                    };
                    self.handle_stream_event(
                        &notify,
                        &ctx,
                        session_id,
                        &turn_id,
                        &ev,
                        &saw_completed,
                        &saw_cancelled,
                        &mut last_progress,
                    )
                    .await;
                }
                self.plugins.on_after_run(&mut ctx, &out.message).await;
                Ok(StreamTurnResult {
                    session_id,
                    harness_id: used_harness_id,
                    turn_id,
                    message: out.message,
                    usage: out.usage,
                    cancelled: out.cancelled,
                })
            }
            Err(err) => {
                let ev = TurnEvent::Error {
                    message: err.to_string(),
                };
                ctx.harness_id = Some(active_harness_id);
                self.handle_stream_event(
                    &notify,
                    &ctx,
                    session_id,
                    &turn_id,
                    &ev,
                    &saw_completed,
                    &saw_cancelled,
                    &mut last_progress,
                )
                .await;
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_stream_event(
        &self,
        notify: &StreamWriter,
        ctx: &PluginContext,
        session_id: i64,
        turn_id: &str,
        event: &TurnEvent,
        saw_completed: &AtomicBool,
        saw_cancelled: &AtomicBool,
        last_progress: &mut Option<(String, String)>,
    ) {
        match event {
            TurnEvent::Completed { .. } => {
                saw_completed.store(true, Ordering::Relaxed);
            }
            TurnEvent::Cancelled { .. } => {
                saw_cancelled.store(true, Ordering::Relaxed);
            }
            _ => {}
        }
        emit_event(notify, &self.plugins, ctx, event).await;
        self.persist_activity_event(session_id, turn_id, event, last_progress);
    }

    fn persist_activity_event(
        &self,
        session_id: i64,
        turn_id: &str,
        event: &TurnEvent,
        last_progress: &mut Option<(String, String)>,
    ) {
        match event {
            TurnEvent::Progress { stage, detail } => {
                let key = (stage.clone(), detail.clone());
                if last_progress.as_ref() == Some(&key) {
                    return;
                }
                *last_progress = Some(key);
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Progress,
                    stage,
                    &truncate_chars(detail, MAX_DETAIL_CHARS),
                    None,
                    "running",
                );
            }
            TurnEvent::ToolCall { id, name, input } => {
                let detail = truncate_chars(&input.to_string(), MAX_DETAIL_CHARS);
                let payload = json!({ "id": id, "name": name, "input": input });
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::ToolCall,
                    name,
                    &detail,
                    Some(&payload),
                    "running",
                );
            }
            TurnEvent::ToolResult {
                id,
                name,
                output,
                is_error,
            } => {
                let detail = truncate_chars(output, MAX_DETAIL_CHARS);
                let payload =
                    json!({ "id": id, "name": name, "output": output, "is_error": is_error });
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::ToolResult,
                    name,
                    &detail,
                    Some(&payload),
                    if *is_error { "error" } else { "completed" },
                );
            }
            TurnEvent::Command {
                command,
                status,
                output,
            } => {
                let detail = output
                    .as_deref()
                    .map(|s| truncate_chars(s, MAX_DETAIL_CHARS))
                    .unwrap_or_default();
                let payload = json!({ "command": command, "status": status, "output": output });
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Command,
                    command,
                    &detail,
                    Some(&payload),
                    status,
                );
            }
            TurnEvent::Diff { path, diff } => {
                let detail = truncate_chars(diff, MAX_DETAIL_CHARS);
                let payload = json!({ "path": path, "diff": diff });
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Diff,
                    path,
                    &detail,
                    Some(&payload),
                    "completed",
                );
            }
            TurnEvent::Usage { usage } => {
                let detail = format!(
                    "{} in / {} out ({} total)",
                    usage.input_tokens, usage.output_tokens, usage.total_tokens
                );
                let payload = serde_json::to_value(usage).ok();
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Usage,
                    "Token usage",
                    &detail,
                    payload.as_ref(),
                    "completed",
                );
            }
            TurnEvent::Steered { content } => {
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Steered,
                    "Turn steered",
                    &truncate_chars(content, MAX_DETAIL_CHARS),
                    None,
                    "ok",
                );
            }
            TurnEvent::Cancelled { reason } => {
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Cancelled,
                    "Turn cancelled",
                    &truncate_chars(reason, MAX_DETAIL_CHARS),
                    None,
                    "cancelled",
                );
            }
            TurnEvent::Error { message } => {
                let _ = self.store.append_activity(
                    Some(session_id),
                    turn_id,
                    ActivityKind::Error,
                    "Turn error",
                    &truncate_chars(message, MAX_DETAIL_CHARS),
                    None,
                    "error",
                );
            }
            TurnEvent::Started { .. }
            | TurnEvent::Delta { .. }
            | TurnEvent::Thinking { .. }
            | TurnEvent::Completed { .. } => {}
        }
    }

    /// Snapshot all currently active turns.
    pub async fn active_turns(&self) -> Vec<ActiveTurnInfo> {
        let map = self.active_turns.read().await;
        let mut out: Vec<ActiveTurnInfo> = map
            .iter()
            .map(|(session_id, active)| ActiveTurnInfo {
                session_id: *session_id,
                turn_id: active.turn_id.clone(),
                harness_id: active.harness_id.clone(),
                started_at: active.started_at.clone(),
            })
            .collect();
        out.sort_by_key(|a| a.session_id);
        out
    }

    /// Signal cancellation for the active turn in `session_id`, if any.
    pub async fn cancel_session(&self, session_id: i64) -> CancelTurnResult {
        let found = {
            let map = self.active_turns.read().await;
            map.get(&session_id).map(|active| {
                let _ = active.cancel_tx.send(true);
                (active.turn_id.clone(), active.harness_id.clone())
            })
        };
        if let Some((turn_id, harness_id)) = found {
            if let Some(harness) = self.get_harness(&harness_id) {
                let _ = harness.cancel(&turn_id).await;
            }
            CancelTurnResult {
                cancelled: true,
                session_id,
                turn_id: Some(turn_id),
            }
        } else {
            CancelTurnResult {
                cancelled: false,
                session_id,
                turn_id: None,
            }
        }
    }

    /// Steer the harness bound to `session_id` if and only if it honestly declares `steer: true`.
    pub async fn steer_session(
        &self,
        session_id: i64,
        content: String,
    ) -> std::result::Result<String, RpcError> {
        let harness_id = {
            let active = self.active_turns.read().await;
            active.get(&session_id).map(|t| t.harness_id.clone())
        }
        .or_else(|| {
            self.store
                .get_session(session_id)
                .ok()
                .flatten()
                .map(|s| s.harness_id)
        })
        .ok_or_else(|| invalid_params(format!("session not found: {session_id}")))?;

        let harness = self
            .get_harness(&harness_id)
            .ok_or_else(|| invalid_params(format!("unknown harness: {harness_id}")))?;
        let caps = harness
            .capabilities()
            .await
            .map_err(|e| internal_error(e.to_string()))?;
        let supports_steer = caps.iter().any(|c| c.name == "steer" && c.supported);
        if !supports_steer {
            return Err(invalid_params(format!(
                "harness `{harness_id}` does not support native mid-turn steering"
            )));
        }
        harness
            .steer(Message {
                role: "user".into(),
                content,
            })
            .await
            .map_err(|e| internal_error(e.to_string()))?;
        Ok(harness_id)
    }

    async fn fast_harness_health(&self, harness: &Arc<dyn Harness>) -> ProviderHealth {
        if self.is_harness_disabled(harness.id()) {
            return ProviderHealth {
                id: harness.id().to_string(),
                name: harness.name().to_string(),
                status: HealthStatus::Unavailable,
                detail: "Disabled in configuration".to_string(),
                remediation: Some("Re-enable this harness in Harnesses settings.".to_string()),
                latency_ms: None,
                model: harness.default_model(),
            };
        }
        if let Some(cached) = self.cached_health.read().unwrap().get(harness.id()) {
            return cached.clone();
        }
        match harness.name() {
            "openai-compatible" => {
                let record = self.provider_record(harness.id());
                let has_key = record
                    .as_ref()
                    .is_some_and(|p| !p.api_key.trim().is_empty());
                if !has_key {
                    ProviderHealth {
                        id: harness.id().to_string(),
                        name: harness.name().to_string(),
                        status: HealthStatus::Unconfigured,
                        detail: "API key is not configured".to_string(),
                        remediation: Some("Add an API key in Settings -> Providers.".to_string()),
                        latency_ms: None,
                        model: harness.default_model(),
                    }
                } else {
                    ProviderHealth {
                        id: harness.id().to_string(),
                        name: harness.name().to_string(),
                        status: HealthStatus::Healthy,
                        detail: "Configured (run health check to probe connectivity)".to_string(),
                        remediation: None,
                        latency_ms: None,
                        model: harness.default_model(),
                    }
                }
            }
            _ => harness.health().await,
        }
    }

    fn public_providers(&self) -> Vec<PublicProviderInfo> {
        let cached = self.cached_health.read().unwrap();
        let mut providers = self.providers.read().unwrap().clone();
        providers.sort_by_key(|p| p.priority);
        providers
            .into_iter()
            .map(|p| {
                let health = cached.get(&p.id).cloned();
                p.to_public(health)
            })
            .collect()
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new(DocStore::in_memory().expect("in-memory store"))
    }
}

fn display_name_for_provider(id: &str) -> String {
    match id {
        "freellmapi" => "FreeLLMAPI".to_string(),
        "openai" => "OpenAI".to_string(),
        other => other.to_string(),
    }
}

fn session_title_from_prompt(prompt: &str) -> String {
    let first_line = prompt
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("chat");
    truncate_chars(first_line, 60)
}

fn attachment_summary_meta(options: &TurnOptions) -> Option<Value> {
    if options.attachments.is_empty() {
        return None;
    }
    let items: Vec<Value> = options
        .attachments
        .iter()
        .map(|att| {
            json!({
                "name": att.name,
                "path": att.path,
                "mime_type": att.mime_type,
                "size_bytes": att.size_bytes,
            })
        })
        .collect();
    Some(json!({ "attachments": items }))
}

async fn emit_event(
    notify: &StreamWriter,
    plugins: &PluginRegistry,
    ctx: &PluginContext,
    event: &TurnEvent,
) {
    if let Ok(val) = serde_json::to_value(event) {
        notify.send("turn.event", val);
    }
    plugins.on_turn_event(ctx, event).await;
}

/// Build the daemon [`Engine`] using config files under `~/.a2all`, environment
/// variables, and optional macOS FreeLLMAPI SQLite settings.
///
/// Always registers `claude-code`, `acp`, and `engine-mock` without blocking
/// startup on external HTTP probes.
pub fn build_daemon_engine(store: DocStore) -> Engine {
    build_daemon_engine_with_config_dir(store, default_config_dir())
}

/// Same as [`build_daemon_engine`] with an explicit config directory (handy for tests).
pub fn build_daemon_engine_with_config_dir(store: DocStore, config_dir: PathBuf) -> Engine {
    let engine = Engine::new(store).with_config_dir(config_dir.clone());

    let loaded_providers = load_provider_file(&config_dir);
    let mut explicit_routing: Option<RoutingConfig> = None;
    let mut provider_records: Vec<ProviderRecord> = Vec::new();
    if let Some((records, routing)) = loaded_providers {
        provider_records = records;
        explicit_routing = routing;
    }

    if !provider_records.iter().any(|p| p.id == "freellmapi") {
        let env_key = std::env::var("FREELLMAPI_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty())
            .or_else(freellmapi_key_from_app);
        if let Some(api_key) = env_key {
            let base_url = std::env::var("FREELLMAPI_BASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_FREELLMAPI_URL.to_string());
            let model = std::env::var("FREELLMAPI_MODEL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_MODEL.to_string());
            provider_records.push(ProviderRecord {
                id: "freellmapi".to_string(),
                name: "FreeLLMAPI".to_string(),
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key,
                model,
                temperature: None,
                max_tokens: None,
                system_prompt: None,
                priority: 0,
                enabled: true,
            });
        }
    }

    if !provider_records.iter().any(|p| p.id == "openai") {
        if let Some(api_key) = std::env::var("OPENAI_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty())
        {
            let base_url = std::env::var("OPENAI_BASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_OPENAI_URL.to_string());
            let model = std::env::var("OPENAI_MODEL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_OPENAI_MODEL.to_string());
            provider_records.push(ProviderRecord {
                id: "openai".to_string(),
                name: "OpenAI".to_string(),
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key,
                model,
                temperature: None,
                max_tokens: None,
                system_prompt: None,
                priority: 10,
                enabled: true,
            });
        }
    }

    let mut has_active_provider = false;
    provider_records.sort_by_key(|p| p.priority);
    for rec in provider_records {
        let enabled = rec.enabled;
        let has_key = !rec.api_key.trim().is_empty();
        let id = rec.id.clone();
        let cfg = rec.to_openai_config();
        engine.upsert_provider_in_memory(rec);
        if has_key {
            engine.register_arc(Arc::new(OpenAiCompatibleDriver::new(id.clone(), cfg)));
            if enabled {
                has_active_provider = true;
            } else {
                engine.set_harness_enabled(&id, false);
            }
        }
    }

    // Load harnesses.json + env overrides and always register claude-code & acp.
    let harnesses_cfg = load_harnesses_file(&config_dir);
    let mut claude_rec = harnesses_cfg.claude_code.unwrap_or_default();
    if let Ok(bin) = std::env::var("A2ALL_CLAUDE_BIN") {
        if !bin.trim().is_empty() {
            claude_rec.binary = bin;
        }
    }
    if let Ok(model) = std::env::var("A2ALL_CLAUDE_MODEL") {
        if !model.trim().is_empty() {
            claude_rec.model = Some(model);
        }
    }
    if let Ok(cwd) = std::env::var("A2ALL_CLAUDE_CWD") {
        if !cwd.trim().is_empty() {
            claude_rec.cwd = Some(cwd);
        }
    }
    let claude_enabled = claude_rec.enabled;
    engine.register_arc(Arc::new(ClaudeCodeDriver::new(
        "claude-code",
        claude_rec.to_config(),
    )));
    if !claude_enabled {
        engine.set_harness_enabled("claude-code", false);
    }

    let mut acp_rec = harnesses_cfg.acp.unwrap_or_default();
    if let Ok(cmd) = std::env::var("A2ALL_ACP_CMD") {
        if !cmd.trim().is_empty() {
            acp_rec.command = cmd;
        }
    }
    if let Ok(args) = std::env::var("A2ALL_ACP_ARGS") {
        if !args.trim().is_empty() {
            acp_rec.args = split_args_env(&args);
        }
    }
    if let Ok(cwd) = std::env::var("A2ALL_ACP_CWD") {
        if !cwd.trim().is_empty() {
            acp_rec.cwd = Some(cwd);
        }
    }
    if let Ok(timeout) = std::env::var("A2ALL_ACP_TIMEOUT") {
        if let Ok(secs) = timeout.trim().parse::<u64>() {
            acp_rec.timeout_secs = Some(secs);
        }
    }
    let acp_enabled = acp_rec.enabled;
    engine.register_arc(Arc::new(AcpDriver::new("acp", acp_rec.to_config())));
    if !acp_enabled {
        engine.set_harness_enabled("acp", false);
    }

    // Always register deterministic offline mock harness.
    engine.register_arc(Arc::new(MockHarness::new("engine-mock")));

    // Default routing prefers configured provider when present, else usable engine-mock.
    let routing = explicit_routing.unwrap_or_else(|| RoutingConfig {
        policy: RoutingPolicy::DefaultProvider,
        fallback_order: if has_active_provider {
            Vec::new()
        } else {
            vec!["engine-mock".to_string()]
        },
    });
    engine.set_routing_config(routing);
    engine
}

/// Serializable view of a harness for RPC responses.
#[derive(Serialize)]
pub struct HarnessInfo {
    pub id: String,
    pub name: String,
    pub capabilities: Vec<a2all_core::HarnessCapability>,
    pub health: ProviderHealth,
    pub default_model: Option<String>,
    pub enabled: bool,
}

/// The engine's RPC service, exposing status, health, sessions, streaming turns,
/// activity logs, harness configuration, and provider management.
pub struct RpcService {
    engine: Engine,
}

impl RpcService {
    pub fn new(engine: Engine) -> Self {
        Self { engine }
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    fn session_json_response(
        &self,
        session_id: i64,
        updated: bool,
    ) -> std::result::Result<Value, RpcError> {
        let session = self
            .engine
            .store()
            .get_session(session_id)
            .map_err(|e| internal_error(e.to_string()))?;
        Ok(json!({ "updated": updated, "session": session }))
    }

    async fn handle_engine_health(&self) -> std::result::Result<Value, RpcError> {
        let stats = self
            .engine
            .store()
            .db_stats()
            .map_err(|e| internal_error(e.to_string()))?;
        let active_turns = self.engine.active_turns().await.len();
        let harnesses = self.engine.harnesses_snapshot();

        // Probe harnesses concurrently so multiple offline HTTP providers don't serialize timeouts.
        let mut set = tokio::task::JoinSet::new();
        for (idx, h) in harnesses.iter().enumerate() {
            let h = Arc::clone(h);
            let disabled = self.engine.is_harness_disabled(h.id());
            set.spawn(async move {
                let health = if disabled {
                    ProviderHealth {
                        id: h.id().to_string(),
                        name: h.name().to_string(),
                        status: HealthStatus::Unavailable,
                        detail: "Disabled in configuration".to_string(),
                        remediation: Some(
                            "Re-enable this harness in Harnesses settings.".to_string(),
                        ),
                        latency_ms: None,
                        model: h.default_model(),
                    }
                } else {
                    h.health().await
                };
                (idx, health)
            });
        }

        let mut results: Vec<(usize, ProviderHealth)> = Vec::with_capacity(harnesses.len());
        while let Some(joined) = set.join_next().await {
            if let Ok(item) = joined {
                results.push(item);
            }
        }
        results.sort_by_key(|(idx, _)| *idx);
        let healths: Vec<ProviderHealth> = results.into_iter().map(|(_, h)| h).collect();

        {
            let mut cache = self.engine.cached_health.write().unwrap();
            for h in &healths {
                cache.insert(h.id.clone(), h.clone());
            }
        }

        let providers = self.engine.public_providers();
        let configured_degraded = providers.iter().any(|p| {
            p.enabled
                && p.has_api_key
                && matches!(
                    p.health.as_ref().map(|h| h.status),
                    Some(HealthStatus::Error | HealthStatus::Unavailable | HealthStatus::Degraded)
                )
        });
        let any_healthy = healths.iter().any(|h| h.status == HealthStatus::Healthy);
        let overall = if configured_degraded || !any_healthy {
            "degraded"
        } else {
            "healthy"
        };

        let routing = self.engine.routing_config();
        let default_provider_id = self.engine.default_harness_id();
        Ok(json!({
            "overall": overall,
            "engine": {
                "status": "healthy",
                "version": env!("CARGO_PKG_VERSION"),
                "uptime_secs": self.engine.started_at.elapsed().as_secs(),
                "active_turns": active_turns,
            },
            "database": {
                "status": "healthy",
                "sessions": stats.sessions,
                "messages": stats.messages,
                "activities": stats.activities,
            },
            "harnesses": healths,
            "providers": providers,
            "routing_policy": routing.policy,
            "fallback_order": routing.fallback_order,
            "default_provider_id": default_provider_id,
        }))
    }

    async fn handle_harness_configure(
        &self,
        params: &Value,
    ) -> std::result::Result<Value, RpcError> {
        let kind = params
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_params("harness.configure requires params.kind"))?;
        let mut file_cfg = load_harnesses_file(&self.engine.config_dir);

        match kind {
            "claude-code" | "claude_code" => {
                let id = params
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("claude-code")
                    .to_string();
                let mut rec = file_cfg.claude_code.clone().unwrap_or_default();
                if let Some(binary) = params.get("binary").and_then(Value::as_str) {
                    if !binary.trim().is_empty() {
                        rec.binary = binary.to_string();
                    }
                }
                if let Some(cwd_val) = params.get("cwd") {
                    rec.cwd = cwd_val
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_string);
                }
                if let Some(model_val) = params.get("model") {
                    rec.model = model_val
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_string);
                }
                if let Some(extra) = params.get("extra_args") {
                    rec.extra_args = parse_string_list(extra)?;
                }
                if let Some(enabled) = params.get("enabled").and_then(Value::as_bool) {
                    rec.enabled = enabled;
                }
                let driver = Arc::new(ClaudeCodeDriver::new(id.clone(), rec.to_config()));
                self.engine.register_arc(driver.clone());
                self.engine.set_harness_enabled(&id, rec.enabled);
                self.engine.cached_health.write().unwrap().remove(&id);
                file_cfg.claude_code = Some(rec.clone());
                self.engine
                    .persist_harnesses_config(&file_cfg)
                    .map_err(|e| internal_error(format!("save harnesses.json: {e}")))?;
                let dyn_driver: Arc<dyn Harness> = driver;
                let health = self.engine.fast_harness_health(&dyn_driver).await;
                Ok(json!({
                    "configured": true,
                    "id": id,
                    "kind": "claude-code",
                    "enabled": rec.enabled,
                    "health": health,
                    "config": rec,
                }))
            }
            "acp" => {
                let id = params
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("acp")
                    .to_string();
                let mut rec = file_cfg.acp.clone().unwrap_or_default();
                if let Some(cmd) = params
                    .get("command")
                    .or_else(|| params.get("binary"))
                    .and_then(Value::as_str)
                {
                    if !cmd.trim().is_empty() {
                        rec.command = cmd.to_string();
                    }
                }
                if let Some(args_val) = params.get("args") {
                    rec.args = parse_string_list(args_val)?;
                }
                if let Some(cwd_val) = params.get("cwd") {
                    rec.cwd = cwd_val
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_string);
                }
                if let Some(timeout_val) = params.get("timeout_secs") {
                    rec.timeout_secs = timeout_val.as_u64();
                }
                if let Some(enabled) = params.get("enabled").and_then(Value::as_bool) {
                    rec.enabled = enabled;
                }
                let driver = Arc::new(AcpDriver::new(id.clone(), rec.to_config()));
                self.engine.register_arc(driver.clone());
                self.engine.set_harness_enabled(&id, rec.enabled);
                self.engine.cached_health.write().unwrap().remove(&id);
                file_cfg.acp = Some(rec.clone());
                self.engine
                    .persist_harnesses_config(&file_cfg)
                    .map_err(|e| internal_error(format!("save harnesses.json: {e}")))?;
                let dyn_driver: Arc<dyn Harness> = driver;
                let health = self.engine.fast_harness_health(&dyn_driver).await;
                Ok(json!({
                    "configured": true,
                    "id": id,
                    "kind": "acp",
                    "enabled": rec.enabled,
                    "health": health,
                    "config": rec,
                }))
            }
            other => Err(invalid_params(format!(
                "unsupported harness kind: {other} (expected \"claude-code\" or \"acp\")"
            ))),
        }
    }

    async fn handle_provider_configure(
        &self,
        params: &Value,
    ) -> std::result::Result<Value, RpcError> {
        let id = params
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("freellmapi")
            .to_string();
        let existing = self.engine.provider_record(&id);

        let api_key = match params.get("api_key") {
            Some(Value::String(k)) => {
                if k.trim().is_empty() {
                    return Err(invalid_params("provider.configure api_key cannot be empty"));
                }
                k.clone()
            }
            Some(Value::Null) | None => existing
                .as_ref()
                .map(|p| p.api_key.clone())
                .filter(|k| !k.trim().is_empty())
                .ok_or_else(|| invalid_params("provider.configure requires params.api_key"))?,
            Some(_) => {
                return Err(invalid_params(
                    "provider.configure api_key must be a string",
                ));
            }
        };

        let base_url = params
            .get("base_url")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim_end_matches('/').to_string())
            .or_else(|| existing.as_ref().map(|p| p.base_url.clone()))
            .unwrap_or_else(|| {
                if id == "openai" {
                    DEFAULT_OPENAI_URL.to_string()
                } else {
                    DEFAULT_FREELLMAPI_URL.to_string()
                }
            });
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|p| p.model.clone()))
            .unwrap_or_else(|| {
                if id == "openai" {
                    DEFAULT_OPENAI_MODEL.to_string()
                } else {
                    DEFAULT_MODEL.to_string()
                }
            });
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|p| p.name.clone()))
            .unwrap_or_else(|| display_name_for_provider(&id));

        let temperature = if let Some(v) = params.get("temperature") {
            if v.is_null() {
                None
            } else {
                Some(
                    v.as_f64()
                        .ok_or_else(|| invalid_params("temperature must be a number"))?
                        as f32,
                )
            }
        } else {
            existing.as_ref().and_then(|p| p.temperature)
        };
        let max_tokens = if let Some(v) = params.get("max_tokens") {
            if v.is_null() {
                None
            } else {
                Some(
                    v.as_u64()
                        .ok_or_else(|| invalid_params("max_tokens must be a positive integer"))?
                        as u32,
                )
            }
        } else {
            existing.as_ref().and_then(|p| p.max_tokens)
        };
        let system_prompt = if let Some(v) = params.get("system_prompt") {
            v.as_str()
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
        } else {
            existing.as_ref().and_then(|p| p.system_prompt.clone())
        };
        let priority = params
            .get("priority")
            .and_then(Value::as_i64)
            .map(|p| p as i32)
            .or_else(|| existing.as_ref().map(|p| p.priority))
            .unwrap_or_else(|| self.engine.providers.read().unwrap().len() as i32);
        let enabled = params
            .get("enabled")
            .and_then(Value::as_bool)
            .or_else(|| existing.as_ref().map(|p| p.enabled))
            .unwrap_or(true);

        let record = ProviderRecord {
            id: id.clone(),
            name,
            base_url: base_url.clone(),
            api_key,
            model: model.clone(),
            temperature,
            max_tokens,
            system_prompt,
            priority,
            enabled,
        };
        let cfg = record.to_openai_config();
        self.engine.upsert_provider_in_memory(record.clone());
        self.engine.set_harness_enabled(&id, enabled);
        self.engine.cached_health.write().unwrap().remove(&id);
        self.engine
            .register_arc(Arc::new(OpenAiCompatibleDriver::new(id.clone(), cfg)));
        self.engine
            .persist_provider_config()
            .map_err(|e| internal_error(format!("save provider.json: {e}")))?;

        let public = record.to_public(None);
        Ok(json!({
            "configured": true,
            "harness_id": id,
            "base_url": base_url,
            "model": model,
            "provider": public,
        }))
    }

    async fn handle_provider_test(&self, params: &Value) -> std::result::Result<Value, RpcError> {
        let id = params
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty());
        let override_key = params
            .get("api_key")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty());
        let override_url = params
            .get("base_url")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty());
        let override_model = params
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty());

        let health = if override_key.is_some() || override_url.is_some() || override_model.is_some()
        {
            let target_id = id.unwrap_or("freellmapi");
            let existing = self.engine.provider_record(target_id);
            let api_key = override_key
                .map(str::to_string)
                .or_else(|| existing.as_ref().map(|p| p.api_key.clone()))
                .unwrap_or_default();
            let base_url = override_url
                .map(str::to_string)
                .or_else(|| existing.as_ref().map(|p| p.base_url.clone()))
                .unwrap_or_else(|| DEFAULT_FREELLMAPI_URL.to_string());
            let model = override_model
                .map(str::to_string)
                .or_else(|| existing.as_ref().map(|p| p.model.clone()))
                .unwrap_or_else(|| DEFAULT_MODEL.to_string());
            let driver = OpenAiCompatibleDriver::new(
                target_id,
                OpenAiCompatibleConfig::new(base_url, api_key, model),
            );
            driver.health().await
        } else {
            let target_id = id
                .map(str::to_string)
                .or_else(|| self.engine.default_harness_id())
                .ok_or_else(|| invalid_params("no harness available to test"))?;
            let harness = self
                .engine
                .get_harness(&target_id)
                .ok_or_else(|| invalid_params(format!("unknown harness: {target_id}")))?;
            let h = harness.health().await;
            self.engine
                .cached_health
                .write()
                .unwrap()
                .insert(target_id, h.clone());
            h
        };

        serde_json::to_value(health).map_err(|e| internal_error(format!("serialize: {e}")))
    }

    async fn handle_provider_models(&self, params: &Value) -> std::result::Result<Value, RpcError> {
        let target_id = params
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .or_else(|| {
                let routing = self.engine.routing_config();
                self.engine
                    .sorted_enabled_provider_ids(&routing.fallback_order)
                    .into_iter()
                    .next()
            })
            .or_else(|| {
                self.engine
                    .providers
                    .read()
                    .unwrap()
                    .first()
                    .map(|p| p.id.clone())
            })
            .unwrap_or_else(|| "freellmapi".to_string());

        let fallback_model = self
            .engine
            .provider_record(&target_id)
            .map(|p| p.model)
            .or_else(|| {
                self.engine
                    .get_harness(&target_id)
                    .and_then(|h| h.default_model())
            })
            .unwrap_or_else(|| DEFAULT_MODEL.to_string());

        let Some(harness) = self.engine.get_harness(&target_id) else {
            return Ok(json!({
                "id": target_id,
                "models": [fallback_model],
                "source": "fallback",
                "error": format!("provider `{target_id}` is not registered"),
            }));
        };

        match harness.fetch_models().await {
            Ok(models) if !models.is_empty() => Ok(json!({
                "id": target_id,
                "models": models,
                "source": "upstream",
            })),
            Ok(_) => Ok(json!({
                "id": target_id,
                "models": [fallback_model],
                "source": "fallback",
            })),
            Err(err) => Ok(json!({
                "id": target_id,
                "models": [fallback_model],
                "source": "fallback",
                "error": err.to_string(),
            })),
        }
    }
}

fn parse_string_list(value: &Value) -> std::result::Result<Vec<String>, RpcError> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    if let Some(arr) = value.as_array() {
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .ok_or_else(|| invalid_params("expected array of strings"))?;
            out.push(s.to_string());
        }
        return Ok(out);
    }
    if let Some(s) = value.as_str() {
        return Ok(split_args_env(s));
    }
    Err(invalid_params("expected array of strings or string"))
}

fn parse_turn_options(value: Option<&Value>) -> std::result::Result<TurnOptions, RpcError> {
    match value {
        None | Some(Value::Null) => Ok(TurnOptions::default()),
        Some(v) => serde_json::from_value(v.clone())
            .map_err(|e| invalid_params(format!("invalid options: {e}"))),
    }
}

fn merge_session_settings(
    existing: &Session,
    params: &Value,
) -> std::result::Result<SessionSettings, RpcError> {
    let mut settings = SessionSettings {
        model: existing.model.clone(),
        temperature: existing.temperature,
        max_tokens: existing.max_tokens,
        system_prompt: existing.system_prompt.clone(),
    };
    let Some(obj) = params.as_object() else {
        return Ok(settings);
    };
    if let Some(v) = obj.get("model") {
        settings.model = v
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string);
    }
    if let Some(v) = obj.get("temperature") {
        settings.temperature = if v.is_null() {
            None
        } else {
            Some(
                v.as_f64()
                    .ok_or_else(|| invalid_params("temperature must be a number"))?
                    as f32,
            )
        };
    }
    if let Some(v) = obj.get("max_tokens") {
        settings.max_tokens = if v.is_null() {
            None
        } else {
            Some(
                v.as_u64()
                    .ok_or_else(|| invalid_params("max_tokens must be a positive integer"))?
                    as u32,
            )
        };
    }
    if let Some(v) = obj.get("system_prompt") {
        settings.system_prompt = v
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string);
    }
    Ok(settings)
}

#[async_trait::async_trait]
impl ConcurrentService for RpcService {
    async fn on_request(
        &self,
        method: &str,
        params: &Value,
        notify: StreamWriter,
    ) -> std::result::Result<Value, RpcError> {
        match method {
            "engine.status" => {
                let sessions = self
                    .engine
                    .store()
                    .list_sessions()
                    .map_err(|e| internal_error(e.to_string()))?;
                let active_turns = self.engine.active_turns().await.len();
                Ok(json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "harnesses": self.engine.harnesses_snapshot().len(),
                    "sessions": sessions.len(),
                    "active_turns": active_turns,
                }))
            }
            "engine.health" => self.handle_engine_health().await,
            "harness.list" => {
                let mut list = Vec::new();
                for harness in self.engine.harnesses_snapshot() {
                    let caps = harness
                        .capabilities()
                        .await
                        .map_err(|e| internal_error(e.to_string()))?;
                    let health = self.engine.fast_harness_health(&harness).await;
                    let enabled = !self.engine.is_harness_disabled(harness.id());
                    list.push(HarnessInfo {
                        id: harness.id().into(),
                        name: harness.name().into(),
                        capabilities: caps,
                        health,
                        default_model: harness.default_model(),
                        enabled,
                    });
                }
                serde_json::to_value(list).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "harness.configure" => self.handle_harness_configure(params).await,
            "session.create" => {
                let title = params
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("session");
                let harness_id = match params
                    .get("harness_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    Some(id) => {
                        if self.engine.get_harness(id).is_none() {
                            return Err(invalid_params(format!("unknown harness: {id}")));
                        }
                        id.to_string()
                    }
                    None => self
                        .engine
                        .default_harness_id()
                        .ok_or_else(|| invalid_params("no harness registered"))?,
                };
                let id = self
                    .engine
                    .store()
                    .create_session(title, &harness_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                if let Some(settings_val) = params.get("settings").filter(|v| !v.is_null()) {
                    let settings: SessionSettings = serde_json::from_value(settings_val.clone())
                        .map_err(|e| invalid_params(format!("invalid settings: {e}")))?;
                    self.engine
                        .store()
                        .update_session_settings(id, &settings)
                        .map_err(|e| internal_error(e.to_string()))?;
                }
                let mut ctx = PluginContext::new();
                ctx.session_id = Some(id);
                ctx.harness_id = Some(harness_id.clone());
                self.engine.plugins().on_session_create(&mut ctx).await;
                Ok(json!({ "id": id, "harness_id": harness_id, "title": title }))
            }
            "session.list" => {
                let has_filter = params.get("filter").is_some_and(|v| !v.is_null())
                    || params.get("query").is_some_and(|v| !v.is_null())
                    || params.get("harness_id").is_some_and(|v| !v.is_null());
                let sessions = if has_filter {
                    let filter: SessionFilter = match params.get("filter") {
                        None | Some(Value::Null) => SessionFilter::Active,
                        Some(v) => serde_json::from_value(v.clone())
                            .map_err(|e| invalid_params(format!("invalid filter: {e}")))?,
                    };
                    let query = params
                        .get("query")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty());
                    let harness_id = params
                        .get("harness_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty());
                    self.engine
                        .store()
                        .list_sessions_filtered(filter, query, harness_id)
                        .map_err(|e| internal_error(e.to_string()))?
                } else {
                    self.engine
                        .store()
                        .list_sessions()
                        .map_err(|e| internal_error(e.to_string()))?
                };
                serde_json::to_value(sessions)
                    .map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.search" => {
                let query = params
                    .get("query")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_params("session.search requires params.query"))?;
                let include_archived = params
                    .get("include_archived")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let include_trashed = params
                    .get("include_trashed")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let hits = self
                    .engine
                    .store()
                    .search_sessions(query, include_archived, include_trashed)
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(hits).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.messages" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.messages requires params.session_id"))?;
                let messages = self
                    .engine
                    .store()
                    .list_messages(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(messages)
                    .map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.delete" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.delete requires params.session_id"))?;
                let deleted = self
                    .engine
                    .store()
                    .delete_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(json!({ "deleted": deleted }))
            }
            "session.rename" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.rename requires params.session_id"))?;
                let title = params
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid_params("session.rename requires non-empty title"))?;
                let updated = self
                    .engine
                    .store()
                    .rename_session(session_id, title)
                    .map_err(|e| internal_error(e.to_string()))?;
                self.session_json_response(session_id, updated)
            }
            "session.pin" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.pin requires params.session_id"))?;
                let pinned = params
                    .get("pinned")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| invalid_params("session.pin requires params.pinned"))?;
                let updated = self
                    .engine
                    .store()
                    .set_session_pinned(session_id, pinned)
                    .map_err(|e| internal_error(e.to_string()))?;
                self.session_json_response(session_id, updated)
            }
            "session.archive" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.archive requires params.session_id"))?;
                let archived = params
                    .get("archived")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| invalid_params("session.archive requires params.archived"))?;
                let updated = self
                    .engine
                    .store()
                    .set_session_archived(session_id, archived)
                    .map_err(|e| internal_error(e.to_string()))?;
                self.session_json_response(session_id, updated)
            }
            "session.trash" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.trash requires params.session_id"))?;
                let updated = self
                    .engine
                    .store()
                    .trash_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                self.session_json_response(session_id, updated)
            }
            "session.restore" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.restore requires params.session_id"))?;
                let updated = self
                    .engine
                    .store()
                    .restore_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                self.session_json_response(session_id, updated)
            }
            "session.empty_trash" => {
                let deleted = self
                    .engine
                    .store()
                    .empty_trash()
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(json!({ "deleted": deleted }))
            }
            "session.duplicate" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| {
                        invalid_params("session.duplicate requires params.session_id")
                    })?;
                let title_override = params
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty());
                let new_id = self
                    .engine
                    .store()
                    .duplicate_session(session_id, title_override)
                    .map_err(|e| internal_error(e.to_string()))?
                    .ok_or_else(|| invalid_params(format!("session not found: {session_id}")))?;
                let session = self
                    .engine
                    .store()
                    .get_session(new_id)
                    .map_err(|e| internal_error(e.to_string()))?
                    .ok_or_else(|| internal_error("duplicated session missing"))?;
                serde_json::to_value(session).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.update_settings" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| {
                        invalid_params("session.update_settings requires params.session_id")
                    })?;
                let existing = self
                    .engine
                    .store()
                    .get_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?
                    .ok_or_else(|| invalid_params(format!("session not found: {session_id}")))?;
                let settings = merge_session_settings(&existing, params)?;
                self.engine
                    .store()
                    .update_session_settings(session_id, &settings)
                    .map_err(|e| internal_error(e.to_string()))?;
                let updated = self
                    .engine
                    .store()
                    .get_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?
                    .ok_or_else(|| internal_error("updated session missing"))?;
                serde_json::to_value(updated).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.export" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.export requires params.session_id"))?;
                let format = params
                    .get("format")
                    .and_then(Value::as_str)
                    .unwrap_or("markdown");
                let exported = self
                    .engine
                    .store()
                    .export_session(session_id, format)
                    .map_err(|e| invalid_params(e.to_string()))?
                    .ok_or_else(|| invalid_params(format!("session not found: {session_id}")))?;
                serde_json::to_value(exported)
                    .map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.active" => {
                let active = self.engine.active_turns().await;
                serde_json::to_value(active).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.cancel" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.cancel requires params.session_id"))?;
                let res = self.engine.cancel_session(session_id).await;
                serde_json::to_value(res).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.steer" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.steer requires params.session_id"))?;
                let content = params
                    .get("content")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("session.steer requires params.content"))?;
                let harness_id = self
                    .engine
                    .steer_session(session_id, content.to_string())
                    .await?;
                Ok(json!({
                    "steered": true,
                    "session_id": session_id,
                    "harness_id": harness_id,
                }))
            }
            "session.regenerate" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| {
                        invalid_params("session.regenerate requires params.session_id")
                    })?;
                let harness_id = params
                    .get("harness_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string);
                let options = parse_turn_options(params.get("options"))?;
                let out = self
                    .engine
                    .run_turn_stream(
                        StreamTurnRequest {
                            session_id: Some(session_id),
                            harness_id,
                            role: None,
                            content: None,
                            options,
                            regenerate: true,
                            resend_seq: None,
                        },
                        notify,
                    )
                    .await
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(out).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.resend" => {
                let session_id = params
                    .get("session_id")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_params("session.resend requires params.session_id"))?;
                let resend_seq = match params.get("seq").and_then(Value::as_i64) {
                    Some(seq) => seq,
                    None => self
                        .engine
                        .store()
                        .list_messages(session_id)
                        .map_err(|e| internal_error(e.to_string()))?
                        .into_iter()
                        .rev()
                        .find(|m| m.role == "user")
                        .map(|m| m.seq)
                        .ok_or_else(|| invalid_params("no user message to resend"))?,
                };
                let content = params
                    .get("content")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let harness_id = params
                    .get("harness_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string);
                let options = parse_turn_options(params.get("options"))?;
                let out = self
                    .engine
                    .run_turn_stream(
                        StreamTurnRequest {
                            session_id: Some(session_id),
                            harness_id,
                            role: Some("user".to_string()),
                            content,
                            options,
                            regenerate: false,
                            resend_seq: Some(resend_seq),
                        },
                        notify,
                    )
                    .await
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(out).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "activity.list" => {
                let session_id = params.get("session_id").and_then(Value::as_i64);
                let kind = match params
                    .get("kind")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    Some(k) => Some(
                        k.parse::<ActivityKind>()
                            .map_err(|e| invalid_params(e.to_string()))?,
                    ),
                    None => None,
                };
                let limit = params
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|n| n.clamp(1, MAX_ACTIVITY_LIMIT as u64) as usize)
                    .unwrap_or(100);
                let entries = self
                    .engine
                    .store()
                    .list_activities(session_id, kind, limit)
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(entries).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "provider.list" => {
                let routing = self.engine.routing_config();
                Ok(json!({
                    "providers": self.engine.public_providers(),
                    "routing_policy": routing.policy,
                    "fallback_order": routing.fallback_order,
                    "default_provider_id": self.engine.default_harness_id(),
                }))
            }
            "provider.configure" => self.handle_provider_configure(params).await,
            "provider.clear" => {
                let id = params
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("freellmapi");
                self.engine.clear_openai_compatible(id);
                self.engine
                    .persist_provider_config()
                    .map_err(|e| internal_error(format!("save provider.json: {e}")))?;
                Ok(json!({ "configured": false, "id": id }))
            }
            "provider.models" => self.handle_provider_models(params).await,
            "provider.test" => self.handle_provider_test(params).await,
            "provider.usage" => {
                let session_id = params.get("session_id").and_then(Value::as_i64);
                let summary = self
                    .engine
                    .store()
                    .usage_summary(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(summary).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "provider.routing.get" => {
                let routing = self.engine.routing_config();
                Ok(json!({
                    "policy": routing.policy,
                    "fallback_order": routing.fallback_order,
                    "default_provider_id": self.engine.default_harness_id(),
                }))
            }
            "provider.routing.set" => {
                let mut routing = self.engine.routing_config();
                if let Some(policy_val) = params.get("policy").filter(|v| !v.is_null()) {
                    routing.policy = serde_json::from_value(policy_val.clone())
                        .map_err(|e| invalid_params(format!("invalid routing policy: {e}")))?;
                }
                if let Some(order_val) = params.get("fallback_order").filter(|v| !v.is_null()) {
                    routing.fallback_order = parse_string_list(order_val)?;
                }
                self.engine.set_routing_config(routing.clone());
                self.engine
                    .persist_provider_config()
                    .map_err(|e| internal_error(format!("save provider.json: {e}")))?;
                Ok(json!({
                    "policy": routing.policy,
                    "fallback_order": routing.fallback_order,
                    "default_provider_id": self.engine.default_harness_id(),
                }))
            }
            "run.turn" => {
                let content = params
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_params("run.turn requires params.content"))?;
                let role = params.get("role").and_then(Value::as_str).unwrap_or("user");
                let options = parse_turn_options(params.get("options"))?;
                let prompt = Message {
                    role: role.into(),
                    content: content.to_string(),
                };
                let harness_id = params
                    .get("harness_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .or_else(|| self.engine.default_harness_id())
                    .ok_or_else(|| invalid_params("run.turn requires a registered harness"))?;
                let session_id = match params.get("session_id").and_then(Value::as_i64) {
                    Some(id) => id,
                    None => self
                        .engine
                        .store()
                        .create_session("rpc", &harness_id)
                        .map_err(|e| internal_error(e.to_string()))?,
                };
                let message = self
                    .engine
                    .run_turn_with_options(&harness_id, session_id, prompt, options)
                    .await
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(json!({
                    "session_id": session_id,
                    "harness_id": harness_id,
                    "message": message,
                }))
            }
            "run.stream" => {
                let session_id = params.get("session_id").and_then(Value::as_i64);
                let harness_id = params
                    .get("harness_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string);
                let role = params
                    .get("role")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let content = params
                    .get("content")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let options = parse_turn_options(params.get("options"))?;
                let regenerate = params
                    .get("regenerate")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let resend_seq = params.get("resend_seq").and_then(Value::as_i64);
                let out = self
                    .engine
                    .run_turn_stream(
                        StreamTurnRequest {
                            session_id,
                            harness_id,
                            role,
                            content,
                            options,
                            regenerate,
                            resend_seq,
                        },
                        notify,
                    )
                    .await
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(out).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            _ => Err(method_not_found(method)),
        }
    }
}

#[async_trait::async_trait]
impl Service for RpcService {
    async fn on_request(
        &mut self,
        method: &str,
        params: &Value,
    ) -> std::result::Result<Value, RpcError> {
        <Self as ConcurrentService>::on_request(self, method, params, StreamWriter::noop()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use a2all_harness::SteerableMockHarness;
    use a2all_rpc::{serve_concurrent, Client};
    use std::sync::Mutex;
    use tokio::net::UnixListener;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "a2all-engine-test-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn test_service() -> RpcService {
        let engine = Engine::default()
            .with_config_dir(temp_dir("svc"))
            .with_mock("m");
        RpcService::new(engine)
    }

    #[tokio::test]
    async fn service_status() {
        let mut svc = test_service();
        let res = Service::on_request(&mut svc, "engine.status", &Value::Null)
            .await
            .expect("ok");
        assert_eq!(res["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(res["harnesses"], 1);
        assert_eq!(res["sessions"], 0);
        assert_eq!(res["active_turns"], 0);
    }

    #[tokio::test]
    async fn service_list() {
        let mut svc = test_service();
        let list = Service::on_request(&mut svc, "harness.list", &Value::Null)
            .await
            .expect("ok");
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["name"], "mock");
        assert_eq!(list[0]["id"], "m");
        assert_eq!(list[0]["health"]["status"], "healthy");
    }

    #[tokio::test]
    async fn service_run_turn_persists_messages() {
        let mut svc = test_service();
        let params = json!({ "content": "ping" });
        let out = Service::on_request(&mut svc, "run.turn", &params)
            .await
            .expect("ok");
        let session_id = out["session_id"].as_i64().expect("session id");
        assert_eq!(out["message"]["content"], "[m echo] ping");

        let msgs = Service::on_request(
            &mut svc,
            "session.messages",
            &json!({ "session_id": session_id }),
        )
        .await
        .expect("messages");
        assert_eq!(msgs.as_array().unwrap().len(), 2);
        assert_eq!(msgs[0]["role"], "user");
        assert_eq!(msgs[1]["role"], "assistant");
    }

    #[tokio::test]
    async fn service_delete_session() {
        let mut svc = test_service();
        let params = json!({ "title": "delete me" });
        let created = Service::on_request(&mut svc, "session.create", &params)
            .await
            .expect("create");
        let session_id = created["id"].as_i64().expect("session id");

        let deleted = Service::on_request(
            &mut svc,
            "session.delete",
            &json!({ "session_id": session_id }),
        )
        .await
        .expect("delete");
        assert_eq!(deleted["deleted"], true);

        let missing = Service::on_request(
            &mut svc,
            "session.delete",
            &json!({ "session_id": session_id }),
        )
        .await
        .expect("delete missing");
        assert_eq!(missing["deleted"], false);
    }

    #[tokio::test]
    async fn service_unknown_method() {
        let mut svc = test_service();
        let err = Service::on_request(&mut svc, "nope", &Value::Null)
            .await
            .expect_err("err");
        assert_eq!(err.code, a2all_rpc::METHOD_NOT_FOUND);
    }

    #[test]
    fn engine_routes_by_harness_id() {
        let engine = Engine::default().with_mock("a").with_mock("b");
        assert_eq!(engine.default_harness_id().as_deref(), Some("a"));
    }

    #[tokio::test]
    async fn run_turn_fires_plugins() {
        struct CapturePlugin {
            events: Mutex<Vec<String>>,
        }
        impl CapturePlugin {
            fn new() -> Self {
                Self {
                    events: Mutex::new(Vec::new()),
                }
            }
        }
        #[async_trait::async_trait]
        impl Plugin for CapturePlugin {
            fn id(&self) -> &str {
                "capture"
            }
            async fn on_before_run(&self, _ctx: &mut PluginContext, _prompt: &mut Message) {
                self.events.lock().unwrap().push("before".into());
            }
            async fn on_after_run(&self, _ctx: &mut PluginContext, _response: &Message) {
                self.events.lock().unwrap().push("after".into());
            }
        }
        let engine = Engine::default()
            .with_config_dir(temp_dir("plugin"))
            .with_mock("m")
            .with_plugin(Box::new(CapturePlugin::new()));
        let mut svc = RpcService::new(engine);
        let params = json!({ "content": "hello plugin" });
        let out = Service::on_request(&mut svc, "run.turn", &params)
            .await
            .expect("ok");
        assert_eq!(out["message"]["content"], "[m echo] hello plugin");
    }

    #[tokio::test]
    async fn build_daemon_engine_registers_default_harnesses() {
        let dir = temp_dir("daemon-defaults");
        let engine =
            build_daemon_engine_with_config_dir(DocStore::in_memory().expect("store"), dir.clone());
        let ids: Vec<String> = engine
            .harnesses_snapshot()
            .into_iter()
            .map(|h| h.id().to_string())
            .collect();
        assert!(ids.contains(&"claude-code".to_string()));
        assert!(ids.contains(&"acp".to_string()));
        assert!(ids.contains(&"engine-mock".to_string()));
        // Without a configured API key provider, daemon prefers engine-mock out of the box.
        assert_eq!(
            engine.preferred_harness_id().as_deref(),
            Some("engine-mock")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn build_daemon_engine_reads_legacy_provider_json() {
        let dir = temp_dir("legacy-provider");
        std::fs::write(
            dir.join("provider.json"),
            r#"{"api_key":"sk-test-123456","base_url":"http://127.0.0.1:9999/v1","model":"demo-m"}"#,
        )
        .expect("write legacy provider.json");
        let engine =
            build_daemon_engine_with_config_dir(DocStore::in_memory().expect("store"), dir.clone());
        assert_eq!(engine.preferred_harness_id().as_deref(), Some("freellmapi"));
        let svc = RpcService::new(engine);
        let list = <RpcService as ConcurrentService>::on_request(
            &svc,
            "provider.list",
            &Value::Null,
            StreamWriter::noop(),
        )
        .await
        .expect("provider.list");
        assert_eq!(list["providers"][0]["id"], "freellmapi");
        assert_eq!(list["providers"][0]["has_api_key"], true);
        assert!(list["providers"][0].get("api_key").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn streaming_turn_and_concurrent_cancel_over_unix_socket() {
        let dir = temp_dir("stream-cancel");
        let sock = dir.join("test.sock");
        let engine = Engine::default()
            .with_config_dir(dir.clone())
            .with_mock("m");
        let svc = Arc::new(RpcService::new(engine));
        let listener = UnixListener::bind(&sock).expect("bind");
        let server = tokio::spawn(async move {
            let _ = serve_concurrent(listener, svc).await;
        });

        let mut client = Client::connect(&sock).await.expect("connect");
        let created = client
            .call("session.create", Some(json!({ "title": "stream test" })))
            .await
            .expect("create");
        let session_id = created["id"].as_i64().unwrap();

        // Normal streaming turn with /tools emits tool events and persists activities.
        let mut event_types = Vec::new();
        let res = client
            .call_stream(
                "run.stream",
                Some(json!({
                    "session_id": session_id,
                    "content": "/tools hello stream",
                })),
                |method, params| {
                    assert_eq!(method, "turn.event");
                    if let Some(t) = params.get("type").and_then(Value::as_str) {
                        event_types.push(t.to_string());
                    }
                },
            )
            .await
            .expect("stream ok");
        assert_eq!(res["cancelled"], false);
        assert_eq!(res["message"]["content"], "[m echo] /tools hello stream");
        assert!(event_types.iter().any(|t| t == "started"));
        assert!(event_types.iter().any(|t| t == "delta"));
        assert!(event_types.iter().any(|t| t == "tool_call"));
        assert!(event_types.iter().any(|t| t == "completed"));

        let activities = client
            .call("activity.list", Some(json!({ "session_id": session_id })))
            .await
            .expect("activities");
        assert!(!activities.as_array().unwrap().is_empty());

        let usage = client
            .call("provider.usage", Some(json!({ "session_id": session_id })))
            .await
            .expect("usage");
        assert_eq!(usage["total_requests"], 1);

        // Concurrent cancel mid-stream.
        let long_prompt = (0..40)
            .map(|i| format!("word{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut started_tx = Some(started_tx);
        let stream_sock = sock.clone();
        let stream_task = tokio::spawn(async move {
            let mut c = Client::connect(&stream_sock).await.expect("connect");
            c.call_stream(
                "run.stream",
                Some(json!({
                    "session_id": session_id,
                    "content": long_prompt,
                })),
                |_method, params| {
                    if params.get("type").and_then(Value::as_str) == Some("delta") {
                        if let Some(tx) = started_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                },
            )
            .await
            .expect("cancelled stream returns ok")
        });

        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("saw first delta")
            .expect("oneshot");

        let mut cancel_client = Client::connect(&sock).await.expect("cancel connect");
        let cancel_out = cancel_client
            .call("session.cancel", Some(json!({ "session_id": session_id })))
            .await
            .expect("cancel call");
        assert_eq!(cancel_out["cancelled"], true);

        let cancelled_res = tokio::time::timeout(Duration::from_secs(5), stream_task)
            .await
            .expect("stream exited promptly")
            .expect("join");
        assert_eq!(cancelled_res["cancelled"], true);

        let active = cancel_client
            .call("session.active", None)
            .await
            .expect("active");
        assert_eq!(active.as_array().unwrap().len(), 0);

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn steer_honors_capabilities_on_mock_and_steerable_mock() {
        let dir = temp_dir("steer");
        let sock = dir.join("steer.sock");
        let engine = Engine::default()
            .with_config_dir(dir.clone())
            .with_mock("plain");
        let steerable = Arc::new(
            SteerableMockHarness::new("steerable").with_chunk_delay(Duration::from_millis(25)),
        );
        engine.register_arc(steerable);
        let svc = Arc::new(RpcService::new(engine));
        let listener = UnixListener::bind(&sock).expect("bind");
        let server = tokio::spawn(async move {
            let _ = serve_concurrent(listener, svc).await;
        });

        let mut client = Client::connect(&sock).await.expect("connect");
        let plain_s = client
            .call("session.create", Some(json!({ "harness_id": "plain" })))
            .await
            .expect("create plain")["id"]
            .as_i64()
            .unwrap();
        let err = client
            .call(
                "session.steer",
                Some(json!({ "session_id": plain_s, "content": "nope" })),
            )
            .await
            .expect_err("plain mock must reject steering");
        assert!(err
            .to_string()
            .contains("does not support native mid-turn steering"));

        let steer_s = client
            .call("session.create", Some(json!({ "harness_id": "steerable" })))
            .await
            .expect("create steerable")["id"]
            .as_i64()
            .unwrap();
        let (delta_tx, delta_rx) = tokio::sync::oneshot::channel();
        let mut delta_tx = Some(delta_tx);
        let stream_sock = sock.clone();
        let stream_task = tokio::spawn(async move {
            let mut c = Client::connect(&stream_sock).await.expect("connect");
            let mut saw_steered = false;
            let res = c
                .call_stream(
                    "run.stream",
                    Some(json!({
                        "session_id": steer_s,
                        "content": "one two three four five six",
                    })),
                    |_m, params| match params.get("type").and_then(Value::as_str) {
                        Some("delta") => {
                            if let Some(tx) = delta_tx.take() {
                                let _ = tx.send(());
                            }
                        }
                        Some("steered") => saw_steered = true,
                        _ => {}
                    },
                )
                .await
                .expect("steerable stream ok");
            (res, saw_steered)
        });

        tokio::time::timeout(Duration::from_secs(5), delta_rx)
            .await
            .expect("delta")
            .expect("oneshot");

        let steer_res = client
            .call(
                "session.steer",
                Some(json!({ "session_id": steer_s, "content": "focus tests" })),
            )
            .await
            .expect("steer ok");
        assert_eq!(steer_res["steered"], true);

        let (out, saw_steered) = stream_task.await.expect("join");
        assert!(saw_steered);
        assert!(out["message"]["content"]
            .as_str()
            .unwrap()
            .contains("[steered: focus tests]"));

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn thread_lifecycle_search_export_regenerate_and_resend() {
        let dir = temp_dir("lifecycle");
        let engine = Engine::default()
            .with_config_dir(dir.clone())
            .with_mock("m");
        let svc = RpcService::new(engine);
        let call = |method: &'static str, params: Value| {
            let svc = &svc;
            async move {
                <RpcService as ConcurrentService>::on_request(
                    svc,
                    method,
                    &params,
                    StreamWriter::noop(),
                )
                .await
            }
        };

        let created = call("session.create", json!({ "title": "alpha" }))
            .await
            .expect("create");
        let sid = created["id"].as_i64().unwrap();

        call(
            "session.rename",
            json!({ "session_id": sid, "title": "beta thread" }),
        )
        .await
        .expect("rename");
        call("session.pin", json!({ "session_id": sid, "pinned": true }))
            .await
            .expect("pin");
        let updated = call(
            "session.update_settings",
            json!({
                "session_id": sid,
                "model": "gpt-custom",
                "temperature": 0.3,
                "max_tokens": 512,
                "system_prompt": "Be brief"
            }),
        )
        .await
        .expect("settings");
        assert_eq!(updated["model"], "gpt-custom");
        assert_eq!(updated["max_tokens"], 512);

        call(
            "run.stream",
            json!({ "session_id": sid, "content": "unique needle message" }),
        )
        .await
        .expect("stream");

        let hits = call("session.search", json!({ "query": "needle" }))
            .await
            .expect("search");
        assert_eq!(hits.as_array().unwrap().len(), 1);

        let exported_md = call(
            "session.export",
            json!({ "session_id": sid, "format": "markdown" }),
        )
        .await
        .expect("export md");
        assert!(exported_md["content"]
            .as_str()
            .unwrap()
            .contains("beta thread"));

        let exported_json = call(
            "session.export",
            json!({ "session_id": sid, "format": "json" }),
        )
        .await
        .expect("export json");
        assert!(exported_json["content"]
            .as_str()
            .unwrap()
            .contains("unique needle message"));

        // Regenerate keeps user message count and replaces assistant response.
        let regen = call("session.regenerate", json!({ "session_id": sid }))
            .await
            .expect("regenerate");
        assert_eq!(
            regen["message"]["content"],
            "[m echo] unique needle message"
        );
        let msgs = call("session.messages", json!({ "session_id": sid }))
            .await
            .expect("msgs");
        assert_eq!(msgs.as_array().unwrap().len(), 2);

        // Resend edits from seq 1.
        let resend = call(
            "session.resend",
            json!({ "session_id": sid, "seq": 1, "content": "edited prompt" }),
        )
        .await
        .expect("resend");
        assert_eq!(resend["message"]["content"], "[m echo] edited prompt");

        // Duplicate, archive, trash, restore, trash + empty_trash.
        let dup = call("session.duplicate", json!({ "session_id": sid }))
            .await
            .expect("dup");
        let dup_id = dup["id"].as_i64().unwrap();
        assert_ne!(dup_id, sid);

        call(
            "session.archive",
            json!({ "session_id": dup_id, "archived": true }),
        )
        .await
        .expect("archive");
        let archived = call("session.list", json!({ "filter": "archived" }))
            .await
            .expect("archived list");
        assert_eq!(archived.as_array().unwrap().len(), 1);

        call("session.trash", json!({ "session_id": dup_id }))
            .await
            .expect("trash");
        call("session.restore", json!({ "session_id": dup_id }))
            .await
            .expect("restore");
        let restored = call("session.list", json!({ "filter": "active" }))
            .await
            .expect("active list");
        assert_eq!(restored.as_array().unwrap().len(), 2);

        call("session.trash", json!({ "session_id": dup_id }))
            .await
            .expect("trash again");
        let emptied = call("session.empty_trash", Value::Null)
            .await
            .expect("empty trash");
        assert_eq!(emptied["deleted"], 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn routing_health_and_provider_persistence() {
        let dir = temp_dir("routing");
        let engine = Engine::default()
            .with_config_dir(dir.clone())
            .with_mock("m");
        let svc = RpcService::new(engine);
        let call = |method: &'static str, params: Value| {
            let svc = &svc;
            async move {
                <RpcService as ConcurrentService>::on_request(
                    svc,
                    method,
                    &params,
                    StreamWriter::noop(),
                )
                .await
            }
        };

        let cfg = call(
            "provider.configure",
            json!({
                "id": "custom",
                "name": "Custom",
                "api_key": "sk-secret-key-9876",
                "base_url": "http://127.0.0.1:9999/v1",
                "model": "m-1",
                "priority": 1
            }),
        )
        .await
        .expect("configure");
        assert_eq!(cfg["configured"], true);
        assert_eq!(cfg["provider"]["has_api_key"], true);
        assert_eq!(cfg["provider"]["api_key_preview"], "••••9876");
        assert!(cfg["provider"].get("api_key").is_none());

        // Update model without re-sending api_key.
        let updated = call(
            "provider.configure",
            json!({ "id": "custom", "model": "m-2" }),
        )
        .await
        .expect("update model");
        assert_eq!(updated["model"], "m-2");

        let routing = call(
            "provider.routing.set",
            json!({ "policy": "priority_fallback", "fallback_order": ["custom", "m"] }),
        )
        .await
        .expect("routing set");
        assert_eq!(routing["policy"], "priority_fallback");

        let got = call("provider.routing.get", Value::Null)
            .await
            .expect("routing get");
        assert_eq!(got["fallback_order"], json!(["custom", "m"]));

        // Unreachable custom provider should still return clean fallback models.
        let models = call("provider.models", json!({ "id": "custom" }))
            .await
            .expect("models fallback");
        assert_eq!(models["source"], "fallback");
        assert_eq!(models["models"], json!(["m-2"]));

        let health = call("engine.health", Value::Null).await.expect("health");
        assert_eq!(health["engine"]["status"], "healthy");
        assert_eq!(health["database"]["status"], "healthy");
        assert!(dir.join("provider.json").exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("provider.json"))
                .expect("meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn priority_fallback_falls_back_on_non_cancel_error() {
        struct FailingHarness;
        #[async_trait::async_trait]
        impl Harness for FailingHarness {
            fn id(&self) -> &str {
                "flaky"
            }
            fn name(&self) -> &str {
                "flaky"
            }
            async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>> {
                Ok(vec![a2all_core::HarnessCapability {
                    name: "run".into(),
                    supported: true,
                }])
            }
            async fn run(&self, _prompt: Message) -> Result<Message> {
                Err(CoreError::Harness("upstream down".into()))
            }
        }

        let dir = temp_dir("fallback");
        let engine = Engine::default()
            .with_config_dir(dir.clone())
            .register(Box::new(FailingHarness))
            .with_mock("backup");
        engine.set_routing_config(RoutingConfig {
            policy: RoutingPolicy::PriorityFallback,
            fallback_order: vec!["flaky".into(), "backup".into()],
        });

        let out = engine
            .run_turn_stream(
                StreamTurnRequest {
                    content: Some("hello fallback".into()),
                    ..Default::default()
                },
                StreamWriter::noop(),
            )
            .await
            .expect("fallback succeeds");
        assert_eq!(out.harness_id, "backup");
        assert_eq!(out.message.content, "[backup echo] hello fallback");
        let usage = engine.store().usage_summary(Some(out.session_id)).unwrap();
        assert_eq!(usage.total_requests, 2);
        assert_eq!(usage.failed_requests, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
