use a2all_core::Attachment;
use a2all_rpc::{Client, ClientError, INVALID_PARAMS, METHOD_NOT_FOUND};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Json as JsonResp, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::convert::Infallible;
use std::path::{Component, Path as FsPath, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const DEFAULT_BASE_URL: &str = "http://127.0.0.1:31415/v1";
const DEFAULT_MODEL: &str = "auto";
const DEFAULT_PROVIDER_ID: &str = "freellmapi";
const DEFAULT_UPDATE_REPO: &str = "AldaniP/a2all";
const MAX_ATTACHMENT_BYTES: usize = 256 * 1024;
const MAX_WORKSPACE_DEPTH: usize = 6;
const MAX_WORKSPACE_FILES: usize = 200;
const MAX_WORKSPACE_VISITED: usize = 10_000;
const RPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const HEALTH_CALL_TIMEOUT: Duration = Duration::from_secs(6);
const UPDATE_CHECK_TIMEOUT: Duration = Duration::from_secs(6);

const SKIPPED_DIRS: &[&str] = &[".git", "target", "node_modules", "build", "dist", ".next"];

#[derive(Clone)]
pub struct AppState {
    pub rpc_path: PathBuf,
    pub workspace_root: PathBuf,
    pub http_client: reqwest::Client,
    pub app_version: String,
}

impl AppState {
    pub fn new(rpc_path: PathBuf) -> Self {
        let workspace_root = std::env::var("A2ALL_WORKSPACE_ROOT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let app_version = std::env::var("A2ALL_APP_VERSION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
        let mut client_builder = reqwest::Client::builder().timeout(UPDATE_CHECK_TIMEOUT);
        for var in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"] {
            let Ok(path) = std::env::var(var) else {
                continue;
            };
            let path = path.trim();
            if path.is_empty() {
                continue;
            }
            let Ok(bytes) = std::fs::read(path) else {
                continue;
            };
            let Ok(certs) = reqwest::Certificate::from_pem_bundle(&bytes) else {
                continue;
            };
            for cert in certs {
                client_builder = client_builder.add_root_certificate(cert);
            }
            break;
        }
        let http_client = client_builder
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            rpc_path,
            workspace_root,
            http_client,
            app_version,
        }
    }

    pub fn with_workspace_root(mut self, root: PathBuf) -> Self {
        self.workspace_root = root;
        self
    }

    pub fn with_app_version(mut self, version: impl Into<String>) -> Self {
        self.app_version = version.into();
        self
    }

    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = client;
        self
    }
}

struct ReceiverStream<T>(mpsc::UnboundedReceiver<T>);

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

enum RpcCallError {
    Connect(String),
    Timeout(String),
    Rpc { code: i32, message: String },
    Client(String),
}

impl RpcCallError {
    fn message(&self) -> String {
        match self {
            Self::Connect(msg) | Self::Timeout(msg) | Self::Client(msg) => msg.clone(),
            Self::Rpc { message, .. } => message.clone(),
        }
    }

    fn into_http(self) -> (StatusCode, JsonResp<Value>) {
        match self {
            Self::Rpc { code, message } => {
                let status = match code {
                    INVALID_PARAMS => StatusCode::BAD_REQUEST,
                    METHOD_NOT_FOUND => StatusCode::NOT_IMPLEMENTED,
                    _ => StatusCode::BAD_GATEWAY,
                };
                (status, JsonResp(json!({ "error": message, "code": code })))
            }
            other => json_error(StatusCode::BAD_GATEWAY, other.message()),
        }
    }
}

fn json_error(status: StatusCode, message: impl Into<String>) -> (StatusCode, JsonResp<Value>) {
    (status, JsonResp(json!({ "error": message.into() })))
}

async fn connect_rpc(rpc_path: &FsPath, timeout: Duration) -> Result<Client, RpcCallError> {
    match tokio::time::timeout(timeout, Client::connect(rpc_path)).await {
        Ok(Ok(client)) => Ok(client),
        Ok(Err(err)) => Err(RpcCallError::Connect(format!(
            "cannot connect to engine socket {}: {err}",
            rpc_path.display()
        ))),
        Err(_) => Err(RpcCallError::Timeout(format!(
            "timed out connecting to engine socket {}",
            rpc_path.display()
        ))),
    }
}

fn map_client_error(err: ClientError) -> RpcCallError {
    match err {
        ClientError::Rpc(rpc) => RpcCallError::Rpc {
            code: rpc.code,
            message: rpc.message,
        },
        other => RpcCallError::Client(other.to_string()),
    }
}

async fn rpc_call(
    state: &AppState,
    method: &str,
    params: Option<Value>,
) -> Result<Value, RpcCallError> {
    let mut client = connect_rpc(&state.rpc_path, RPC_CONNECT_TIMEOUT).await?;
    client.call(method, params).await.map_err(map_client_error)
}

fn parse_optional_json_object(body: &Bytes) -> Result<Value, (StatusCode, JsonResp<Value>)> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(json!({}));
    }
    let value: Value = serde_json::from_slice(body)
        .map_err(|err| json_error(StatusCode::BAD_REQUEST, format!("invalid JSON body: {err}")))?;
    if !value.is_object() {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "request body must be a JSON object",
        ));
    }
    Ok(value)
}

fn sanitize_provider_value(mut value: Value) -> Value {
    if let Some(obj) = value.as_object_mut() {
        obj.remove("api_key");
        if let Some(providers) = obj.get_mut("providers").and_then(Value::as_array_mut) {
            for item in providers {
                if let Some(p) = item.as_object_mut() {
                    p.remove("api_key");
                }
            }
        }
    }
    value
}

fn provider_config_path() -> Option<PathBuf> {
    std::env::var("HOME")
        .ok()
        .filter(|h| !h.is_empty())
        .map(|home| PathBuf::from(home).join(".a2all").join("provider.json"))
}

fn read_provider_config_file() -> Option<Value> {
    let path = provider_config_path()?;
    let raw = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<Value>(&raw).ok()
}

fn has_stored_key_in_file(file: &Value, id: &str) -> bool {
    if let Some(providers) = file.get("providers").and_then(Value::as_array) {
        return providers.iter().any(|p| {
            let pid = p.get("id").and_then(Value::as_str).unwrap_or("");
            let has_key = p
                .get("api_key")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            has_key && pid == id
        });
    }
    file.get("api_key")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
}

fn write_private_json(path: &FsPath, value: &Value) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let raw = serde_json::to_vec_pretty(value)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(&raw)?;
        file.flush()
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, raw)
    }
}

#[derive(Deserialize, Default)]
struct SessionsQuery {
    filter: Option<String>,
    q: Option<String>,
    harness_id: Option<String>,
}

#[derive(Deserialize)]
struct CreateSessionRequest {
    title: Option<String>,
    harness_id: Option<String>,
    settings: Option<Value>,
}

#[derive(Deserialize, Default)]
struct ExportQuery {
    format: Option<String>,
}

#[derive(Deserialize, Default)]
struct ApprovalsQuery {
    session_id: Option<i64>,
    include_resolved: Option<bool>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct ResolveApprovalRequest {
    allow: bool,
}

#[derive(Deserialize, Default)]
struct PolicyAuditQuery {
    session_id: Option<i64>,
    limit: Option<usize>,
}

#[derive(Deserialize, Default)]
struct ActivitiesQuery {
    session_id: Option<i64>,
    kind: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize, Default)]
struct WorkspaceFilesQuery {
    q: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct ReadAttachmentRequest {
    path: String,
}

#[derive(Deserialize)]
struct SteerRequest {
    content: String,
}

#[derive(Deserialize, Default)]
struct ProviderQuery {
    id: Option<String>,
}

#[derive(Deserialize, Default)]
struct UsageQuery {
    session_id: Option<i64>,
}

#[derive(Serialize)]
struct WorkspaceFileEntry {
    path: String,
    name: String,
    size_bytes: u64,
}

async fn status_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "engine.status", None).await {
        Ok(v) => (
            StatusCode::OK,
            JsonResp(json!({
                "version": v["version"].as_str().unwrap_or("0.0.0"),
                "harnesses": v["harnesses"].as_u64().unwrap_or(0),
                "sessions": v["sessions"].as_u64().unwrap_or(0),
                "active_turns": v["active_turns"].as_u64().unwrap_or(0),
            })),
        ),
        Err(err) => err.into_http(),
    }
}

async fn build_health_json(state: &AppState) -> Value {
    let exists = state.rpc_path.exists();
    let socket_path = state.rpc_path.to_string_lossy().into_owned();
    let workspace_name = state
        .workspace_root
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("workspace");
    let workspace_path = state.workspace_root.to_string_lossy().into_owned();
    let gui_info = json!({
        "status": "healthy",
        "version": state.app_version,
        "workspace_name": workspace_name,
        "workspace_path": workspace_path,
    });
    let start = Instant::now();

    let mut client = match connect_rpc(&state.rpc_path, RPC_CONNECT_TIMEOUT).await {
        Ok(c) => c,
        Err(err) => {
            let remediation = if !exists {
                "Start the engine daemon (`a2all-engine --serve --db ~/.a2all/a2all.db`) or click Restart Backend in the macOS app."
            } else {
                "The socket file exists but is not accepting connections (stale or stopped daemon). Restart `a2all-engine` and click Reconnect."
            };
            return json!({
                "overall": "offline",
                "gui": gui_info,
                "socket": {
                    "path": socket_path,
                    "exists": exists,
                    "reachable": false,
                    "error": err.message(),
                    "remediation": remediation,
                },
                "engine": {
                    "status": "offline",
                    "version": Value::Null,
                    "uptime_secs": 0,
                    "active_turns": 0,
                },
                "harnesses": [],
                "providers": [],
            });
        }
    };

    match tokio::time::timeout(HEALTH_CALL_TIMEOUT, client.call("engine.health", None)).await {
        Ok(Ok(mut val)) => {
            let latency_ms = start.elapsed().as_millis() as u64;
            if val.is_object() {
                if val.get("overall").is_none() {
                    val["overall"] = json!("healthy");
                }
                val["gui"] = gui_info;
                val["socket"] = json!({
                    "path": socket_path,
                    "exists": true,
                    "reachable": true,
                    "latency_ms": latency_ms,
                });
                sanitize_provider_value(val)
            } else {
                json!({
                    "overall": "degraded",
                    "gui": gui_info,
                    "socket": {
                        "path": socket_path,
                        "exists": true,
                        "reachable": true,
                        "latency_ms": latency_ms,
                        "error": "unexpected non-object engine.health response",
                        "remediation": "Restart the engine daemon with a compatible version of a2all-engine.",
                    },
                    "engine": {
                        "status": "degraded",
                        "version": Value::Null,
                        "uptime_secs": 0,
                        "active_turns": 0,
                    },
                    "harnesses": [],
                    "providers": [],
                })
            }
        }
        Ok(Err(err)) => {
            let latency_ms = start.elapsed().as_millis() as u64;
            let mapped = map_client_error(err);
            json!({
                "overall": "degraded",
                "gui": gui_info,
                "socket": {
                    "path": socket_path,
                    "exists": true,
                    "reachable": true,
                    "latency_ms": latency_ms,
                    "error": mapped.message(),
                    "remediation": "Engine socket is reachable but `engine.health` failed. Check engine logs or restart the daemon.",
                },
                "engine": {
                    "status": "degraded",
                    "version": Value::Null,
                    "uptime_secs": 0,
                    "active_turns": 0,
                },
                "harnesses": [],
                "providers": [],
            })
        }
        Err(_) => {
            let latency_ms = start.elapsed().as_millis() as u64;
            json!({
                "overall": "degraded",
                "gui": gui_info,
                "socket": {
                    "path": socket_path,
                    "exists": true,
                    "reachable": true,
                    "latency_ms": latency_ms,
                    "error": format!("engine.health timed out after {}s", HEALTH_CALL_TIMEOUT.as_secs()),
                    "remediation": "Engine did not respond in time (a remote provider check may be slow or unreachable). Check provider settings and network connectivity.",
                },
                "engine": {
                    "status": "degraded",
                    "version": Value::Null,
                    "uptime_secs": 0,
                    "active_turns": 0,
                },
                "harnesses": [],
                "providers": [],
            })
        }
    }
}

async fn health_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    (StatusCode::OK, JsonResp(build_health_json(&state).await))
}

async fn health_reconnect_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    // Only re-sync a legacy flat provider.json when the engine reports no configured providers.
    if let Some(saved) = read_provider_config_file() {
        let is_legacy_flat = saved.get("providers").is_none()
            && saved
                .get("api_key")
                .and_then(Value::as_str)
                .is_some_and(|k| !k.trim().is_empty());
        if is_legacy_flat {
            let needs_sync = match rpc_call(&state, "provider.list", None).await {
                Ok(list) => list
                    .get("providers")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| {
                        !arr.iter()
                            .any(|p| p.get("has_api_key").and_then(Value::as_bool) == Some(true))
                    }),
                Err(_) => false,
            };
            if needs_sync {
                let mut params = json!({
                    "api_key": saved["api_key"],
                    "base_url": saved.get("base_url").and_then(Value::as_str).unwrap_or(DEFAULT_BASE_URL),
                    "model": saved.get("model").and_then(Value::as_str).unwrap_or(DEFAULT_MODEL),
                });
                for key in ["temperature", "max_tokens", "system_prompt"] {
                    if let Some(val) = saved.get(key) {
                        params[key] = val.clone();
                    }
                }
                let _ = rpc_call(&state, "provider.configure", Some(params)).await;
            }
        }
    }

    (StatusCode::OK, JsonResp(build_health_json(&state).await))
}

async fn health_test_provider_handler(
    State(state): State<AppState>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    match rpc_call(&state, "provider.test", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn harnesses_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "harness.list", None).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn harnesses_configure_handler(
    State(state): State<AppState>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    match rpc_call(&state, "harness.configure", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn sessions_handler(
    State(state): State<AppState>,
    Query(query): Query<SessionsQuery>,
) -> (StatusCode, JsonResp<Value>) {
    if let Some(q) = query.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let (include_archived, include_trashed) = match query.filter.as_deref().unwrap_or("active")
        {
            "all" => (true, true),
            "archived" => (true, false),
            "trash" => (false, true),
            _ => (false, false),
        };
        let params = json!({
            "query": q,
            "include_archived": include_archived,
            "include_trashed": include_trashed,
        });
        return match rpc_call(&state, "session.search", Some(params)).await {
            Ok(v) => (StatusCode::OK, JsonResp(v)),
            Err(err) => err.into_http(),
        };
    }

    let mut params = json!({});
    if let Some(filter) = query.filter.filter(|s| !s.trim().is_empty()) {
        params["filter"] = json!(filter);
    }
    if let Some(harness_id) = query.harness_id.filter(|s| !s.trim().is_empty()) {
        params["harness_id"] = json!(harness_id);
    }
    match rpc_call(&state, "session.list", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn create_session_handler(
    State(state): State<AppState>,
    Json(req): Json<CreateSessionRequest>,
) -> (StatusCode, JsonResp<Value>) {
    let title = req
        .title
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "session".to_string());
    let mut params = json!({ "title": title });
    if let Some(harness_id) = req.harness_id.filter(|s| !s.trim().is_empty()) {
        params["harness_id"] = json!(harness_id);
    }
    if let Some(settings) = req.settings {
        params["settings"] = settings;
    }
    match rpc_call(&state, "session.create", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn patch_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let payload = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    let obj = match payload.as_object() {
        Some(m) => m,
        None => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "request body must be a JSON object",
            )
        }
    };

    let mut dispatched = false;
    let mut last_result = Value::Null;

    if let Some(title_val) = obj.get("title") {
        let Some(title) = title_val.as_str() else {
            return json_error(StatusCode::BAD_REQUEST, "title must be a string");
        };
        if title.trim().is_empty() {
            return json_error(StatusCode::BAD_REQUEST, "title must not be empty");
        }
        match rpc_call(
            &state,
            "session.rename",
            Some(json!({ "session_id": id, "title": title })),
        )
        .await
        {
            Ok(v) => {
                last_result = v;
                dispatched = true;
            }
            Err(err) => return err.into_http(),
        }
    }

    if let Some(pinned_val) = obj.get("pinned") {
        let Some(pinned) = pinned_val.as_bool() else {
            return json_error(StatusCode::BAD_REQUEST, "pinned must be a boolean");
        };
        match rpc_call(
            &state,
            "session.pin",
            Some(json!({ "session_id": id, "pinned": pinned })),
        )
        .await
        {
            Ok(v) => {
                last_result = v;
                dispatched = true;
            }
            Err(err) => return err.into_http(),
        }
    }

    if let Some(archived_val) = obj.get("archived") {
        let Some(archived) = archived_val.as_bool() else {
            return json_error(StatusCode::BAD_REQUEST, "archived must be a boolean");
        };
        match rpc_call(
            &state,
            "session.archive",
            Some(json!({ "session_id": id, "archived": archived })),
        )
        .await
        {
            Ok(v) => {
                last_result = v;
                dispatched = true;
            }
            Err(err) => return err.into_http(),
        }
    }

    let setting_keys = ["model", "temperature", "max_tokens", "system_prompt"];
    if setting_keys.iter().any(|k| obj.contains_key(*k)) {
        let mut settings_params = json!({ "session_id": id });
        for key in setting_keys {
            if let Some(val) = obj.get(key) {
                settings_params[key] = val.clone();
            }
        }
        match rpc_call(&state, "session.update_settings", Some(settings_params)).await {
            Ok(v) => {
                last_result = v;
                dispatched = true;
            }
            Err(err) => return err.into_http(),
        }
    }

    if !dispatched {
        return json_error(
            StatusCode::BAD_REQUEST,
            "no valid session update fields provided",
        );
    }

    if last_result.get("id").is_some() {
        return (StatusCode::OK, JsonResp(last_result));
    }

    if let Ok(list) = rpc_call(&state, "session.list", Some(json!({ "filter": "all" }))).await {
        if let Some(found) = list.as_array().and_then(|arr| {
            arr.iter()
                .find(|s| s.get("id").and_then(Value::as_i64) == Some(id))
        }) {
            return (StatusCode::OK, JsonResp(found.clone()));
        }
    }

    (StatusCode::OK, JsonResp(last_result))
}

async fn empty_trash_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "session.empty_trash", None).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn delete_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "session.delete", Some(json!({ "session_id": id }))).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn trash_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "session.trash", Some(json!({ "session_id": id }))).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn restore_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "session.restore", Some(json!({ "session_id": id }))).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn duplicate_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    params["session_id"] = json!(id);
    match rpc_call(&state, "session.duplicate", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn export_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<ExportQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let format = query
        .format
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "markdown".to_string());
    match rpc_call(
        &state,
        "session.export",
        Some(json!({ "session_id": id, "format": format })),
    )
    .await
    {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn messages_handler(
    State(state): State<AppState>,
    Path(session_id): Path<i64>,
) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(
        &state,
        "session.messages",
        Some(json!({ "session_id": session_id })),
    )
    .await
    {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn run_handler(State(state): State<AppState>, body: Bytes) -> (StatusCode, JsonResp<Value>) {
    let params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    if params
        .get("content")
        .and_then(Value::as_str)
        .is_none_or(|s| s.is_empty())
    {
        return json_error(StatusCode::BAD_REQUEST, "content is required");
    }
    match rpc_call(&state, "run.turn", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn run_stream_handler(State(state): State<AppState>, body: Bytes) -> Response {
    let params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err.into_response(),
    };

    let (tx, rx) = mpsc::unbounded_channel::<Result<Event, Infallible>>();
    let rpc_path = state.rpc_path.clone();

    tokio::spawn(async move {
        let mut client = match connect_rpc(&rpc_path, RPC_CONNECT_TIMEOUT).await {
            Ok(c) => c,
            Err(err) => {
                let payload = json!({ "type": "error", "message": err.message() });
                let _ = tx.send(Ok(Event::default()
                    .event("error")
                    .data(payload.to_string())));
                return;
            }
        };

        let mut saw_terminal = false;
        let result = client
            .call_stream("run.stream", Some(params), |method, event_val| {
                if method != "turn.event" {
                    return;
                }
                let event_type = event_val
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("message");
                if matches!(event_type, "completed" | "cancelled" | "error") {
                    saw_terminal = true;
                }
                if let Ok(data) = serde_json::to_string(&event_val) {
                    let _ = tx.send(Ok(Event::default().event(event_type).data(data)));
                }
            })
            .await;

        match result {
            Ok(final_val) => {
                if !saw_terminal {
                    if final_val.get("cancelled").and_then(Value::as_bool) == Some(true) {
                        let payload = json!({ "type": "cancelled", "reason": "cancelled" });
                        let _ = tx.send(Ok(Event::default()
                            .event("cancelled")
                            .data(payload.to_string())));
                    } else if let Some(message) = final_val.get("message") {
                        let payload = json!({
                            "type": "completed",
                            "message": message,
                            "usage": final_val.get("usage").cloned().unwrap_or(Value::Null),
                        });
                        let _ = tx.send(Ok(Event::default()
                            .event("completed")
                            .data(payload.to_string())));
                    }
                }
            }
            Err(err) => {
                let mapped = map_client_error(err);
                let payload = json!({ "type": "error", "message": mapped.message() });
                let _ = tx.send(Ok(Event::default()
                    .event("error")
                    .data(payload.to_string())));
            }
        }
    });

    let mut response = Sse::new(ReceiverStream(rx))
        .keep_alive(KeepAlive::default())
        .into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    response
}

async fn cancel_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    params["session_id"] = json!(id);
    match rpc_call(&state, "session.cancel", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn steer_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(req): Json<SteerRequest>,
) -> (StatusCode, JsonResp<Value>) {
    if req.content.trim().is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "content is required");
    }
    match rpc_call(
        &state,
        "session.steer",
        Some(json!({ "session_id": id, "content": req.content })),
    )
    .await
    {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn regenerate_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    params["session_id"] = json!(id);
    match rpc_call(&state, "session.regenerate", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn resend_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    params["session_id"] = json!(id);
    match rpc_call(&state, "session.resend", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn activities_handler(
    State(state): State<AppState>,
    Query(query): Query<ActivitiesQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = json!({});
    if let Some(session_id) = query.session_id {
        params["session_id"] = json!(session_id);
    }
    if let Some(kind) = query.kind.filter(|s| !s.trim().is_empty()) {
        params["kind"] = json!(kind);
    }
    if let Some(limit) = query.limit {
        params["limit"] = json!(limit);
    }
    match rpc_call(&state, "activity.list", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn approvals_list_handler(
    State(state): State<AppState>,
    Query(query): Query<ApprovalsQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = json!({});
    if let Some(session_id) = query.session_id {
        params["session_id"] = json!(session_id);
    }
    if let Some(include_resolved) = query.include_resolved {
        params["include_resolved"] = json!(include_resolved);
    }
    if let Some(limit) = query.limit {
        params["limit"] = json!(limit);
    }
    match rpc_call(&state, "approval.list", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn approval_resolve_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ResolveApprovalRequest>,
) -> (StatusCode, JsonResp<Value>) {
    if id.trim().is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "approval id is required");
    }
    match rpc_call(
        &state,
        "approval.resolve",
        Some(json!({ "id": id, "allow": req.allow })),
    )
    .await
    {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn policy_audit_handler(
    State(state): State<AppState>,
    Query(query): Query<PolicyAuditQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = json!({});
    if let Some(session_id) = query.session_id {
        params["session_id"] = json!(session_id);
    }
    if let Some(limit) = query.limit {
        params["limit"] = json!(limit);
    }
    match rpc_call(&state, "policy.audit", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

fn path_to_slash_string(path: &FsPath) -> String {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn list_workspace_files(
    root: &FsPath,
    query: Option<&str>,
    limit: usize,
) -> std::io::Result<Vec<WorkspaceFileEntry>> {
    let canonical_root = std::fs::canonicalize(root)?;
    let clamped_limit = limit.min(MAX_WORKSPACE_FILES);
    if clamped_limit == 0 {
        return Ok(Vec::new());
    }

    let q_lower = query
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase);

    let mut files = Vec::new();
    let mut stack: Vec<(PathBuf, usize)> = vec![(canonical_root.clone(), 0)];
    let mut visited = 0usize;

    while let Some((dir, depth)) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if visited >= MAX_WORKSPACE_VISITED {
                break;
            }
            visited += 1;

            let file_name = entry.file_name();
            let name = file_name.to_string_lossy().into_owned();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            // Do not follow symlinks to avoid cycles and escaping workspace_root.
            if file_type.is_symlink() {
                continue;
            }

            let full_path = entry.path();
            let Ok(rel) = full_path.strip_prefix(&canonical_root) else {
                continue;
            };
            let rel_str = path_to_slash_string(rel);

            if file_type.is_dir() {
                if SKIPPED_DIRS.contains(&name.as_str()) {
                    continue;
                }
                if name.starts_with('.') {
                    let allow_hidden = q_lower.as_deref().is_some_and(|q| {
                        name.to_lowercase().contains(q) || rel_str.to_lowercase().contains(q)
                    });
                    if !allow_hidden {
                        continue;
                    }
                }
                if depth < MAX_WORKSPACE_DEPTH {
                    stack.push((full_path, depth + 1));
                }
                continue;
            }

            if !file_type.is_file() {
                continue;
            }

            let matches_query = match q_lower.as_deref() {
                Some(q) => rel_str.to_lowercase().contains(q) || name.to_lowercase().contains(q),
                None => true,
            };
            if name.starts_with('.') && !(q_lower.is_some() && matches_query) {
                continue;
            }
            if !matches_query {
                continue;
            }

            let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
            files.push(WorkspaceFileEntry {
                path: rel_str,
                name,
                size_bytes,
            });
        }
    }

    files.sort_by(|a, b| a.path.cmp(&b.path));
    files.truncate(clamped_limit);
    Ok(files)
}

async fn workspace_files_handler(
    State(state): State<AppState>,
    Query(query): Query<WorkspaceFilesQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let limit = query.limit.unwrap_or(100);
    match list_workspace_files(&state.workspace_root, query.q.as_deref(), limit) {
        Ok(files) => (StatusCode::OK, JsonResp(json!(files))),
        Err(err) => json_error(
            StatusCode::BAD_REQUEST,
            format!("cannot read workspace directory: {err}"),
        ),
    }
}

fn infer_mime_type(path: &FsPath) -> &'static str {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("rs") => "text/rust",
        Some("js" | "mjs" | "cjs") => "text/javascript",
        Some("ts" | "tsx" | "mts" | "cts") => "text/typescript",
        Some("jsx") => "text/jsx",
        Some("py") => "text/x-python",
        Some("json") => "application/json",
        Some("md" | "markdown") => "text/markdown",
        Some("html" | "htm") => "text/html",
        Some("css") => "text/css",
        Some("yaml" | "yml") => "application/yaml",
        Some("toml") => "application/toml",
        Some("xml") => "application/xml",
        Some("svg") => "image/svg+xml",
        Some("sh" | "bash" | "zsh") => "text/x-shellscript",
        Some("sql") => "application/sql",
        Some("swift") => "text/x-swift",
        Some("go") => "text/x-go",
        Some("c" | "h") => "text/x-c",
        Some("cc" | "cpp" | "cxx" | "hpp") => "text/x-c++",
        Some("csv") => "text/csv",
        Some("ini" | "cfg" | "conf") => "text/plain",
        _ => "text/plain",
    }
}

/// Safely read a UTF-8 text attachment strictly inside `workspace_root`.
pub fn read_workspace_attachment(
    workspace_root: &FsPath,
    raw_path: &str,
) -> Result<Attachment, (StatusCode, String)> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "path is required".into()));
    }
    if trimmed.contains('\0') {
        return Err((StatusCode::BAD_REQUEST, "path contains null byte".into()));
    }

    let req_path = FsPath::new(trimmed);
    if req_path.is_absolute() {
        return Err((
            StatusCode::BAD_REQUEST,
            "absolute paths are not allowed".into(),
        ));
    }
    for comp in req_path.components() {
        match comp {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "path traversal is not allowed".into(),
                ));
            }
            Component::CurDir | Component::Normal(_) => {}
        }
    }

    let canonical_root = std::fs::canonicalize(workspace_root).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("workspace root is inaccessible: {err}"),
        )
    })?;
    let candidate = canonical_root.join(req_path);
    let canonical_target = std::fs::canonicalize(&candidate).map_err(|err| {
        let status = if err.kind() == std::io::ErrorKind::NotFound {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, format!("cannot access file '{trimmed}': {err}"))
    })?;

    if !canonical_target.starts_with(&canonical_root) {
        return Err((StatusCode::FORBIDDEN, "path escapes workspace root".into()));
    }

    let meta = std::fs::metadata(&canonical_target).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("cannot stat file '{trimmed}': {err}"),
        )
    })?;
    if !meta.is_file() {
        return Err((StatusCode::BAD_REQUEST, "path is not a regular file".into()));
    }
    if meta.len() > MAX_ATTACHMENT_BYTES as u64 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("file exceeds maximum size of {MAX_ATTACHMENT_BYTES} bytes"),
        ));
    }

    let bytes = std::fs::read(&canonical_target).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("cannot read file '{trimmed}': {err}"),
        )
    })?;
    if bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("file exceeds maximum size of {MAX_ATTACHMENT_BYTES} bytes"),
        ));
    }
    if bytes.contains(&0) {
        return Err((
            StatusCode::BAD_REQUEST,
            "binary files are not supported".into(),
        ));
    }
    let size_bytes = bytes.len();
    let content = String::from_utf8(bytes).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "file is not valid UTF-8 text".into(),
        )
    })?;

    let rel_path = canonical_target
        .strip_prefix(&canonical_root)
        .map(path_to_slash_string)
        .unwrap_or_else(|_| trimmed.to_string());
    let name = canonical_target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(&rel_path)
        .to_string();
    let mime_type = infer_mime_type(&canonical_target).to_string();

    Ok(Attachment {
        name,
        path: Some(rel_path),
        mime_type: Some(mime_type),
        content,
        size_bytes,
    })
}

async fn read_attachment_handler(
    State(state): State<AppState>,
    Json(req): Json<ReadAttachmentRequest>,
) -> (StatusCode, JsonResp<Value>) {
    match read_workspace_attachment(&state.workspace_root, &req.path) {
        Ok(att) => (StatusCode::OK, JsonResp(json!(att))),
        Err((status, msg)) => json_error(status, msg),
    }
}

async fn provider_get_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    let file_cfg = read_provider_config_file();
    if let Ok(list) = rpc_call(&state, "provider.list", None).await {
        let sanitized = sanitize_provider_value(list);
        let providers = sanitized
            .get("providers")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let default_id = sanitized.get("default_provider_id").and_then(Value::as_str);
        let primary = default_id
            .and_then(|id| {
                providers
                    .iter()
                    .find(|p| p.get("id").and_then(Value::as_str) == Some(id))
            })
            .or_else(|| {
                providers
                    .iter()
                    .find(|p| p.get("has_api_key").and_then(Value::as_bool) == Some(true))
            })
            .or_else(|| providers.first());

        let configured = primary
            .and_then(|p| p.get("has_api_key").and_then(Value::as_bool))
            .unwrap_or(false);
        let base_url = primary
            .and_then(|p| p.get("base_url").and_then(Value::as_str))
            .unwrap_or(DEFAULT_BASE_URL);
        let model = primary
            .and_then(|p| p.get("model").and_then(Value::as_str))
            .unwrap_or(DEFAULT_MODEL);
        let temperature = primary.and_then(|p| p.get("temperature")).cloned();
        let max_tokens = primary.and_then(|p| p.get("max_tokens")).cloned();
        let system_prompt = primary.and_then(|p| p.get("system_prompt")).cloned();
        let routing_policy = sanitized
            .get("routing_policy")
            .and_then(Value::as_str)
            .unwrap_or("manual");

        return (
            StatusCode::OK,
            JsonResp(json!({
                "configured": configured,
                "base_url": base_url,
                "model": model,
                "temperature": temperature,
                "max_tokens": max_tokens,
                "system_prompt": system_prompt,
                "providers": providers,
                "routing_policy": routing_policy,
            })),
        );
    }

    if let Some(cfg) = file_cfg {
        if let Some(providers) = cfg.get("providers").and_then(Value::as_array) {
            let safe_providers: Vec<Value> = providers
                .iter()
                .map(|p| {
                    let has_key = p
                        .get("api_key")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty());
                    let mut clean = sanitize_provider_value(p.clone());
                    if let Some(obj) = clean.as_object_mut() {
                        obj.insert("has_api_key".into(), json!(has_key));
                    }
                    clean
                })
                .collect();
            let primary = safe_providers
                .iter()
                .find(|p| p.get("has_api_key").and_then(Value::as_bool) == Some(true))
                .or_else(|| safe_providers.first());
            return (
                StatusCode::OK,
                JsonResp(json!({
                    "configured": primary.and_then(|p| p.get("has_api_key").and_then(Value::as_bool)).unwrap_or(false),
                    "base_url": primary.and_then(|p| p.get("base_url").and_then(Value::as_str)).unwrap_or(DEFAULT_BASE_URL),
                    "model": primary.and_then(|p| p.get("model").and_then(Value::as_str)).unwrap_or(DEFAULT_MODEL),
                    "temperature": primary.and_then(|p| p.get("temperature")).cloned(),
                    "max_tokens": primary.and_then(|p| p.get("max_tokens")).cloned(),
                    "system_prompt": primary.and_then(|p| p.get("system_prompt")).cloned(),
                    "providers": safe_providers,
                    "routing_policy": cfg.get("routing_policy").and_then(Value::as_str).unwrap_or("manual"),
                })),
            );
        }
        let configured = cfg
            .get("api_key")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        return (
            StatusCode::OK,
            JsonResp(json!({
                "configured": configured,
                "base_url": cfg.get("base_url").and_then(Value::as_str).unwrap_or(DEFAULT_BASE_URL),
                "model": cfg.get("model").and_then(Value::as_str).unwrap_or(DEFAULT_MODEL),
                "temperature": cfg.get("temperature").cloned(),
                "max_tokens": cfg.get("max_tokens").cloned(),
                "system_prompt": cfg.get("system_prompt").cloned(),
                "providers": [],
                "routing_policy": "manual",
            })),
        );
    }

    (
        StatusCode::OK,
        JsonResp(json!({
            "configured": false,
            "base_url": DEFAULT_BASE_URL,
            "model": DEFAULT_MODEL,
            "providers": [],
            "routing_policy": "manual",
        })),
    )
}

async fn provider_post_handler(
    State(state): State<AppState>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let mut params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };

    let target_id = params
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(DEFAULT_PROVIDER_ID)
        .to_string();

    let supplied_key = params
        .get("api_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let file_cfg = read_provider_config_file();
    if supplied_key.is_none() {
        let engine_has_key = match rpc_call(&state, "provider.list", None).await {
            Ok(list) => list
                .get("providers")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter().any(|p| {
                        let pid = p.get("id").and_then(Value::as_str).unwrap_or("");
                        let has_key = p
                            .get("has_api_key")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        has_key && pid == target_id
                    })
                }),
            Err(_) => false,
        };
        let file_has_key = file_cfg
            .as_ref()
            .is_some_and(|f| has_stored_key_in_file(f, &target_id));
        if !engine_has_key && !file_has_key {
            return json_error(StatusCode::BAD_REQUEST, "api_key is required");
        }
        if let Some(obj) = params.as_object_mut() {
            obj.remove("api_key");
        }
    }

    if params
        .get("base_url")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        params["base_url"] = json!(DEFAULT_BASE_URL);
    }
    if params
        .get("model")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        params["model"] = json!(DEFAULT_MODEL);
    }

    let configured = match rpc_call(&state, "provider.configure", Some(params.clone())).await {
        Ok(v) => v,
        Err(err) => return err.into_http(),
    };

    // Persist legacy flat provider.json when running without an engine-managed multi-provider file.
    if let Some(path) = provider_config_path() {
        let is_multi_provider = file_cfg
            .as_ref()
            .is_some_and(|f| f.get("providers").and_then(Value::as_array).is_some());
        if !is_multi_provider {
            let api_key_to_save = supplied_key.or_else(|| {
                file_cfg
                    .as_ref()
                    .and_then(|f| f.get("api_key").and_then(Value::as_str))
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
            });
            if let Some(api_key) = api_key_to_save {
                let mut saved = json!({
                    "api_key": api_key,
                    "base_url": params["base_url"],
                    "model": params["model"],
                });
                for key in ["temperature", "max_tokens", "system_prompt"] {
                    if let Some(val) = params.get(key) {
                        saved[key] = val.clone();
                    }
                }
                let _ = write_private_json(&path, &saved);
            }
        }
    }

    (
        StatusCode::OK,
        JsonResp(sanitize_provider_value(configured)),
    )
}

async fn provider_delete_handler(
    State(state): State<AppState>,
    Query(query): Query<ProviderQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let params = query.id.as_ref().map(|id| json!({ "id": id }));
    let result = match rpc_call(&state, "provider.clear", params).await {
        Ok(v) => v,
        Err(err) => return err.into_http(),
    };

    let clearing_default = query
        .id
        .as_deref()
        .is_none_or(|id| id.trim().is_empty() || id == DEFAULT_PROVIDER_ID);
    if clearing_default {
        if let Some(path) = provider_config_path() {
            let is_multi_provider = read_provider_config_file()
                .is_some_and(|f| f.get("providers").and_then(Value::as_array).is_some());
            if !is_multi_provider {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    (StatusCode::OK, JsonResp(sanitize_provider_value(result)))
}

async fn providers_list_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "provider.list", None).await {
        Ok(v) => (StatusCode::OK, JsonResp(sanitize_provider_value(v))),
        Err(err) => err.into_http(),
    }
}

async fn providers_models_handler(
    State(state): State<AppState>,
    Query(query): Query<ProviderQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let params = query
        .id
        .filter(|s| !s.trim().is_empty())
        .map(|id| json!({ "id": id }));
    match rpc_call(&state, "provider.models", params).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn providers_usage_handler(
    State(state): State<AppState>,
    Query(query): Query<UsageQuery>,
) -> (StatusCode, JsonResp<Value>) {
    let params = query.session_id.map(|id| json!({ "session_id": id }));
    match rpc_call(&state, "provider.usage", params).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn providers_routing_get_handler(
    State(state): State<AppState>,
) -> (StatusCode, JsonResp<Value>) {
    match rpc_call(&state, "provider.routing.get", None).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

async fn providers_routing_post_handler(
    State(state): State<AppState>,
    body: Bytes,
) -> (StatusCode, JsonResp<Value>) {
    let params = match parse_optional_json_object(&body) {
        Ok(v) => v,
        Err(err) => return err,
    };
    match rpc_call(&state, "provider.routing.set", Some(params)).await {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(err) => err.into_http(),
    }
}

struct SemVer<'a> {
    major: u64,
    minor: u64,
    patch: u64,
    pre: Option<Vec<&'a str>>,
}

fn parse_semver(raw: &str) -> Option<SemVer<'_>> {
    let trimmed = raw.trim();
    let without_v = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    let without_build = without_v.split('+').next()?;
    let (core, pre_opt) = match without_build.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (without_build, None),
    };
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let pre = match pre_opt {
        Some(p) => {
            if p.is_empty() {
                return None;
            }
            let idents: Vec<&str> = p.split('.').collect();
            if idents.iter().any(|s| s.is_empty()) {
                return None;
            }
            Some(idents)
        }
        None => None,
    };
    Some(SemVer {
        major,
        minor,
        patch,
        pre,
    })
}

/// Compare two version strings using SemVer 2.0 precedence rules.
pub fn is_newer_version(current: &str, latest: &str) -> bool {
    let (Some(cur), Some(lat)) = (parse_semver(current), parse_semver(latest)) else {
        return false;
    };
    match (lat.major, lat.minor, lat.patch).cmp(&(cur.major, cur.minor, cur.patch)) {
        std::cmp::Ordering::Greater => return true,
        std::cmp::Ordering::Less => return false,
        std::cmp::Ordering::Equal => {}
    }
    match (&cur.pre, &lat.pre) {
        (Some(_), None) => true,
        (None, Some(_)) | (None, None) => false,
        (Some(cur_ids), Some(lat_ids)) => {
            for (c, l) in cur_ids.iter().zip(lat_ids.iter()) {
                if c == l {
                    continue;
                }
                return match (c.parse::<u64>(), l.parse::<u64>()) {
                    (Ok(cn), Ok(ln)) => ln > cn,
                    (Ok(_), Err(_)) => true,
                    (Err(_), Ok(_)) => false,
                    (Err(_), Err(_)) => l > c,
                };
            }
            lat_ids.len() > cur_ids.len()
        }
    }
}

fn is_valid_repo_slug(repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    if owner.is_empty() || name.is_empty() || name.contains('/') {
        return false;
    }
    let valid_part = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
    };
    valid_part(owner) && valid_part(name)
}

async fn check_updates_url(state: &AppState, url: &str) -> Value {
    let offline = |err: String| {
        json!({
            "current_version": state.app_version,
            "latest_version": Value::Null,
            "update_available": false,
            "release_url": Value::Null,
            "release_notes": Value::Null,
            "published_at": Value::Null,
            "assets": [],
            "error": err,
        })
    };

    let resp = match state
        .http_client
        .get(url)
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .header(
            reqwest::header::USER_AGENT,
            format!("a2all/{}", state.app_version),
        )
        .timeout(UPDATE_CHECK_TIMEOUT)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => return offline(format!("unable to check for updates: {err}")),
    };

    if !resp.status().is_success() {
        return offline(format!("update check returned HTTP {}", resp.status()));
    }

    let body: Value = match resp.json().await {
        Ok(v) => v,
        Err(err) => return offline(format!("invalid release payload: {err}")),
    };

    let raw_tag = body.get("tag_name").and_then(Value::as_str).unwrap_or("");
    if raw_tag.is_empty() {
        return offline("release payload is missing tag_name".into());
    }
    let latest_version = raw_tag
        .strip_prefix('v')
        .or_else(|| raw_tag.strip_prefix('V'))
        .unwrap_or(raw_tag)
        .to_string();
    let update_available = is_newer_version(&state.app_version, &latest_version);
    let assets: Vec<Value> = body
        .get("assets")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|a| {
                    json!({
                        "name": a.get("name").cloned().unwrap_or(Value::Null),
                        "browser_download_url": a.get("browser_download_url").cloned().unwrap_or(Value::Null),
                        "size": a.get("size").cloned().unwrap_or(Value::Null),
                        "content_type": a.get("content_type").cloned().unwrap_or(Value::Null),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    json!({
        "current_version": state.app_version,
        "latest_version": latest_version,
        "update_available": update_available,
        "release_url": body.get("html_url").cloned().unwrap_or(Value::Null),
        "release_notes": body.get("body").cloned().unwrap_or(Value::Null),
        "published_at": body.get("published_at").cloned().unwrap_or(Value::Null),
        "assets": assets,
    })
}

async fn updates_check_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<Value>) {
    let repo = std::env::var("A2ALL_UPDATE_REPO")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_UPDATE_REPO.to_string());
    if !is_valid_repo_slug(&repo) {
        return (
            StatusCode::OK,
            JsonResp(json!({
                "current_version": state.app_version,
                "latest_version": Value::Null,
                "update_available": false,
                "release_url": Value::Null,
                "release_notes": Value::Null,
                "published_at": Value::Null,
                "assets": [],
                "error": format!("invalid A2ALL_UPDATE_REPO value: {repo}"),
            })),
        );
    }
    let url = format!("https://api.github.com/repos/{repo}/releases/latest");
    (
        StatusCode::OK,
        JsonResp(check_updates_url(&state, &url).await),
    )
}

pub fn routes(state: AppState) -> Router<()> {
    Router::new()
        .route("/api/status", get(status_handler))
        .route("/api/health", get(health_handler))
        .route("/api/health/reconnect", post(health_reconnect_handler))
        .route(
            "/api/health/test-provider",
            post(health_test_provider_handler),
        )
        .route("/api/harnesses", get(harnesses_handler))
        .route(
            "/api/harnesses/configure",
            post(harnesses_configure_handler),
        )
        .route(
            "/api/sessions",
            get(sessions_handler).post(create_session_handler),
        )
        .route("/api/sessions/trash", delete(empty_trash_handler))
        .route(
            "/api/sessions/{id}",
            patch(patch_session_handler).delete(delete_session_handler),
        )
        .route("/api/sessions/{id}/trash", post(trash_session_handler))
        .route("/api/sessions/{id}/restore", post(restore_session_handler))
        .route(
            "/api/sessions/{id}/duplicate",
            post(duplicate_session_handler),
        )
        .route("/api/sessions/{id}/export", get(export_session_handler))
        .route("/api/sessions/{id}/messages", get(messages_handler))
        .route("/api/sessions/{id}/cancel", post(cancel_session_handler))
        .route("/api/sessions/{id}/steer", post(steer_session_handler))
        .route(
            "/api/sessions/{id}/regenerate",
            post(regenerate_session_handler),
        )
        .route("/api/sessions/{id}/resend", post(resend_session_handler))
        .route("/api/run", post(run_handler))
        .route("/api/run/stream", post(run_stream_handler))
        .route("/api/activities", get(activities_handler))
        .route("/api/approvals", get(approvals_list_handler))
        .route(
            "/api/approvals/{id}/resolve",
            post(approval_resolve_handler),
        )
        .route("/api/policy/audit", get(policy_audit_handler))
        .route("/api/workspace/files", get(workspace_files_handler))
        .route("/api/attachments/read", post(read_attachment_handler))
        .route(
            "/api/provider",
            get(provider_get_handler)
                .post(provider_post_handler)
                .delete(provider_delete_handler),
        )
        .route("/api/providers", get(providers_list_handler))
        .route("/api/providers/models", get(providers_models_handler))
        .route("/api/providers/usage", get(providers_usage_handler))
        .route(
            "/api/providers/routing",
            get(providers_routing_get_handler).post(providers_routing_post_handler),
        )
        .route("/api/updates/check", get(updates_check_handler))
        .with_state(state)
}

pub async fn root_handler() -> Html<&'static str> {
    Html(include_str!("../dist/index.html"))
}

fn font_asset(name: &str) -> Option<&'static [u8]> {
    Some(match name {
        "font-inter-latin.woff2" => include_bytes!("../dist/assets/fonts/inter-latin.woff2"),
        "font-jetbrains-mono-latin.woff2" => {
            include_bytes!("../dist/assets/fonts/jetbrains-mono-latin.woff2")
        }
        "font-space-grotesk-latin.woff2" => {
            include_bytes!("../dist/assets/fonts/space-grotesk-latin.woff2")
        }
        _ => return None,
    })
}

pub async fn asset_handler(Path(name): Path<String>) -> Response {
    if let Some(bytes) = font_asset(&name) {
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, HeaderValue::from_static("font/woff2")),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=31536000, immutable"),
                ),
            ],
            bytes,
        )
            .into_response();
    }
    let body = match name.as_str() {
        "nav-grid-active.svg" => include_str!("../dist/assets/nav-grid-active.svg"),
        "nav-grid.svg" => include_str!("../dist/assets/nav-grid.svg"),
        "nav-board-active.svg" => include_str!("../dist/assets/nav-board-active.svg"),
        "nav-board.svg" => include_str!("../dist/assets/nav-board.svg"),
        "nav-canvas-active.svg" => include_str!("../dist/assets/nav-canvas-active.svg"),
        "nav-canvas.svg" => include_str!("../dist/assets/nav-canvas.svg"),
        "nav-agents-active.svg" => include_str!("../dist/assets/nav-agents-active.svg"),
        "nav-agents.svg" => include_str!("../dist/assets/nav-agents.svg"),
        "nav-link-active.svg" => include_str!("../dist/assets/nav-link-active.svg"),
        "nav-link.svg" => include_str!("../dist/assets/nav-link.svg"),
        "icon-search.svg" => include_str!("../dist/assets/icon-search.svg"),
        "icon-shield.svg" => include_str!("../dist/assets/icon-shield.svg"),
        "status-running.svg" => include_str!("../dist/assets/status-running.svg"),
        "status-waiting.svg" => include_str!("../dist/assets/status-waiting.svg"),
        "icon-wifi.svg" => include_str!("../dist/assets/icon-wifi.svg"),
        "icon-menu.svg" => include_str!("../dist/assets/icon-menu.svg"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("image/svg+xml; charset=utf-8"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=3600"),
            ),
        ],
        body,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use a2all_rpc::{
        invalid_params, method_not_found, serve_concurrent, ConcurrentService, RpcError,
        StreamWriter,
    };
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::net::{TcpListener, UnixListener};
    use tokio::sync::Mutex;

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);
    static ENV_LOCK: Mutex<()> = Mutex::const_new(());

    fn temp_dir(name: &str) -> PathBuf {
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("a2all-gui-test-{name}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    struct MockRpcService {
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }

    #[async_trait]
    impl ConcurrentService for MockRpcService {
        async fn on_request(
            &self,
            method: &str,
            params: &Value,
            notify: StreamWriter,
        ) -> Result<Value, RpcError> {
            self.calls
                .lock()
                .await
                .push((method.to_string(), params.clone()));
            match method {
                "engine.status" => Ok(json!({
                    "version": "1.2.3",
                    "harnesses": 3,
                    "sessions": 2,
                    "active_turns": 1
                })),
                "engine.health" => Ok(json!({
                    "overall": "healthy",
                    "engine": { "status": "healthy", "version": "1.2.3", "uptime_secs": 42, "active_turns": 0 },
                    "harnesses": [],
                    "providers": [{ "id": "p1", "api_key": "secret-should-be-stripped", "has_api_key": true }]
                })),
                "session.create" => {
                    Ok(json!({ "id": 7, "title": params["title"], "harness_id": "mock" }))
                }
                "session.list" => Ok(
                    json!([{ "id": 7, "title": "Main", "harness_id": "mock", "pinned": false, "archived": false }]),
                ),
                "session.search" => Ok(
                    json!([{ "session": { "id": 7, "title": "Main" }, "snippet": "match", "matched_in": "title" }]),
                ),
                "session.rename" => Ok(
                    json!({ "id": params["session_id"], "title": params["title"], "pinned": false, "archived": false }),
                ),
                "session.pin" => Ok(
                    json!({ "id": params["session_id"], "title": "Renamed", "pinned": params["pinned"], "archived": false }),
                ),
                "session.archive" => {
                    Ok(json!({ "id": params["session_id"], "archived": params["archived"] }))
                }
                "session.update_settings" => {
                    Ok(json!({ "id": params["session_id"], "model": params.get("model") }))
                }
                "session.empty_trash" => Ok(json!({ "deleted": 3 })),
                "session.delete" => Ok(json!({ "deleted": true })),
                "session.trash" => Ok(json!({ "trashed": true })),
                "session.restore" => Ok(json!({ "restored": true })),
                "session.duplicate" => Ok(
                    json!({ "id": 8, "title": params.get("title").and_then(Value::as_str).unwrap_or("Copy") }),
                ),
                "session.export" => Ok(
                    json!({ "session_id": params["session_id"], "format": params["format"], "filename": "thread.md", "content": "# Hi" }),
                ),
                "session.messages" => Ok(
                    json!([{ "session_id": params["session_id"], "seq": 1, "role": "user", "content": "hi" }]),
                ),
                "session.cancel" => Ok(
                    json!({ "cancelled": true, "session_id": params["session_id"], "turn_id": "t1" }),
                ),
                "session.steer" => {
                    if params["session_id"] == 99 {
                        Err(invalid_params(
                            "harness `mock` does not support native mid-turn steering",
                        ))
                    } else {
                        Ok(json!({ "steered": true, "session_id": params["session_id"] }))
                    }
                }
                "session.regenerate" => {
                    Ok(json!({ "session_id": params["session_id"], "regenerated": true }))
                }
                "session.resend" => {
                    Ok(json!({ "session_id": params["session_id"], "resent": true }))
                }
                "run.stream" => {
                    notify.send("turn.event", json!({ "type": "started", "session_id": 7, "harness_id": "mock", "turn_id": "t1" }));
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    notify.send("turn.event", json!({ "type": "delta", "text": "Hello " }));
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    notify.send("turn.event", json!({ "type": "delta", "text": "world" }));
                    notify.send("turn.event", json!({ "type": "completed", "message": { "role": "assistant", "content": "Hello world" }, "usage": null }));
                    Ok(
                        json!({ "session_id": 7, "harness_id": "mock", "turn_id": "t1", "message": { "role": "assistant", "content": "Hello world" }, "cancelled": false }),
                    )
                }
                "approval.list" => Ok(json!({
                    "approvals": [{
                        "id": 1,
                        "approval_id": "apr-1",
                        "session_id": params.get("session_id").and_then(Value::as_i64).unwrap_or(7),
                        "turn_id": "t1",
                        "harness_id": "mock",
                        "tool_name": "write_file",
                        "action_kind": "write_file",
                        "target": "src/main.rs",
                        "decision": "ask",
                        "reason": "write outside auto-allow",
                        "rule_id": "default-write",
                        "policy_mode": "audit_only",
                        "approval_status": "pending",
                        "timestamp_ms": 1700000000000i64,
                        "created_at": "2027-01-01T00:00:00Z"
                    }]
                })),
                "approval.resolve" => {
                    let id = params["id"].as_str().unwrap_or("");
                    if id == "missing" || id == "already-resolved" {
                        Err(invalid_params(format!("approval `{id}` is not pending")))
                    } else {
                        let allow = params["allow"].as_bool().unwrap_or(false);
                        let status = if allow { "approved" } else { "denied" };
                        Ok(json!({
                            "id": id,
                            "allowed": allow,
                            "status": status,
                            "active": true,
                            "entry": {
                                "id": 1,
                                "approval_id": id,
                                "action_kind": "write_file",
                                "target": "src/main.rs",
                                "decision": "ask",
                                "policy_mode": "enforce",
                                "approval_status": status
                            }
                        }))
                    }
                }
                "policy.audit" => Ok(json!({
                    "entries": [{
                        "id": 2,
                        "session_id": params.get("session_id").and_then(Value::as_i64).unwrap_or(7),
                        "tool_name": "run_command",
                        "action_kind": "run_command",
                        "target": "echo [REDACTED]",
                        "decision": "deny",
                        "reason": "denied by rule",
                        "rule_id": "deny-cmd",
                        "policy_mode": "audit_only",
                        "timestamp_ms": 1700000001000i64,
                        "created_at": "2027-01-01T00:00:01Z"
                    }]
                })),
                "provider.list" => Ok(json!({
                    "providers": [{ "id": "freellmapi", "has_api_key": true, "api_key": "raw-secret", "base_url": "http://127.0.0.1:31415/v1", "model": "gpt-4o" }],
                    "routing_policy": "default_provider",
                    "default_provider_id": "freellmapi"
                })),
                _ => Err(method_not_found(method)),
            }
        }
    }

    async fn spawn_gui_server(state: AppState) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
        let addr = listener.local_addr().expect("local addr");
        let app = crate::router(state);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    async fn spawn_mock_rpc(
        sock: &FsPath,
    ) -> (
        Arc<Mutex<Vec<(String, Value)>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let _ = std::fs::remove_file(sock);
        let listener = UnixListener::bind(sock).expect("bind unix");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let svc = Arc::new(MockRpcService {
            calls: Arc::clone(&calls),
        });
        let handle = tokio::spawn(async move {
            let _ = serve_concurrent(listener, svc).await;
        });
        (calls, handle)
    }

    #[test]
    fn semver_is_newer_version_cases() {
        assert!(is_newer_version("1.0.0", "1.0.1"));
        assert!(is_newer_version("v1.0.0", "1.1.0"));
        assert!(is_newer_version("0.9.9", "v1.0.0"));
        assert!(!is_newer_version("v1.2.0", "1.1.9"));
        assert!(!is_newer_version("1.2.0", "v1.2.0"));
        assert!(is_newer_version("1.0.0-beta.1", "1.0.0"));
        assert!(!is_newer_version("1.0.0", "1.0.0-beta.1"));
        assert!(is_newer_version("1.0.0-beta.2", "1.0.0-beta.10"));
        assert!(is_newer_version("1.0.0-alpha", "1.0.0-alpha.1"));
        assert!(is_newer_version("1.0.0-1", "1.0.0-alpha"));
        assert!(!is_newer_version("1.0.0-beta.1", "1.0.0-beta.1"));
        assert!(!is_newer_version("not-a-version", "1.0.0"));
        assert!(!is_newer_version("1.0.0", "1.2"));
        assert!(!is_newer_version("1.0.0", "1.0.0-"));
    }

    #[test]
    fn attachment_read_enforces_traversal_and_size_guards() {
        let dir = temp_dir("attach");
        let sub = dir.join("src");
        std::fs::create_dir_all(&sub).expect("create sub");
        std::fs::write(sub.join("main.rs"), "fn main() {}\n").expect("write main.rs");
        std::fs::write(dir.join("big.txt"), vec![b'a'; MAX_ATTACHMENT_BYTES + 1])
            .expect("write big");
        std::fs::write(dir.join("bin.dat"), b"\x00\x01\x02").expect("write bin");

        let ok = read_workspace_attachment(&dir, "src/main.rs").expect("valid file");
        assert_eq!(ok.name, "main.rs");
        assert_eq!(ok.path.as_deref(), Some("src/main.rs"));
        assert_eq!(ok.mime_type.as_deref(), Some("text/rust"));
        assert_eq!(ok.size_bytes, 13);

        let err_parent = read_workspace_attachment(&dir, "../etc/passwd").expect_err("reject ..");
        assert_eq!(err_parent.0, StatusCode::BAD_REQUEST);

        let err_abs = read_workspace_attachment(&dir, "/etc/passwd").expect_err("reject abs");
        assert_eq!(err_abs.0, StatusCode::BAD_REQUEST);

        let err_big = read_workspace_attachment(&dir, "big.txt").expect_err("reject oversize");
        assert_eq!(err_big.0, StatusCode::PAYLOAD_TOO_LARGE);

        let err_bin = read_workspace_attachment(&dir, "bin.dat").expect_err("reject binary");
        assert_eq!(err_bin.0, StatusCode::BAD_REQUEST);

        #[cfg(unix)]
        {
            let outside = temp_dir("attach-outside");
            let secret = outside.join("secret.txt");
            std::fs::write(&secret, "nope").expect("write outside");
            let link = dir.join("escape.txt");
            std::os::unix::fs::symlink(&secret, &link).expect("symlink");
            let err_sym =
                read_workspace_attachment(&dir, "escape.txt").expect_err("reject symlink escape");
            assert_eq!(err_sym.0, StatusCode::FORBIDDEN);
            let _ = std::fs::remove_dir_all(&outside);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn workspace_files_skips_ignored_dirs_and_filters() {
        let dir = temp_dir("ws");
        for sub in [
            ".git",
            "target",
            "node_modules",
            "build",
            "dist",
            ".next",
            "src",
        ] {
            std::fs::create_dir_all(dir.join(sub)).expect("mkdir");
            std::fs::write(dir.join(sub).join("item.rs"), "x").expect("write");
        }
        std::fs::write(dir.join(".env"), "SECRET=1").expect("write .env");
        std::fs::write(dir.join("README.md"), "# hi").expect("write README");

        let all = list_workspace_files(&dir, None, 50).expect("list");
        let paths: Vec<&str> = all.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, vec!["README.md", "src/item.rs"]);

        let filtered = list_workspace_files(&dir, Some("env"), 50).expect("list filtered");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].path, ".env");

        let git_filtered = list_workspace_files(&dir, Some("item"), 50).expect("filter item");
        assert_eq!(git_filtered.len(), 1);
        assert_eq!(git_filtered[0].path, "src/item.rs");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn health_offline_returns_200_with_remediation() {
        let _guard = ENV_LOCK.lock().await;
        std::env::remove_var("A2ALL_GUI_TOKEN");

        let dir = temp_dir("offline");
        let state = AppState::new(dir.join("missing.sock"))
            .with_workspace_root(dir.clone())
            .with_app_version("1.5.0");
        let (base, server) = spawn_gui_server(state).await;

        let resp = reqwest::get(format!("{base}/api/health"))
            .await
            .expect("get health");
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.expect("json");
        assert_eq!(body["overall"], "offline");
        assert_eq!(body["gui"]["version"], "1.5.0");
        assert_eq!(body["socket"]["exists"], false);
        assert_eq!(body["socket"]["reachable"], false);
        assert!(body["socket"]["remediation"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn health_online_and_provider_sanitizes_api_key() {
        let _guard = ENV_LOCK.lock().await;
        std::env::remove_var("A2ALL_GUI_TOKEN");

        let dir = temp_dir("online");
        let sock = dir.join("rpc.sock");
        let (_calls, rpc_server) = spawn_mock_rpc(&sock).await;
        let state = AppState::new(sock.clone())
            .with_workspace_root(dir.clone())
            .with_app_version("1.2.3");
        let (base, server) = spawn_gui_server(state).await;

        let health: Value = reqwest::get(format!("{base}/api/health"))
            .await
            .expect("health")
            .json()
            .await
            .expect("json");
        assert_eq!(health["overall"], "healthy");
        assert_eq!(health["socket"]["reachable"], true);
        assert!(health["providers"][0].get("api_key").is_none());

        let provider: Value = reqwest::get(format!("{base}/api/provider"))
            .await
            .expect("provider")
            .json()
            .await
            .expect("json");
        assert_eq!(provider["configured"], true);
        assert!(provider["providers"][0].get("api_key").is_none());

        server.abort();
        rpc_server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn run_stream_forwards_incremental_sse_events() {
        let _guard = ENV_LOCK.lock().await;
        std::env::remove_var("A2ALL_GUI_TOKEN");

        let dir = temp_dir("sse");
        let sock = dir.join("rpc.sock");
        let (_calls, rpc_server) = spawn_mock_rpc(&sock).await;
        let state = AppState::new(sock.clone()).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;

        let client = reqwest::Client::new();
        let mut resp = client
            .post(format!("{base}/api/run/stream"))
            .json(&json!({ "content": "hi", "session_id": 7 }))
            .send()
            .await
            .expect("stream send");
        assert_eq!(resp.status(), StatusCode::OK);
        let ctype = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ctype.contains("text/event-stream"));
        assert_eq!(
            resp.headers()
                .get("x-accel-buffering")
                .and_then(|v| v.to_str().ok()),
            Some("no")
        );

        let mut chunks = Vec::new();
        while let Some(chunk) = resp.chunk().await.expect("chunk") {
            chunks.push(String::from_utf8_lossy(&chunk).into_owned());
        }
        let body = chunks.concat();
        assert!(body.contains("event: started"));
        assert!(body.contains("event: delta"));
        assert!(body.contains("\"text\":\"Hello \""));
        assert!(body.contains("\"text\":\"world\""));
        assert!(body.contains("event: completed"));
        assert!(
            chunks.len() >= 2,
            "expected incremental SSE chunks, got {}",
            chunks.len()
        );

        server.abort();
        rpc_server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn session_routes_trash_precedence_and_steer_errors() {
        let _guard = ENV_LOCK.lock().await;
        std::env::remove_var("A2ALL_GUI_TOKEN");

        let dir = temp_dir("routes");
        let sock = dir.join("rpc.sock");
        let (calls, rpc_server) = spawn_mock_rpc(&sock).await;
        let state = AppState::new(sock.clone()).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;
        let client = reqwest::Client::new();

        // Static /api/sessions/trash must NOT collide with /api/sessions/{id}
        let empty_trash: Value = client
            .delete(format!("{base}/api/sessions/trash"))
            .send()
            .await
            .expect("empty trash")
            .json()
            .await
            .expect("json");
        assert_eq!(empty_trash["deleted"], 3);

        // Search routes to session.search with include_archived/include_trashed matching filter
        let search: Value = client
            .get(format!("{base}/api/sessions?filter=all&q=Main"))
            .send()
            .await
            .expect("search")
            .json()
            .await
            .expect("json");
        assert_eq!(search[0]["matched_in"], "title");

        // PATCH dispatches rename + pin + update_settings
        let patched: Value = client
            .patch(format!("{base}/api/sessions/7"))
            .json(&json!({ "title": "Renamed", "pinned": true, "model": "gpt-4o" }))
            .send()
            .await
            .expect("patch")
            .json()
            .await
            .expect("json");
        assert_eq!(patched["id"], 7);
        assert_eq!(patched["model"], "gpt-4o");

        // Trash, restore, duplicate, export, cancel
        let _ = client
            .post(format!("{base}/api/sessions/7/trash"))
            .send()
            .await
            .expect("trash");
        let _ = client
            .post(format!("{base}/api/sessions/7/restore"))
            .send()
            .await
            .expect("restore");
        let dup: Value = client
            .post(format!("{base}/api/sessions/7/duplicate"))
            .send()
            .await
            .expect("dup")
            .json()
            .await
            .expect("json");
        assert_eq!(dup["id"], 8);
        let exp: Value = client
            .get(format!("{base}/api/sessions/7/export"))
            .send()
            .await
            .expect("export")
            .json()
            .await
            .expect("json");
        assert_eq!(exp["format"], "markdown");
        let cancel: Value = client
            .post(format!("{base}/api/sessions/7/cancel"))
            .send()
            .await
            .expect("cancel")
            .json()
            .await
            .expect("json");
        assert_eq!(cancel["cancelled"], true);

        // Steer succeeds on supported harness, returns 400 JSON error on unsupported harness
        let steer_ok = client
            .post(format!("{base}/api/sessions/7/steer"))
            .json(&json!({ "content": "focus" }))
            .send()
            .await
            .expect("steer ok");
        assert_eq!(steer_ok.status(), StatusCode::OK);

        let steer_err = client
            .post(format!("{base}/api/sessions/99/steer"))
            .json(&json!({ "content": "focus" }))
            .send()
            .await
            .expect("steer err");
        assert_eq!(steer_err.status(), StatusCode::BAD_REQUEST);
        let err_json: Value = steer_err.json().await.expect("json");
        assert!(err_json["error"]
            .as_str()
            .unwrap()
            .contains("does not support"));

        let methods: Vec<String> = calls.lock().await.iter().map(|(m, _)| m.clone()).collect();
        assert!(methods.contains(&"session.empty_trash".to_string()));
        assert!(methods.contains(&"session.search".to_string()));
        assert!(methods.contains(&"session.rename".to_string()));
        assert!(methods.contains(&"session.pin".to_string()));
        assert!(methods.contains(&"session.update_settings".to_string()));
        assert!(methods.contains(&"session.trash".to_string()));
        assert!(methods.contains(&"session.restore".to_string()));
        assert!(methods.contains(&"session.duplicate".to_string()));
        assert!(methods.contains(&"session.export".to_string()));
        assert!(methods.contains(&"session.cancel".to_string()));

        let search_params = calls
            .lock()
            .await
            .iter()
            .find(|(m, _)| m == "session.search")
            .map(|(_, p)| p.clone())
            .expect("search call");
        assert_eq!(search_params["include_archived"], true);
        assert_eq!(search_params["include_trashed"], true);

        server.abort();
        rpc_server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bearer_auth_middleware_gates_api_routes() {
        let _guard = ENV_LOCK.lock().await;
        std::env::set_var("A2ALL_GUI_TOKEN", "top-secret");

        let dir = temp_dir("auth");
        let state = AppState::new(dir.join("missing.sock")).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;
        let client = reqwest::Client::new();

        let unauth = client
            .get(format!("{base}/api/health"))
            .send()
            .await
            .expect("unauth");
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        let unauth_json: Value = unauth.json().await.expect("json");
        assert_eq!(unauth_json["error"], "unauthorized");

        let authed = client
            .get(format!("{base}/api/health"))
            .bearer_auth("top-secret")
            .send()
            .await
            .expect("authed");
        assert_eq!(authed.status(), StatusCode::OK);

        std::env::remove_var("A2ALL_GUI_TOKEN");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn updates_check_returns_structured_payload_on_error() {
        let dir = temp_dir("updates");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let mock_gh = Router::new().route(
        "/repos/test/repo/releases/latest",
        get(|| async {
            JsonResp(json!({
                "tag_name": "v2.0.0",
                "html_url": "https://github.com/test/repo/releases/tag/v2.0.0",
                "body": "Major update",
                "published_at": "2026-12-30T00:00:00Z",
                "assets": [{ "name": "a2all.dmg", "browser_download_url": "https://example.com/a2all.dmg", "size": 123, "content_type": "application/x-apple-diskimage" }]
            }))
        }),
    );
        let gh_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_gh).await;
        });

        let state = AppState::new(dir.join("missing.sock"))
            .with_workspace_root(dir.clone())
            .with_app_version("1.5.0");
        let ok = check_updates_url(
            &state,
            &format!("http://{addr}/repos/test/repo/releases/latest"),
        )
        .await;
        assert_eq!(ok["latest_version"], "2.0.0");
        assert_eq!(ok["update_available"], true);
        assert_eq!(ok["assets"][0]["name"], "a2all.dmg");

        let err = check_updates_url(&state, &format!("http://{addr}/missing")).await;
        assert_eq!(err["update_available"], false);
        assert!(err["error"].as_str().is_some_and(|s| s.contains("404")));

        gh_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn serves_embedded_svg_assets_and_404s_unknown() {
        let _guard = ENV_LOCK.lock().await;
        std::env::set_var("A2ALL_GUI_TOKEN", "top-secret");

        let dir = temp_dir("assets");
        let state = AppState::new(dir.join("missing.sock")).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;
        let client = reqwest::Client::new();

        let expected = [
            "nav-grid-active.svg",
            "nav-grid.svg",
            "nav-board-active.svg",
            "nav-board.svg",
            "nav-canvas-active.svg",
            "nav-canvas.svg",
            "nav-agents-active.svg",
            "nav-agents.svg",
            "nav-link-active.svg",
            "nav-link.svg",
            "icon-search.svg",
            "icon-shield.svg",
            "status-running.svg",
            "status-waiting.svg",
            "icon-wifi.svg",
            "icon-menu.svg",
        ];

        for name in expected {
            let resp = client
                .get(format!("{base}/assets/{name}"))
                .send()
                .await
                .expect("asset request");
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "asset {name} should return 200"
            );
            let ctype = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(
                ctype.contains("image/svg+xml"),
                "asset {name} content-type was {ctype}"
            );
            let body = resp.text().await.expect("asset body");
            assert!(body.contains("<svg"), "asset {name} body missing <svg");
        }

        let missing = client
            .get(format!("{base}/assets/missing.svg"))
            .send()
            .await
            .expect("missing asset");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        std::env::remove_var("A2ALL_GUI_TOKEN");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn serves_bundled_fonts_publicly_with_immutable_cache() {
        let _guard = ENV_LOCK.lock().await;
        std::env::set_var("A2ALL_GUI_TOKEN", "top-secret");
        let dir = temp_dir("fonts");
        let state = AppState::new(dir.join("missing.sock")).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;
        let client = reqwest::Client::new();

        for name in [
            "font-inter-latin.woff2",
            "font-jetbrains-mono-latin.woff2",
            "font-space-grotesk-latin.woff2",
        ] {
            let resp = client
                .get(format!("{base}/assets/{name}"))
                .send()
                .await
                .expect("font request");
            assert_eq!(resp.status(), StatusCode::OK, "{name}");
            assert_eq!(resp.headers()[header::CONTENT_TYPE], "font/woff2");
            let cache = resp.headers()[header::CACHE_CONTROL].to_str().unwrap();
            assert!(cache.contains("immutable"), "{name}: {cache}");
            let body = resp.bytes().await.expect("font body");
            assert_eq!(&body[..4], b"wOF2", "{name} is not woff2");
        }
        let missing = client
            .get(format!("{base}/assets/font-nope.woff2"))
            .send()
            .await
            .expect("missing font");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        // Traversal / unknown asset names stay 404.
        let traversal = client
            .get(format!("{base}/assets/..%2Fsrc%2Fmain.rs"))
            .send()
            .await
            .expect("traversal asset");
        assert_eq!(traversal.status(), StatusCode::NOT_FOUND);

        // Root HTML and assets remain public even with a missing or wrong token,
        // while /api/* stays strictly token-gated.
        let root = client.get(format!("{base}/")).send().await.expect("root");
        assert_eq!(root.status(), StatusCode::OK);
        let font_with_bad_token = client
            .get(format!("{base}/assets/font-inter-latin.woff2"))
            .bearer_auth("wrong-token")
            .send()
            .await
            .expect("font bad token");
        assert_eq!(font_with_bad_token.status(), StatusCode::OK);

        let api_unauth = client
            .get(format!("{base}/api/status"))
            .send()
            .await
            .expect("api unauth");
        assert_eq!(api_unauth.status(), StatusCode::UNAUTHORIZED);
        let api_wrong = client
            .get(format!("{base}/api/status"))
            .bearer_auth("wrong-token")
            .send()
            .await
            .expect("api wrong token");
        assert_eq!(api_wrong.status(), StatusCode::UNAUTHORIZED);

        std::env::remove_var("A2ALL_GUI_TOKEN");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn index_html_bundles_fonts_without_google_fonts() {
        let html = include_str!("../dist/index.html");
        assert!(!html.contains("fonts.googleapis.com"));
        assert!(!html.contains("fonts.gstatic.com"));
        for f in [
            "font-inter-latin",
            "font-jetbrains-mono-latin",
            "font-space-grotesk-latin",
        ] {
            assert!(html.contains(f), "missing @font-face for {f}");
        }
        assert!(html.contains("font-display: swap"));
        assert!(html.contains("prefers-reduced-motion"));
        assert!(html.contains(r#"id="recoveryBanner" role="alert""#));
        assert!(html.contains(".palette-input-wrap:focus-within"));
        assert!(html.contains(".browser-url-input:focus-within"));
        assert!(html.contains(r#"id="sidebarPaletteBtn" title="Palet perintah (⌘K)" aria-label="#));
        for nav in [
            "Workspace (⌘1)",
            "Dispatch (⌘2)",
            "Live Canvas (⌘3)",
            "Agent Hub (⌘4)",
            "Koneksi (⌘5)",
        ] {
            assert!(
                html.contains(&format!(r#"aria-label="{nav}""#)),
                "missing nav aria-label {nav}"
            );
        }
    }

    #[tokio::test]
    async fn approvals_and_policy_audit_routes_forward_and_gate_auth() {
        let _guard = ENV_LOCK.lock().await;
        std::env::set_var("A2ALL_GUI_TOKEN", "top-secret");

        let dir = temp_dir("approvals");
        let sock = dir.join("engine.sock");
        let (calls, rpc_task) = spawn_mock_rpc(&sock).await;
        let state = AppState::new(sock).with_workspace_root(dir.clone());
        let (base, server) = spawn_gui_server(state).await;
        let client = reqwest::Client::new();

        // All three routes stay strictly behind /api/* bearer auth.
        for req in [
            client.get(format!("{base}/api/approvals")),
            client
                .post(format!("{base}/api/approvals/apr-1/resolve"))
                .json(&json!({ "allow": true })),
            client.get(format!("{base}/api/policy/audit")),
        ] {
            let resp = req.send().await.expect("unauth request");
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        }

        // GET /api/approvals forwards query parameters.
        let listed = client
            .get(format!(
                "{base}/api/approvals?session_id=7&include_resolved=true&limit=25"
            ))
            .bearer_auth("top-secret")
            .send()
            .await
            .expect("approvals list");
        assert_eq!(listed.status(), StatusCode::OK);
        let listed_json: Value = listed.json().await.expect("json");
        assert_eq!(listed_json["approvals"][0]["approval_id"], "apr-1");
        assert_eq!(listed_json["approvals"][0]["policy_mode"], "audit_only");

        // POST /api/approvals/{id}/resolve (allow & deny).
        let approved = client
            .post(format!("{base}/api/approvals/apr-1/resolve"))
            .bearer_auth("top-secret")
            .json(&json!({ "allow": true }))
            .send()
            .await
            .expect("resolve allow");
        assert_eq!(approved.status(), StatusCode::OK);
        let approved_json: Value = approved.json().await.expect("json");
        assert_eq!(approved_json["status"], "approved");
        assert_eq!(approved_json["allowed"], true);
        assert_eq!(approved_json["active"], true);

        let denied = client
            .post(format!("{base}/api/approvals/apr-2/resolve"))
            .bearer_auth("top-secret")
            .json(&json!({ "allow": false }))
            .send()
            .await
            .expect("resolve deny");
        assert_eq!(denied.status(), StatusCode::OK);
        assert_eq!(
            denied.json::<Value>().await.expect("json")["status"],
            "denied"
        );

        // Missing/already-resolved maps -32602 -> HTTP 400 with structured error JSON.
        let missing = client
            .post(format!("{base}/api/approvals/already-resolved/resolve"))
            .bearer_auth("top-secret")
            .json(&json!({ "allow": true }))
            .send()
            .await
            .expect("resolve already-resolved");
        assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
        let missing_json: Value = missing.json().await.expect("json");
        assert_eq!(missing_json["code"], INVALID_PARAMS);
        assert!(missing_json["error"]
            .as_str()
            .unwrap_or("")
            .contains("not pending"));

        // Blank path segment (whitespace-only) rejected before RPC.
        let blank = client
            .post(format!("{base}/api/approvals/%20%20/resolve"))
            .bearer_auth("top-secret")
            .json(&json!({ "allow": true }))
            .send()
            .await
            .expect("resolve blank");
        assert_eq!(blank.status(), StatusCode::BAD_REQUEST);

        // GET /api/policy/audit forwards session_id and limit.
        let audit = client
            .get(format!("{base}/api/policy/audit?session_id=7&limit=50"))
            .bearer_auth("top-secret")
            .send()
            .await
            .expect("policy audit");
        assert_eq!(audit.status(), StatusCode::OK);
        let audit_json: Value = audit.json().await.expect("json");
        assert_eq!(audit_json["entries"][0]["decision"], "deny");
        assert_eq!(audit_json["entries"][0]["policy_mode"], "audit_only");

        let recorded = calls.lock().await;
        assert!(recorded.iter().any(|(m, p)| {
            m == "approval.list"
                && p["session_id"] == 7
                && p["include_resolved"] == true
                && p["limit"] == 25
        }));
        assert!(recorded
            .iter()
            .any(|(m, p)| { m == "approval.resolve" && p["id"] == "apr-1" && p["allow"] == true }));
        assert!(recorded
            .iter()
            .any(|(m, p)| { m == "policy.audit" && p["session_id"] == 7 && p["limit"] == 50 }));
        drop(recorded);

        std::env::remove_var("A2ALL_GUI_TOKEN");
        server.abort();
        rpc_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn index_html_handles_approvals_and_policy_audit() {
        let html = include_str!("../dist/index.html");
        for needle in [
            r#"id="viewApprovals""#,
            "Tinjau persetujuan",
            "Tinjau permintaan izin tulis",
            "approval_required",
            "approval_resolved",
            "policy_denied",
            "audit saja",
            "Tunda",
            "Izinkan",
            "/approvals",
            "/policy/audit",
            "policy_mode",
            r#"role="alert""#,
        ] {
            assert!(html.contains(needle), "dist/index.html missing {needle}");
        }
    }
}
