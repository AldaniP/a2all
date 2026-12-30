use a2all_core::Message;
use a2all_rpc::Client;
use axum::routing::{delete, get, post};
use axum::Router;
use axum::{
    extract::{Json, Path, State},
    http::StatusCode,
    response::Html,
    response::Json as JsonResp,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub client: Arc<tokio::sync::Mutex<Client>>,
}

impl AppState {
    pub fn new(client: Client) -> Self {
        Self {
            client: Arc::new(tokio::sync::Mutex::new(client)),
        }
    }
}

#[derive(Serialize)]
struct StatusResponse {
    version: String,
    harnesses: usize,
    sessions: usize,
}

#[derive(Deserialize)]
struct CreateSessionRequest {
    title: Option<String>,
}

#[derive(Deserialize)]
struct RunRequest {
    content: String,
    harness_id: Option<String>,
    session_id: Option<i64>,
}

#[derive(Deserialize, Serialize, Clone)]
struct ProviderRequest {
    api_key: String,
    base_url: Option<String>,
    model: Option<String>,
}

#[derive(Serialize)]
struct ProviderStatus {
    configured: bool,
    base_url: String,
    model: String,
}

#[derive(Serialize)]
struct RunResponse {
    session_id: i64,
    harness_id: String,
    message: Message,
}

async fn status_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<StatusResponse>) {
    let mut client = state.client.lock().await;
    let v = client.call("engine.status", None).await;
    match v {
        Ok(v) => (
            StatusCode::OK,
            JsonResp(StatusResponse {
                version: v["version"].as_str().unwrap_or("0.0.0").to_string(),
                harnesses: v["harnesses"].as_u64().unwrap_or(0) as usize,
                sessions: v["sessions"].as_u64().unwrap_or(0) as usize,
            }),
        ),
        Err(_) => (
            StatusCode::BAD_GATEWAY,
            JsonResp(StatusResponse {
                version: "0.0.0".into(),
                harnesses: 0,
                sessions: 0,
            }),
        ),
    }
}

async fn harnesses_handler(
    State(state): State<AppState>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client.call("harness.list", None).await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

async fn sessions_handler(
    State(state): State<AppState>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client.call("session.list", None).await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

async fn create_session_handler(
    State(state): State<AppState>,
    Json(req): Json<CreateSessionRequest>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let title = req.title.unwrap_or_else(|| "session".to_string());
    let v = client
        .call(
            "session.create",
            Some(serde_json::json!({ "title": title })),
        )
        .await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

async fn messages_handler(
    State(state): State<AppState>,
    Path(session_id): Path<i64>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client
        .call(
            "session.messages",
            Some(serde_json::json!({ "session_id": session_id })),
        )
        .await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

async fn run_handler(
    State(state): State<AppState>,
    Json(req): Json<RunRequest>,
) -> (StatusCode, JsonResp<RunResponse>) {
    let mut client = state.client.lock().await;
    let mut params = serde_json::json!({ "content": req.content });
    if let Some(h) = req.harness_id {
        params["harness_id"] = serde_json::json!(h);
    }
    if let Some(s) = req.session_id {
        params["session_id"] = serde_json::json!(s);
    }
    let v = client.call("run.turn", Some(params)).await;
    match v {
        Ok(v) => (
            StatusCode::OK,
            JsonResp(RunResponse {
                session_id: v["session_id"].as_i64().unwrap_or(0),
                harness_id: v["harness_id"].as_str().unwrap_or("").to_string(),
                message: serde_json::from_value(v["message"].clone()).unwrap_or(Message {
                    role: "assistant".into(),
                    content: "".into(),
                }),
            }),
        ),
        Err(_) => (
            StatusCode::BAD_GATEWAY,
            JsonResp(RunResponse {
                session_id: 0,
                harness_id: "".into(),
                message: Message {
                    role: "assistant".into(),
                    content: "".into(),
                },
            }),
        ),
    }
}

async fn delete_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client
        .call(
            "session.delete",
            Some(serde_json::json!({ "session_id": id })),
        )
        .await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

fn provider_config_path() -> Option<std::path::PathBuf> {
    std::env::var("HOME").ok().map(|home| {
        std::path::PathBuf::from(home)
            .join(".a2all")
            .join("provider.json")
    })
}

async fn provider_get_handler(
    State(_state): State<AppState>,
) -> (StatusCode, JsonResp<ProviderStatus>) {
    if let Some(path) = provider_config_path() {
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
                return (
                    StatusCode::OK,
                    JsonResp(ProviderStatus {
                        configured: v["api_key"].as_str().is_some_and(|s| !s.trim().is_empty()),
                        base_url: v["base_url"]
                            .as_str()
                            .unwrap_or("http://127.0.0.1:31415/v1")
                            .to_string(),
                        model: v["model"].as_str().unwrap_or("auto").to_string(),
                    }),
                );
            }
        }
    }
    (
        StatusCode::OK,
        JsonResp(ProviderStatus {
            configured: false,
            base_url: "http://127.0.0.1:31415/v1".to_string(),
            model: "auto".to_string(),
        }),
    )
}

async fn provider_put_handler(
    State(state): State<AppState>,
    Json(req): Json<ProviderRequest>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    if req.api_key.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            JsonResp(serde_json::json!({ "error": "api_key is required" })),
        );
    }
    let base_url = req
        .base_url
        .unwrap_or_else(|| "http://127.0.0.1:31415/v1".to_string());
    let model = req.model.unwrap_or_else(|| "auto".to_string());

    let mut client = state.client.lock().await;
    let params = serde_json::json!({
        "api_key": req.api_key.clone(),
        "base_url": base_url,
        "model": model,
    });
    let configured = match client.call("provider.configure", Some(params)).await {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                JsonResp(serde_json::json!({ "error": err.to_string() })),
            )
        }
    };
    drop(client);

    if let Some(path) = provider_config_path() {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let saved = serde_json::json!({
            "api_key": req.api_key.clone(),
            "base_url": base_url,
            "model": model,
        });
        if let Ok(raw) = serde_json::to_vec_pretty(&saved) {
            let _ = std::fs::write(path, raw);
        }
    }

    (StatusCode::OK, JsonResp(configured))
}

async fn provider_delete_handler(
    State(state): State<AppState>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let result = match client.call("provider.clear", None).await {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                JsonResp(serde_json::json!({ "error": err.to_string() })),
            )
        }
    };
    drop(client);

    if let Some(path) = provider_config_path() {
        let _ = std::fs::remove_file(path);
    }
    (StatusCode::OK, JsonResp(result))
}

pub fn routes(state: AppState) -> Router<()> {
    Router::new()
        .route("/api/status", get(status_handler))
        .route("/api/harnesses", get(harnesses_handler))
        .route(
            "/api/sessions",
            get(sessions_handler).post(create_session_handler),
        )
        .route("/api/sessions/{id}/messages", get(messages_handler))
        .route("/api/sessions/{id}", delete(delete_session_handler))
        .route("/api/run", post(run_handler))
        .route(
            "/api/provider",
            get(provider_get_handler)
                .post(provider_put_handler)
                .delete(provider_delete_handler),
        )
        .with_state(state)
}

pub async fn root_handler() -> Html<&'static str> {
    Html(include_str!("../dist/index.html"))
}
