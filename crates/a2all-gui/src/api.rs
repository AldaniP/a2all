use a2all_core::Message;
use a2all_rpc::Client;
use axum::{extract::{State, Path, Json}, http::StatusCode, response::Json as JsonResp, response::Html};
use axum::routing::{delete, get, post};
use axum::Router;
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

async fn harnesses_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client.call("harness.list", None).await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

async fn sessions_handler(State(state): State<AppState>) -> (StatusCode, JsonResp<serde_json::Value>) {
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
    let v = client.call("session.create", Some(serde_json::json!({ "title": title }))).await;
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
    let v = client.call("session.messages", Some(serde_json::json!({ "session_id": session_id }))).await;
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
                message: Message { role: "assistant".into(), content: "".into() },
            }),
        ),
    }
}

async fn delete_session_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> (StatusCode, JsonResp<serde_json::Value>) {
    let mut client = state.client.lock().await;
    let v = client.call("session.delete", Some(serde_json::json!({ "session_id": id }))).await;
    match v {
        Ok(v) => (StatusCode::OK, JsonResp(v)),
        Err(_) => (StatusCode::BAD_GATEWAY, JsonResp(serde_json::json!(null))),
    }
}

pub fn routes(state: AppState) -> Router<()> {
    Router::new()
        .route("/api/status", get(status_handler))
        .route("/api/harnesses", get(harnesses_handler))
        .route("/api/sessions", get(sessions_handler).post(create_session_handler))
        .route("/api/sessions/{id}/messages", get(messages_handler))
        .route("/api/sessions/{id}", delete(delete_session_handler))
        .route("/api/run", post(run_handler))
        .with_state(state)
}

pub async fn root_handler() -> Html<&'static str> {
    Html(include_str!("../dist/index.html"))
}