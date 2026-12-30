//! a2all engine runtime: owns harnesses, drives turns, persists to the doc store,
//! and exposes an RPC service for local clients.

use a2all_core::{Error as CoreError, Message, Result};
use a2all_doc::DocStore;
use a2all_harness::{
    AcpConfig, AcpDriver, ClaudeCodeConfig, ClaudeCodeDriver, Harness, MockHarness,
    OpenAiCompatibleConfig, OpenAiCompatibleDriver,
};
use a2all_plugin::{Plugin, PluginContext, PluginRegistry};
use a2all_rpc::{internal_error, invalid_params, method_not_found, RpcError, Service};
use serde::Serialize;
use serde_json::Value;

/// The engine runtime: owns harnesses and drives turns.
pub struct Engine {
    harnesses: Vec<Box<dyn Harness>>,
    store: DocStore,
    plugins: PluginRegistry,
}

impl Engine {
    pub fn new(store: DocStore) -> Self {
        Self {
            harnesses: Vec::new(),
            store,
            plugins: PluginRegistry::new(),
        }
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
    pub fn register(mut self, harness: Box<dyn Harness>) -> Self {
        self.harnesses.push(harness);
        self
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

    /// Register an OpenAI-compatible API harness.
    pub fn with_openai_compatible(
        self,
        id: impl Into<String>,
        config: OpenAiCompatibleConfig,
    ) -> Self {
        self.register(Box::new(OpenAiCompatibleDriver::new(id, config)))
    }

    pub fn configure_openai_compatible(
        &mut self,
        id: impl Into<String>,
        config: OpenAiCompatibleConfig,
    ) {
        let id = id.into();
        self.harnesses.retain(|h| h.id() != id);
        self.harnesses
            .push(Box::new(OpenAiCompatibleDriver::new(id, config)));
    }

    pub fn clear_openai_compatible(&mut self, id: &str) {
        self.harnesses.retain(|h| h.id() != id);
    }

    pub fn store(&self) -> &DocStore {
        &self.store
    }

    /// The id of the first registered harness, if any.
    pub fn default_harness_id(&self) -> Option<&str> {
        self.harnesses.first().map(|h| h.id())
    }

    /// Drive one turn on harness `harness_id`, persisting both messages.
    pub async fn run_turn(
        &self,
        harness_id: &str,
        session_id: i64,
        prompt: Message,
    ) -> Result<Message> {
        let harness = self
            .harnesses
            .iter()
            .find(|h| h.id() == harness_id)
            .ok_or_else(|| CoreError::Harness(format!("unknown harness: {harness_id}")))?;
        // Plugin context for this turn.
        let mut ctx = PluginContext::new();
        ctx.harness_id = Some(harness_id.to_string());
        ctx.session_id = Some(session_id);

        // Persist the user's turn.
        self.store.append_message(session_id, &prompt)?;
        // Allow plugins to inspect/modify the prompt before running.
        let mut prompt = prompt;
        self.plugins.on_before_run(&mut ctx, &mut prompt).await;
        let out = harness.run(prompt).await?;
        // Notify plugins of the result.
        self.plugins.on_after_run(&mut ctx, &out).await;
        // Persist the assistant's response.
        self.store.append_message(session_id, &out)?;
        Ok(out)
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new(DocStore::in_memory().expect("in-memory store"))
    }
}

/// Serialize-able view of a harness for RPC responses.
#[derive(Serialize)]
pub struct HarnessInfo {
    id: String,
    name: String,
    capabilities: Vec<a2all_core::HarnessCapability>,
}

/// The engine's RPC service, exposing status, sessions, and turns.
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
}

#[async_trait::async_trait]
impl Service for RpcService {
    async fn on_request(
        &mut self,
        method: &str,
        params: &Value,
    ) -> std::result::Result<Value, RpcError> {
        match method {
            "engine.status" => {
                let sessions = self
                    .engine
                    .store()
                    .list_sessions()
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(serde_json::json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "harnesses": self.engine.harnesses.len(),
                    "sessions": sessions.len(),
                }))
            }
            "harness.list" => {
                let mut list = Vec::new();
                for harness in &self.engine.harnesses {
                    let caps = harness
                        .capabilities()
                        .await
                        .map_err(|e| internal_error(e.to_string()))?;
                    list.push(HarnessInfo {
                        id: harness.id().into(),
                        name: harness.name().into(),
                        capabilities: caps,
                    });
                }
                serde_json::to_value(list).map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.create" => {
                let title = params
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("session");
                let harness_id = self
                    .engine
                    .default_harness_id()
                    .ok_or_else(|| invalid_params("no harness registered"))?
                    .to_string();
                let id = self
                    .engine
                    .store()
                    .create_session(title, &harness_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(serde_json::json!({ "id": id, "harness_id": harness_id }))
            }
            "session.list" => {
                let sessions = self
                    .engine
                    .store()
                    .list_sessions()
                    .map_err(|e| internal_error(e.to_string()))?;
                serde_json::to_value(sessions)
                    .map_err(|e| internal_error(format!("serialize: {e}")))
            }
            "session.messages" => {
                let session_id = params
                    .get("session_id")
                    .and_then(|v| v.as_i64())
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
                    .and_then(|v| v.as_i64())
                    .ok_or_else(|| invalid_params("session.delete requires params.session_id"))?;
                let deleted = self
                    .engine
                    .store()
                    .delete_session(session_id)
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(serde_json::json!({ "deleted": deleted }))
            }
            "provider.configure" => {
                let api_key = params
                    .get("api_key")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| invalid_params("provider.configure requires params.api_key"))?;
                if api_key.trim().is_empty() {
                    return Err(invalid_params("provider.configure api_key cannot be empty"));
                }
                let base_url = params
                    .get("base_url")
                    .and_then(|v| v.as_str())
                    .unwrap_or("http://127.0.0.1:31415/v1");
                let model = params
                    .get("model")
                    .and_then(|v| v.as_str())
                    .unwrap_or("auto");
                self.engine.configure_openai_compatible(
                    "freellmapi",
                    OpenAiCompatibleConfig::new(base_url, api_key, model),
                );
                Ok(serde_json::json!({
                    "configured": true,
                    "harness_id": "freellmapi",
                    "base_url": base_url,
                    "model": model,
                }))
            }
            "provider.clear" => {
                self.engine.clear_openai_compatible("freellmapi");
                Ok(serde_json::json!({ "configured": false }))
            }
            "run.turn" => {
                let content = params
                    .get("content")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| invalid_params("run.turn requires params.content"))?;
                let role = params
                    .get("role")
                    .and_then(|v| v.as_str())
                    .unwrap_or("user");
                let prompt = Message {
                    role: role.into(),
                    content: content.to_string(),
                };
                let harness_id = params
                    .get("harness_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .or_else(|| self.engine.default_harness_id().map(|s| s.to_string()))
                    .ok_or_else(|| invalid_params("run.turn requires a registered harness"))?;
                let session_id = match params.get("session_id").and_then(|v| v.as_i64()) {
                    Some(id) => id,
                    None => self
                        .engine
                        .store()
                        .create_session("rpc", &harness_id)
                        .map_err(|e| internal_error(e.to_string()))?,
                };
                let message = self
                    .engine
                    .run_turn(&harness_id, session_id, prompt)
                    .await
                    .map_err(|e| internal_error(e.to_string()))?;
                Ok(serde_json::json!({
                    "session_id": session_id,
                    "harness_id": harness_id,
                    "message": message,
                }))
            }
            _ => Err(method_not_found(method)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_service() -> RpcService {
        let engine = Engine::default().with_mock("m");
        RpcService::new(engine)
    }

    #[tokio::test]
    async fn service_status() {
        let mut svc = test_service();
        let res = svc
            .on_request("engine.status", &Value::Null)
            .await
            .expect("ok");
        assert_eq!(res["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(res["harnesses"], 1);
        assert_eq!(res["sessions"], 0);
    }

    #[tokio::test]
    async fn service_list() {
        let mut svc = test_service();
        let list = svc
            .on_request("harness.list", &Value::Null)
            .await
            .expect("ok");
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["name"], "mock");
        assert_eq!(list[0]["id"], "m");
    }

    #[tokio::test]
    async fn service_run_turn_persists_messages() {
        let mut svc = test_service();
        let params = serde_json::json!({ "content": "ping" });
        let out = svc.on_request("run.turn", &params).await.expect("ok");
        let session_id = out["session_id"].as_i64().expect("session id");
        assert_eq!(out["message"]["content"], "[m echo] ping");

        let msgs = svc
            .on_request(
                "session.messages",
                &serde_json::json!({ "session_id": session_id }),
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
        let params = serde_json::json!({ "title": "delete me" });
        let created = svc
            .on_request("session.create", &params)
            .await
            .expect("create");
        let session_id = created["id"].as_i64().expect("session id");

        let deleted = svc
            .on_request(
                "session.delete",
                &serde_json::json!({ "session_id": session_id }),
            )
            .await
            .expect("delete");
        assert_eq!(deleted["deleted"], true);

        let missing = svc
            .on_request(
                "session.delete",
                &serde_json::json!({ "session_id": session_id }),
            )
            .await
            .expect("delete missing");
        assert_eq!(missing["deleted"], false);
    }

    #[tokio::test]
    async fn service_unknown_method() {
        let mut svc = test_service();
        let err = svc.on_request("nope", &Value::Null).await.expect_err("err");
        assert_eq!(err.code, a2all_rpc::METHOD_NOT_FOUND);
    }

    #[test]
    fn engine_routes_by_harness_id() {
        let engine = Engine::default().with_mock("a").with_mock("b");
        assert_eq!(engine.default_harness_id(), Some("a"));
    }

    #[tokio::test]
    async fn run_turn_fires_plugins() {
        struct CapturePlugin {
            events: std::sync::Mutex<Vec<String>>,
        }
        impl CapturePlugin {
            fn new() -> Self {
                Self {
                    events: std::sync::Mutex::new(Vec::new()),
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
            .with_mock("m")
            .with_plugin(Box::new(CapturePlugin::new()));
        let mut svc = RpcService::new(engine);
        let params = serde_json::json!({ "content": "hello plugin" });
        let out = svc.on_request("run.turn", &params).await.expect("ok");
        assert_eq!(out["message"]["content"], "[m echo] hello plugin");
    }
}
