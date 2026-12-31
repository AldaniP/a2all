//! Plugin system for user customization of the a2all engine.
//!
//! Plugins implement the [`Plugin`] trait and are registered with a
//! [`PluginRegistry`]. The engine invokes lifecycle hooks
//! (`on_session_create`, `on_before_run`, `on_after_run`) so users can
//! extend behavior (logging, filtering, custom tooling) without modifying
//! the core.

pub mod permission;

use a2all_core::Message;
use async_trait::async_trait;
use std::collections::BTreeMap;

/// A mutable context passed to plugin hooks.
#[derive(Debug, Clone)]
pub struct PluginContext {
    /// The harness instance id handling the current request, if known.
    pub harness_id: Option<String>,
    /// The session id, if known.
    pub session_id: Option<i64>,
    /// Arbitrary key/value data shared across plugins within one turn.
    pub data: BTreeMap<String, serde_json::Value>,
}

impl PluginContext {
    pub fn new() -> Self {
        Self {
            harness_id: None,
            session_id: None,
            data: BTreeMap::new(),
        }
    }
}

impl Default for PluginContext {
    fn default() -> Self {
        Self::new()
    }
}

/// A plugin that can hook into engine lifecycle events.
#[async_trait]
pub trait Plugin: Send + Sync {
    /// Stable plugin id.
    fn id(&self) -> &str;

    /// Called when a new session is created.
    async fn on_session_create(&self, _ctx: &mut PluginContext) {}

    /// Called before a turn runs. Plugins may inspect/modify the prompt.
    async fn on_before_run(&self, _ctx: &mut PluginContext, _prompt: &mut Message) {}

    /// Called after a turn completes.
    async fn on_after_run(&self, _ctx: &mut PluginContext, _response: &Message) {}
    /// Called for each streaming turn event emitted while a turn is running.
    async fn on_turn_event(&self, _ctx: &PluginContext, _event: &a2all_core::TurnEvent) {}
}

/// A registry of plugins, invoked in registration order.
pub struct PluginRegistry {
    plugins: Vec<Box<dyn Plugin>>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self {
            plugins: Vec::new(),
        }
    }

    pub fn register(&mut self, plugin: Box<dyn Plugin>) {
        self.plugins.push(plugin);
    }

    pub fn plugins(&self) -> &[Box<dyn Plugin>] {
        &self.plugins
    }

    pub async fn on_session_create(&self, ctx: &mut PluginContext) {
        for p in &self.plugins {
            p.on_session_create(ctx).await;
        }
    }

    pub async fn on_before_run(&self, ctx: &mut PluginContext, prompt: &mut Message) {
        for p in &self.plugins {
            p.on_before_run(ctx, prompt).await;
        }
    }

    pub async fn on_after_run(&self, ctx: &mut PluginContext, response: &Message) {
        for p in &self.plugins {
            p.on_after_run(ctx, response).await;
        }
    }
    pub async fn on_turn_event(&self, ctx: &PluginContext, event: &a2all_core::TurnEvent) {
        for p in &self.plugins {
            p.on_turn_event(ctx, event).await;
        }
    }
}

impl Default for PluginRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// A built-in logging plugin for demonstration / testing.
pub struct LoggingPlugin {
    pub id: String,
    pub log: std::sync::Mutex<Vec<String>>,
}

impl LoggingPlugin {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            log: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn entries(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

#[async_trait]
impl Plugin for LoggingPlugin {
    fn id(&self) -> &str {
        &self.id
    }

    async fn on_session_create(&self, ctx: &mut PluginContext) {
        self.log
            .lock()
            .unwrap()
            .push(format!("session_create: {:?}", ctx.session_id));
    }

    async fn on_before_run(&self, ctx: &mut PluginContext, prompt: &mut Message) {
        self.log
            .lock()
            .unwrap()
            .push(format!("before_run: {}", prompt.content));
        // Allow a plugin to tag context.
        ctx.data
            .insert("logged".into(), serde_json::Value::Bool(true));
    }

    async fn on_after_run(&self, _ctx: &mut PluginContext, response: &Message) {
        self.log
            .lock()
            .unwrap()
            .push(format!("after_run: {}", response.content));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct UpperCasePlugin;

    #[async_trait]
    impl Plugin for UpperCasePlugin {
        fn id(&self) -> &str {
            "uppercase"
        }
        async fn on_before_run(&self, _ctx: &mut PluginContext, prompt: &mut Message) {
            prompt.content = prompt.content.to_uppercase();
        }
    }

    #[tokio::test]
    async fn registry_invokes_plugins_in_order() {
        let mut registry = PluginRegistry::new();
        registry.register(Box::new(UpperCasePlugin));
        registry.register(Box::new(LoggingPlugin::new("logger2")));

        let mut ctx = PluginContext::new();
        let mut prompt = Message {
            role: "user".into(),
            content: "hello".into(),
        };
        registry.on_before_run(&mut ctx, &mut prompt).await;
        assert_eq!(prompt.content, "HELLO");
        assert_eq!(ctx.data.get("logged"), Some(&serde_json::Value::Bool(true)));
    }

    #[tokio::test]
    async fn logging_plugin_records_lifecycle() {
        let logger = LoggingPlugin::new("log");
        let mut ctx = PluginContext::new();
        ctx.session_id = Some(7);
        let mut prompt = Message {
            role: "user".into(),
            content: "ping".into(),
        };
        let resp = Message {
            role: "assistant".into(),
            content: "pong".into(),
        };
        logger.on_session_create(&mut ctx).await;
        logger.on_before_run(&mut ctx, &mut prompt).await;
        logger.on_after_run(&mut ctx, &resp).await;
        let entries = logger.entries();
        assert_eq!(entries.len(), 3);
        assert!(entries[0].contains("session_create"));
        assert!(entries[1].contains("before_run"));
        assert!(entries[2].contains("after_run"));
    }

    struct EventRecorder {
        id: &'static str,
        order: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl Plugin for EventRecorder {
        fn id(&self) -> &str {
            self.id
        }

        async fn on_turn_event(&self, _ctx: &PluginContext, event: &a2all_core::TurnEvent) {
            if let a2all_core::TurnEvent::Delta { text } = event {
                self.order
                    .lock()
                    .unwrap()
                    .push(format!("{}:{text}", self.id));
            }
        }
    }

    #[tokio::test]
    async fn registry_invokes_on_turn_event_in_order() {
        let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut registry = PluginRegistry::new();
        registry.register(Box::new(EventRecorder {
            id: "first",
            order: std::sync::Arc::clone(&order),
        }));
        registry.register(Box::new(EventRecorder {
            id: "second",
            order: std::sync::Arc::clone(&order),
        }));

        let ctx = PluginContext::new();
        let event = a2all_core::TurnEvent::Delta {
            text: "chunk".into(),
        };
        registry.on_turn_event(&ctx, &event).await;

        assert_eq!(
            *order.lock().unwrap(),
            vec!["first:chunk".to_string(), "second:chunk".to_string()]
        );
    }
}
