use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Harness error: {0}")]
    Harness(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Message {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HarnessCapability {
    pub name: String,
    pub supported: bool,
}

/// An attachment included with a turn request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Attachment {
    pub name: String,
    pub path: Option<String>,
    pub mime_type: Option<String>,
    pub content: String,
    pub size_bytes: usize,
}

/// Token consumption metrics for a model invocation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub model: Option<String>,
}

/// How the engine selects a provider/harness for a turn.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoutingPolicy {
    #[default]
    Manual,
    DefaultProvider,
    PriorityFallback,
}

/// Per-turn execution options passed to a harness driver.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TurnOptions {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub routing_policy: Option<RoutingPolicy>,
}

/// Health classification for a configured provider/harness.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Unavailable,
    Unconfigured,
    Error,
}

/// Health probe result for a single provider/harness instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProviderHealth {
    pub id: String,
    pub name: String,
    pub status: HealthStatus,
    pub detail: String,
    pub remediation: Option<String>,
    pub latency_ms: Option<u64>,
    pub model: Option<String>,
}

/// Kind of recorded activity log entry.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    Progress,
    ToolCall,
    ToolResult,
    Command,
    Diff,
    Usage,
    Steered,
    Cancelled,
    Error,
}

impl ActivityKind {
    /// Stable snake_case string representation matching serde serialization.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Progress => "progress",
            Self::ToolCall => "tool_call",
            Self::ToolResult => "tool_result",
            Self::Command => "command",
            Self::Diff => "diff",
            Self::Usage => "usage",
            Self::Steered => "steered",
            Self::Cancelled => "cancelled",
            Self::Error => "error",
        }
    }
}

impl std::fmt::Display for ActivityKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ActivityKind {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "progress" => Ok(Self::Progress),
            "tool_call" => Ok(Self::ToolCall),
            "tool_result" => Ok(Self::ToolResult),
            "command" => Ok(Self::Command),
            "diff" => Ok(Self::Diff),
            "usage" => Ok(Self::Usage),
            "steered" => Ok(Self::Steered),
            "cancelled" => Ok(Self::Cancelled),
            "error" => Ok(Self::Error),
            other => Err(Error::Harness(format!("unknown activity kind: {other}"))),
        }
    }
}

/// A persisted activity record associated with a turn or session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActivityEntry {
    pub id: i64,
    pub session_id: Option<i64>,
    pub turn_id: String,
    pub kind: ActivityKind,
    pub title: String,
    pub detail: String,
    pub payload: Option<serde_json::Value>,
    pub status: String,
    pub created_at: String,
}

/// Structured event streamed while a harness turn executes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnEvent {
    Started {
        session_id: i64,
        harness_id: String,
        turn_id: String,
    },
    Delta {
        text: String,
    },
    Thinking {
        text: String,
    },
    Progress {
        stage: String,
        detail: String,
    },
    ToolCall {
        id: String,
        name: String,
        input: serde_json::Value,
    },
    ToolResult {
        id: String,
        name: String,
        output: String,
        is_error: bool,
    },
    Command {
        command: String,
        status: String,
        output: Option<String>,
    },
    Diff {
        path: String,
        diff: String,
    },
    Usage {
        usage: TokenUsage,
    },
    Steered {
        content: String,
    },
    Cancelled {
        reason: String,
    },
    Completed {
        message: Message,
        usage: Option<TokenUsage>,
    },
    Error {
        message: String,
    },
}

/// Persisted per-session generation settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SessionSettings {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_budget_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<u32>,
}

pub async fn run_harness_check() -> Result<String> {
    Ok("a2all core initialized successfully".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn message_serde_roundtrip() {
        let msg = Message {
            role: "user".into(),
            content: "hello".into(),
        };
        let json = serde_json::to_string(&msg).expect("serialization");
        let parsed: Message = serde_json::from_str(&json).expect("deserialization");
        assert_eq!(msg, parsed);
    }

    #[test]
    fn capability_serde_roundtrip() {
        let cap = HarnessCapability {
            name: "steer".into(),
            supported: true,
        };
        let json = serde_json::to_string(&cap).expect("serialization");
        let parsed: HarnessCapability = serde_json::from_str(&json).expect("deserialization");
        assert_eq!(cap, parsed);
    }

    #[test]
    fn attachment_serde_roundtrip() {
        let att = Attachment {
            name: "notes.txt".into(),
            path: Some("/tmp/notes.txt".into()),
            mime_type: Some("text/plain".into()),
            content: "hello".into(),
            size_bytes: 5,
        };
        let json = serde_json::to_string(&att).expect("serialize");
        let parsed: Attachment = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(att, parsed);
    }

    #[test]
    fn token_usage_serde_roundtrip() {
        let usage = TokenUsage {
            input_tokens: 120,
            output_tokens: 45,
            total_tokens: 165,
            model: Some("gpt-4o".into()),
        };
        let json = serde_json::to_string(&usage).expect("serialize");
        let parsed: TokenUsage = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(usage, parsed);
    }

    #[test]
    fn routing_policy_serde_roundtrip() {
        assert_eq!(RoutingPolicy::default(), RoutingPolicy::Manual);
        for (policy, expected) in [
            (RoutingPolicy::Manual, "\"manual\""),
            (RoutingPolicy::DefaultProvider, "\"default_provider\""),
            (RoutingPolicy::PriorityFallback, "\"priority_fallback\""),
        ] {
            let json = serde_json::to_string(&policy).expect("serialize");
            assert_eq!(json, expected);
            let parsed: RoutingPolicy = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(policy, parsed);
        }
    }

    #[test]
    fn turn_options_serde_roundtrip_and_defaults() {
        let empty: TurnOptions = serde_json::from_str("{}").expect("defaults");
        assert_eq!(empty, TurnOptions::default());

        let opts = TurnOptions {
            model: Some("claude-sonnet".into()),
            temperature: Some(0.5),
            max_tokens: Some(1024),
            system_prompt: Some("Be concise.".into()),
            attachments: vec![Attachment {
                name: "a.rs".into(),
                path: None,
                mime_type: Some("text/rust".into()),
                content: "fn main() {}".into(),
                size_bytes: 12,
            }],
            routing_policy: Some(RoutingPolicy::PriorityFallback),
        };
        let json = serde_json::to_string(&opts).expect("serialize");
        let parsed: TurnOptions = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(opts, parsed);
    }

    #[test]
    fn health_status_and_provider_health_roundtrip() {
        for (status, expected) in [
            (HealthStatus::Healthy, "\"healthy\""),
            (HealthStatus::Degraded, "\"degraded\""),
            (HealthStatus::Unavailable, "\"unavailable\""),
            (HealthStatus::Unconfigured, "\"unconfigured\""),
            (HealthStatus::Error, "\"error\""),
        ] {
            let json = serde_json::to_string(&status).expect("serialize");
            assert_eq!(json, expected);
            let parsed: HealthStatus = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(status, parsed);
        }

        let health = ProviderHealth {
            id: "mock".into(),
            name: "Mock".into(),
            status: HealthStatus::Healthy,
            detail: "ok".into(),
            remediation: None,
            latency_ms: Some(12),
            model: Some("mock-1".into()),
        };
        let json = serde_json::to_string(&health).expect("serialize");
        let parsed: ProviderHealth = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(health, parsed);
    }

    #[test]
    fn activity_kind_and_entry_roundtrip() {
        let kinds = [
            ActivityKind::Progress,
            ActivityKind::ToolCall,
            ActivityKind::ToolResult,
            ActivityKind::Command,
            ActivityKind::Diff,
            ActivityKind::Usage,
            ActivityKind::Steered,
            ActivityKind::Cancelled,
            ActivityKind::Error,
        ];
        for kind in kinds {
            let s = serde_json::to_string(&kind).expect("serialize");
            assert_eq!(s, format!("\"{}\"", kind.as_str()));
            let parsed: ActivityKind = serde_json::from_str(&s).expect("deserialize");
            assert_eq!(parsed, kind);
            assert_eq!(kind.as_str().parse::<ActivityKind>().expect("parse"), kind);
        }

        let entry = ActivityEntry {
            id: 42,
            session_id: Some(7),
            turn_id: "turn-1".into(),
            kind: ActivityKind::ToolCall,
            title: "Read file".into(),
            detail: "Cargo.toml".into(),
            payload: Some(json!({"path": "Cargo.toml"})),
            status: "ok".into(),
            created_at: "2026-12-30 12:00:00".into(),
        };
        let json = serde_json::to_string(&entry).expect("serialize");
        let parsed: ActivityEntry = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(entry, parsed);
    }

    #[test]
    fn turn_event_serde_roundtrip() {
        let usage = TokenUsage {
            input_tokens: 10,
            output_tokens: 20,
            total_tokens: 30,
            model: Some("m".into()),
        };
        let events = vec![
            (
                TurnEvent::Started {
                    session_id: 1,
                    harness_id: "mock".into(),
                    turn_id: "t1".into(),
                },
                "started",
            ),
            (TurnEvent::Delta { text: "hi".into() }, "delta"),
            (TurnEvent::Thinking { text: "hmm".into() }, "thinking"),
            (
                TurnEvent::Progress {
                    stage: "plan".into(),
                    detail: "working".into(),
                },
                "progress",
            ),
            (
                TurnEvent::ToolCall {
                    id: "c1".into(),
                    name: "read".into(),
                    input: json!({"path": "a"}),
                },
                "tool_call",
            ),
            (
                TurnEvent::ToolResult {
                    id: "c1".into(),
                    name: "read".into(),
                    output: "ok".into(),
                    is_error: false,
                },
                "tool_result",
            ),
            (
                TurnEvent::Command {
                    command: "cargo test".into(),
                    status: "running".into(),
                    output: Some("...".into()),
                },
                "command",
            ),
            (
                TurnEvent::Diff {
                    path: "lib.rs".into(),
                    diff: "+line".into(),
                },
                "diff",
            ),
            (
                TurnEvent::Usage {
                    usage: usage.clone(),
                },
                "usage",
            ),
            (
                TurnEvent::Steered {
                    content: "focus".into(),
                },
                "steered",
            ),
            (
                TurnEvent::Cancelled {
                    reason: "user".into(),
                },
                "cancelled",
            ),
            (
                TurnEvent::Completed {
                    message: Message {
                        role: "assistant".into(),
                        content: "done".into(),
                    },
                    usage: Some(usage),
                },
                "completed",
            ),
            (
                TurnEvent::Error {
                    message: "oops".into(),
                },
                "error",
            ),
        ];

        for (event, tag) in events {
            let value = serde_json::to_value(&event).expect("to_value");
            assert_eq!(value.get("type").and_then(|v| v.as_str()), Some(tag));
            let json = serde_json::to_string(&event).expect("serialize");
            let parsed: TurnEvent = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(event, parsed);
        }
    }

    #[test]
    fn session_settings_serde_roundtrip_and_defaults() {
        let empty: SessionSettings = serde_json::from_str("{}").expect("defaults");
        assert_eq!(empty, SessionSettings::default());

        let legacy: SessionSettings = serde_json::from_str(
            r#"{"model":"gpt-4o-mini","temperature":0.5,"max_tokens":128,"system_prompt":"hi"}"#,
        )
        .expect("legacy json");
        assert_eq!(legacy.model.as_deref(), Some("gpt-4o-mini"));
        assert_eq!(legacy.context_budget_tokens, None);
        assert_eq!(legacy.max_steps, None);

        let serialized_legacy = serde_json::to_value(&legacy).expect("to_value");
        assert!(serialized_legacy.get("context_budget_tokens").is_none());
        assert!(serialized_legacy.get("max_steps").is_none());

        let settings = SessionSettings {
            model: Some("gpt-4o-mini".into()),
            temperature: Some(0.25),
            max_tokens: Some(512),
            system_prompt: Some("Helpful".into()),
            context_budget_tokens: Some(4096),
            max_steps: Some(12),
        };
        let json = serde_json::to_string(&settings).expect("serialize");
        let parsed: SessionSettings = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(settings, parsed);
    }

    #[test]
    fn error_display() {
        let err = Error::Harness("boom".into());
        assert_eq!(err.to_string(), "Harness error: boom");
    }

    #[tokio::test]
    async fn harness_check_ok() {
        let msg = run_harness_check().await.expect("check succeeds");
        assert!(msg.contains("initialized"));
    }
}
