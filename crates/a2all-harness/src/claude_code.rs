//! Claude Code driver: shells out to the `claude` CLI and parses its
//! `stream-json` NDJSON output into a single assistant [`Message`].

use a2all_core::{Error, HarnessCapability, Message, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::path::PathBuf;

use crate::Harness;

/// Configuration for a Claude Code driver instance.
#[derive(Debug, Clone)]
pub struct ClaudeCodeConfig {
    /// Path to the `claude` binary.
    pub binary: String,
    /// Working directory the agent runs in.
    pub cwd: Option<PathBuf>,
    /// Optional model override passed via `--model`.
    pub model: Option<String>,
    /// Extra CLI arguments appended after the output-format flags.
    pub extra_args: Vec<String>,
}

impl ClaudeCodeConfig {
    /// Default config: `claude` on PATH, no cwd/model, no extra args.
    pub fn new() -> Self {
        Self {
            binary: "claude".into(),
            cwd: None,
            model: None,
            extra_args: Vec::new(),
        }
    }
}

impl Default for ClaudeCodeConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// A harness that drives the Claude Code CLI as a subprocess.
pub struct ClaudeCodeDriver {
    id: String,
    config: ClaudeCodeConfig,
}

impl ClaudeCodeDriver {
    pub fn new(id: impl Into<String>, config: ClaudeCodeConfig) -> Self {
        Self {
            id: id.into(),
            config,
        }
    }

    pub fn config(&self) -> &ClaudeCodeConfig {
        &self.config
    }

    /// Build the full argv for a prompt.
    fn build_args(&self, prompt: &str) -> Vec<String> {
        let mut args = vec!["-p".to_string(), prompt.to_string()];
        args.extend(["--output-format".to_string(), "stream-json".to_string()]);
        if let Some(model) = &self.config.model {
            args.extend(["--model".to_string(), model.clone()]);
        }
        args.extend(self.config.extra_args.clone());
        args
    }
}

#[async_trait]
impl Harness for ClaudeCodeDriver {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "claude-code"
    }

    async fn capabilities(&self) -> Result<Vec<HarnessCapability>> {
        Ok(vec![
            HarnessCapability {
                name: "run".into(),
                supported: true,
            },
            HarnessCapability {
                name: "steer".into(),
                supported: false,
            },
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        let args = self.build_args(&prompt.content);
        let mut cmd = tokio::process::Command::new(&self.config.binary);
        cmd.args(&args);
        if let Some(cwd) = &self.config.cwd {
            cmd.current_dir(cwd);
        }
        let output = cmd
            .output()
            .await
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.binary)))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Harness(format!(
                "{} failed: {stderr}",
                self.config.binary
            )));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        parse_stream_json(&stdout)
    }
}

/// Parse Claude Code `stream-json` NDJSON into the final assistant message.
///
/// Prefers the `result` event's `.result` field; falls back to accumulating
/// text blocks from `assistant` events. Returns an error if no assistant
/// content is present.
pub fn parse_stream_json(raw: &str) -> Result<Message> {
    let events: Vec<Value> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();

    let mut result_text: Option<String> = None;
    let mut accumulated = String::new();
    for event in &events {
        match event.get("type").and_then(|t| t.as_str()) {
            Some("result") => {
                if let Some(r) = event.get("result").and_then(|v| v.as_str()) {
                    result_text = Some(r.to_string());
                }
            }
            Some("assistant") => {
                if let Some(blocks) = event
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(|c| c.as_array())
                {
                    for block in blocks {
                        if let Some(text) = block.get("text").and_then(|t| t.as_str()) {
                            accumulated.push_str(text);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let content = match result_text.or(Some(accumulated).filter(|s| !s.is_empty())) {
        Some(c) if !c.trim().is_empty() => c,
        _ => {
            return Err(Error::Harness(
                "no assistant content in stream-json output".into(),
            ))
        }
    };

    Ok(Message {
        role: "assistant".into(),
        content,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_prefers_result_event() {
        let raw = concat!(
            "{\"type\":\"system\",\"subtype\":\"init\"}\n",
            "{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"partial \"}]}}\n",
            "{\"type\":\"result\",\"result\":\"final answer\"}"
        );
        let msg = parse_stream_json(raw).expect("parse");
        assert_eq!(msg.content, "final answer");
        assert_eq!(msg.role, "assistant");
    }

    #[test]
    fn parse_falls_back_to_assistant_blocks() {
        let raw = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"hello "},{"type":"text","text":"world"}]}}"#;
        let msg = parse_stream_json(raw).expect("parse");
        assert_eq!(msg.content, "hello world");
    }

    #[test]
    fn parse_errors_on_empty_output() {
        let raw = "{\"type\":\"system\",\"subtype\":\"init\"}\n";
        let err = parse_stream_json(raw).expect_err("should fail");
        assert!(matches!(err, Error::Harness(_)));
    }

    #[test]
    fn parse_skips_non_json_lines() {
        let raw = concat!("garbage line\n", "{\"type\":\"result\",\"result\":\"ok\"}");
        let msg = parse_stream_json(raw).expect("parse");
        assert_eq!(msg.content, "ok");
    }

    #[test]
    fn build_args_includes_prompt_and_format() {
        let driver = ClaudeCodeDriver::new("cc", ClaudeCodeConfig::default());
        let args = driver.build_args("do the thing");
        assert_eq!(
            args,
            ["-p", "do the thing", "--output-format", "stream-json"]
        );
    }

    #[test]
    fn build_args_with_model_and_extra() {
        let config = ClaudeCodeConfig {
            model: Some("opus".into()),
            extra_args: vec!["--allowedTools".into()],
            ..ClaudeCodeConfig::default()
        };
        let driver = ClaudeCodeDriver::new("cc", config);
        let args = driver.build_args("go");
        assert!(args.windows(2).any(|w| w == ["--model", "opus"]));
        assert!(args.contains(&"--allowedTools".to_string()));
    }

    #[tokio::test]
    async fn driver_capabilities_are_honest() {
        let driver = ClaudeCodeDriver::new("cc", ClaudeCodeConfig::default());
        let caps = driver.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "run" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }

    #[tokio::test]
    async fn driver_missing_binary_fails_cleanly() {
        let config = ClaudeCodeConfig {
            binary: "a2all-definitely-missing-binary".into(),
            ..ClaudeCodeConfig::default()
        };
        let driver = ClaudeCodeDriver::new("cc", config);
        let out = driver
            .run(Message {
                role: "user".into(),
                content: "x".into(),
            })
            .await
            .expect_err("missing binary must error");
        assert!(matches!(out, Error::Harness(_)));
    }
}
