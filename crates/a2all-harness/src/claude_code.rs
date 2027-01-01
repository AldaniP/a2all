//! Claude Code driver: shells out to the `claude` CLI and parses its
//! `stream-json` NDJSON output into a single assistant [`Message`].

use a2all_core::{
    Error, HarnessCapability, HealthStatus, Message, ProviderHealth, Result, TokenUsage, TurnEvent,
    TurnOptions,
};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, BufReader};

use crate::{
    find_executable, format_prompt_with_attachments, wait_cancelled, Harness, RunContext,
    TurnOutput,
};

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
    sandbox: Option<crate::sandbox::SandboxConfig>,
}

impl ClaudeCodeDriver {
    pub fn new(id: impl Into<String>, config: ClaudeCodeConfig) -> Self {
        Self {
            id: id.into(),
            config,
            sandbox: None,
        }
    }

    /// Explicitly configure sandboxing (overrides `A2ALL_SANDBOX`).
    pub fn with_sandbox(mut self, sandbox: crate::sandbox::SandboxConfig) -> Self {
        self.sandbox = Some(sandbox);
        self
    }

    pub fn sandbox(&self) -> Option<&crate::sandbox::SandboxConfig> {
        self.sandbox.as_ref()
    }

    pub fn config(&self) -> &ClaudeCodeConfig {
        &self.config
    }

    /// Build the full argv for a prompt.
    fn build_args(&self, prompt: &str) -> Vec<String> {
        self.build_args_with_options(prompt, &TurnOptions::default())
    }

    /// Build the full argv for a prompt incorporating per-turn options.
    pub fn build_args_with_options(&self, prompt: &str, options: &TurnOptions) -> Vec<String> {
        let mut args = vec![
            "-p".to_string(),
            prompt.to_string(),
            "--output-format".to_string(),
            "stream-json".to_string(),
            "--verbose".to_string(),
        ];
        if let Some(model) = options
            .model
            .as_deref()
            .or(self.config.model.as_deref())
            .filter(|m| !m.trim().is_empty())
        {
            args.extend(["--model".to_string(), model.to_string()]);
        }
        if let Some(system_prompt) = options
            .system_prompt
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            args.extend([
                "--append-system-prompt".to_string(),
                system_prompt.to_string(),
            ]);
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
                name: "stream".into(),
                supported: true,
            },
            HarnessCapability {
                name: "cancel".into(),
                supported: true,
            },
            HarnessCapability {
                name: "tools".into(),
                supported: true,
            },
            HarnessCapability {
                name: "model_controls".into(),
                supported: true,
            },
            HarnessCapability {
                name: "steer".into(),
                supported: false,
            },
            HarnessCapability {
                name: "sandbox".into(),
                supported: crate::sandbox::sandbox_effective(self.sandbox.as_ref()),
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
        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        crate::proc::configure_group(&mut cmd);
        crate::sandbox::apply_sandbox(
            &mut cmd,
            self.sandbox.as_ref(),
            self.config.cwd.as_deref(),
            &self.config.binary,
            &[],
        );
        let child = cmd
            .spawn()
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.binary)))?;
        // Kills the whole process group if this future is dropped.
        let mut guard = crate::proc::GroupGuard::new(&child);
        let output = child
            .wait_with_output()
            .await
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.binary)))?;
        guard.disarm();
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

    async fn run_stream(&self, mut ctx: RunContext) -> Result<TurnOutput> {
        let prompt_text =
            format_prompt_with_attachments(&ctx.prompt.content, &ctx.options.attachments);
        let args = self.build_args_with_options(&prompt_text, &ctx.options);

        let mut cmd = tokio::process::Command::new(&self.config.binary);
        cmd.args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        crate::proc::configure_group(&mut cmd);
        if let Some(cwd) = &self.config.cwd {
            cmd.current_dir(cwd);
        }
        crate::sandbox::apply_sandbox(
            &mut cmd,
            self.sandbox.as_ref(),
            self.config.cwd.as_deref(),
            &self.config.binary,
            &[],
        );

        let mut child = cmd
            .spawn()
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.binary)))?;
        // Kills the whole process group on drop/cancel/timeout.
        let mut guard = crate::proc::GroupGuard::new(&child);

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Harness("failed to take child stdout".into()))?;
        let stderr_pipe = child.stderr.take();
        let stderr_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(mut s) = stderr_pipe {
                let _ = s.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });

        let mut reader = BufReader::new(stdout);
        let mut line_buf: Vec<u8> = Vec::new();
        let mut saw_stream_delta = false;
        let mut saw_stream_thinking = false;
        let mut streamed_text = String::new();
        let mut assistant_text = String::new();
        let mut result_text: Option<String> = None;
        let mut last_usage: Option<TokenUsage> = None;

        let deadline = turn_timeout().map(|d| tokio::time::Instant::now() + d);

        loop {
            let read_res = tokio::select! {
                biased;
                _ = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    crate::proc::kill_and_reap(&mut guard, &mut child).await;
                    stderr_task.abort();
                    return Err(Error::Harness(format!(
                        "{} turn timed out (A2ALL_TURN_TIMEOUT_SECS)",
                        self.config.binary
                    )));
                }
                _ = wait_cancelled(&mut ctx.cancel) => {
                    crate::proc::kill_and_reap(&mut guard, &mut child).await;
                    stderr_task.abort();
                    let _ = ctx.events.send(TurnEvent::Cancelled {
                        reason: "cancelled by user".into(),
                    });
                    let partial = if !streamed_text.is_empty() {
                        streamed_text
                    } else {
                        assistant_text
                    };
                    return Ok(TurnOutput {
                        message: Message {
                            role: "assistant".into(),
                            content: partial,
                        },
                        usage: last_usage,
                        cancelled: true,
                    });
                }
                res = crate::proc::read_line_bounded(&mut reader, &mut line_buf, crate::proc::MAX_LINE_BYTES) => res,
            };

            let outcome = match read_res {
                Ok(o) => o,
                Err(e) => {
                    crate::proc::kill_and_reap(&mut guard, &mut child).await;
                    stderr_task.abort();
                    return Err(Error::Harness(format!(
                        "read {} stdout: {e}",
                        self.config.binary
                    )));
                }
            };
            match outcome {
                crate::proc::BoundedLine::Eof => break,
                // Oversized line: skipped without buffering it.
                crate::proc::BoundedLine::TooLong => continue,
                crate::proc::BoundedLine::Line => {}
            }
            let line = String::from_utf8_lossy(&line_buf);
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            let inner = if value.get("type").and_then(Value::as_str) == Some("stream_event") {
                value.get("event").unwrap_or(&value)
            } else {
                &value
            };
            let event_type = inner.get("type").and_then(Value::as_str).unwrap_or("");
            if event_type == "result" {
                if let Some(r) = inner.get("result").and_then(Value::as_str) {
                    result_text = Some(r.to_string());
                }
            }

            let parsed_events = parse_stream_value(&value);
            for ev in parsed_events {
                match (&ev, event_type) {
                    (TurnEvent::Delta { text }, "content_block_delta") => {
                        saw_stream_delta = true;
                        streamed_text.push_str(text);
                        let _ = ctx.events.send(ev);
                    }
                    (TurnEvent::Delta { text }, "assistant") => {
                        assistant_text.push_str(text);
                        if !saw_stream_delta {
                            let _ = ctx.events.send(ev);
                        }
                    }
                    (TurnEvent::Thinking { .. }, "content_block_delta") => {
                        saw_stream_thinking = true;
                        let _ = ctx.events.send(ev);
                    }
                    (TurnEvent::Thinking { .. }, "assistant") => {
                        if !saw_stream_thinking {
                            let _ = ctx.events.send(ev);
                        }
                    }
                    (TurnEvent::Usage { usage }, _) => {
                        last_usage = Some(usage.clone());
                        let _ = ctx.events.send(ev);
                    }
                    _ => {
                        let _ = ctx.events.send(ev);
                    }
                }
            }
        }

        let status = child
            .wait()
            .await
            .map_err(|e| Error::Harness(format!("wait {}: {e}", self.config.binary)))?;
        guard.disarm();
        let stderr = stderr_task.await.unwrap_or_default();

        if !status.success() {
            let detail = stderr.trim();
            let suffix = if detail.is_empty() {
                status.to_string()
            } else {
                format!("{status}: {detail}")
            };
            return Err(Error::Harness(format!(
                "{} failed ({suffix})",
                self.config.binary
            )));
        }

        let final_content = result_text
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| (!streamed_text.trim().is_empty()).then_some(streamed_text.clone()))
            .or_else(|| (!assistant_text.trim().is_empty()).then_some(assistant_text.clone()))
            .ok_or_else(|| Error::Harness("no assistant content in stream-json output".into()))?;

        if streamed_text.is_empty() && assistant_text.is_empty() {
            let _ = ctx.events.send(TurnEvent::Delta {
                text: final_content.clone(),
            });
        }

        let message = Message {
            role: "assistant".into(),
            content: final_content,
        };
        let _ = ctx.events.send(TurnEvent::Completed {
            message: message.clone(),
            usage: last_usage.clone(),
        });
        Ok(TurnOutput {
            message,
            usage: last_usage,
            cancelled: false,
        })
    }

    async fn health(&self) -> ProviderHealth {
        match find_executable(&self.config.binary) {
            Some(path) => ProviderHealth {
                id: self.id.clone(),
                name: self.name().into(),
                status: HealthStatus::Healthy,
                detail: format!("Found executable at {}", path.display()),
                remediation: None,
                latency_ms: None,
                model: self.default_model(),
            },
            None => ProviderHealth {
                id: self.id.clone(),
                name: self.name().into(),
                status: HealthStatus::Unavailable,
                detail: format!("Executable '{}' not found", self.config.binary),
                remediation: Some(
                    "Install Claude Code CLI (`npm i -g @anthropic-ai/claude-code`) or configure binary path in Harnesses."
                        .into(),
                ),
                latency_ms: None,
                model: self.default_model(),
            },
        }
    }

    fn default_model(&self) -> Option<String> {
        self.config.model.clone()
    }
}

/// Parse one NDJSON line from Claude Code `stream-json` into structured [`TurnEvent`]s.
pub fn parse_stream_event(line: &str) -> Vec<TurnEvent> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
        return Vec::new();
    };
    parse_stream_value(&value)
}

fn parse_stream_value(value: &Value) -> Vec<TurnEvent> {
    let mut out = Vec::new();
    match value.get("type").and_then(Value::as_str) {
        Some("stream_event") => {
            if let Some(inner) = value.get("event") {
                return parse_stream_value(inner);
            }
        }
        Some("content_block_delta") => {
            if let Some(delta) = value.get("delta") {
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        if let Some(text) = delta
                            .get("text")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            out.push(TurnEvent::Delta {
                                text: text.to_string(),
                            });
                        }
                    }
                    Some("thinking_delta") => {
                        let text = delta
                            .get("thinking")
                            .or_else(|| delta.get("text"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        if let Some(text) = text {
                            out.push(TurnEvent::Thinking {
                                text: text.to_string(),
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
        Some("assistant") => {
            if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                for block in blocks {
                    match block.get("type").and_then(Value::as_str) {
                        Some("thinking") => {
                            if let Some(text) = block
                                .get("thinking")
                                .or_else(|| block.get("text"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                out.push(TurnEvent::Thinking {
                                    text: text.to_string(),
                                });
                            }
                        }
                        Some("tool_use") => {
                            let id = block
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_string();
                            let input = block.get("input").cloned().unwrap_or_else(|| json!({}));
                            out.push(TurnEvent::ToolCall {
                                id,
                                name: name.clone(),
                                input: input.clone(),
                            });
                            if matches!(name.as_str(), "Bash" | "bash" | "shell" | "Shell") {
                                if let Some(command) = input.get("command").and_then(Value::as_str)
                                {
                                    out.push(TurnEvent::Command {
                                        command: command.to_string(),
                                        status: "running".into(),
                                        output: None,
                                    });
                                }
                            } else if matches!(name.as_str(), "Edit" | "Write" | "MultiEdit") {
                                if let Some((path, diff)) = build_tool_diff(&name, &input) {
                                    out.push(TurnEvent::Diff { path, diff });
                                }
                            }
                        }
                        Some("text") | None => {
                            if let Some(text) = block
                                .get("text")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                out.push(TurnEvent::Delta {
                                    text: text.to_string(),
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        Some("user") => {
            if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                for block in blocks {
                    if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                        continue;
                    }
                    let id = block
                        .get("tool_use_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let name = block
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string();
                    let is_error = block
                        .get("is_error")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let output = extract_tool_result_output(block.get("content"));
                    out.push(TurnEvent::ToolResult {
                        id,
                        name,
                        output,
                        is_error,
                    });
                }
            }
        }
        Some("system") => {
            let stage = value
                .get("subtype")
                .and_then(Value::as_str)
                .unwrap_or("system")
                .to_string();
            let detail = if stage == "init" {
                match (
                    value.get("model").and_then(Value::as_str),
                    value.get("cwd").and_then(Value::as_str),
                ) {
                    (Some(m), Some(cwd)) => format!("Initialized ({m}) in {cwd}"),
                    (Some(m), None) => format!("Initialized ({m})"),
                    (None, Some(cwd)) => format!("Initialized in {cwd}"),
                    (None, None) => "Session initialized".into(),
                }
            } else {
                value
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| stage.clone())
            };
            out.push(TurnEvent::Progress { stage, detail });
        }
        Some("result") => {
            if let Some(usage_val) = value.get("usage").filter(|v| v.is_object()) {
                let raw_input = usage_val
                    .get("input_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let cache_read = usage_val
                    .get("cache_read_input_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let cache_create = usage_val
                    .get("cache_creation_input_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let input_tokens = raw_input + cache_read + cache_create;
                let output_tokens = usage_val
                    .get("output_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let model = value
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| {
                        value
                            .get("modelUsage")
                            .and_then(Value::as_object)
                            .and_then(|m| m.keys().next().cloned())
                    });
                out.push(TurnEvent::Usage {
                    usage: TokenUsage {
                        input_tokens,
                        output_tokens,
                        total_tokens: input_tokens + output_tokens,
                        model,
                    },
                });
            }
        }
        _ => {}
    }
    out
}

fn extract_tool_result_output(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| item.as_str().map(str::to_string))
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

fn build_tool_diff(tool_name: &str, input: &Value) -> Option<(String, String)> {
    let path = input
        .get("file_path")
        .or_else(|| input.get("path"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut diff = String::new();
    match tool_name {
        "Edit" => {
            let old = input
                .get("old_string")
                .and_then(Value::as_str)
                .unwrap_or("");
            let new = input
                .get("new_string")
                .and_then(Value::as_str)
                .unwrap_or("");
            append_unified_hunk(&mut diff, old, new);
        }
        "Write" => {
            let content = input.get("content").and_then(Value::as_str).unwrap_or("");
            let added = if content.is_empty() {
                0
            } else {
                content.lines().count()
            };
            diff.push_str(&format!("@@ -0,0 +1,{added} @@\n"));
            for line in content.lines() {
                diff.push('+');
                diff.push_str(line);
                diff.push('\n');
            }
        }
        "MultiEdit" => {
            let edits = input.get("edits").and_then(Value::as_array)?;
            for edit in edits {
                let old = edit.get("old_string").and_then(Value::as_str).unwrap_or("");
                let new = edit.get("new_string").and_then(Value::as_str).unwrap_or("");
                append_unified_hunk(&mut diff, old, new);
            }
        }
        _ => return None,
    }
    if diff.is_empty() {
        None
    } else {
        Some((path, diff))
    }
}

fn append_unified_hunk(out: &mut String, old: &str, new: &str) {
    let old_count = if old.is_empty() {
        0
    } else {
        old.lines().count()
    };
    let new_count = if new.is_empty() {
        0
    } else {
        new.lines().count()
    };
    out.push_str(&format!("@@ -1,{old_count} +1,{new_count} @@\n"));
    for line in old.lines() {
        out.push('-');
        out.push_str(line);
        out.push('\n');
    }
    for line in new.lines() {
        out.push('+');
        out.push_str(line);
        out.push('\n');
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

/// Wall-clock limit for one streamed turn. `A2ALL_TURN_TIMEOUT_SECS` overrides
/// the 30 minute default; `0` disables the limit.
fn turn_timeout() -> Option<std::time::Duration> {
    let secs = std::env::var("A2ALL_TURN_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(1800);
    (secs > 0).then(|| std::time::Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_timeout_defaults_and_disable() {
        std::env::remove_var("A2ALL_TURN_TIMEOUT_SECS");
        assert_eq!(turn_timeout(), Some(std::time::Duration::from_secs(1800)));
        std::env::set_var("A2ALL_TURN_TIMEOUT_SECS", "0");
        assert_eq!(turn_timeout(), None);
        std::env::remove_var("A2ALL_TURN_TIMEOUT_SECS");
    }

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
            [
                "-p",
                "do the thing",
                "--output-format",
                "stream-json",
                "--verbose"
            ]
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
        assert!(args.contains(&"--verbose".to_string()));
        assert!(args.contains(&"--allowedTools".to_string()));
    }

    #[test]
    fn build_args_with_options_overrides_model_and_system_prompt() {
        let config = ClaudeCodeConfig {
            model: Some("sonnet".into()),
            ..ClaudeCodeConfig::default()
        };
        let driver = ClaudeCodeDriver::new("cc", config);
        let opts = TurnOptions {
            model: Some("opus-4".into()),
            system_prompt: Some("Be concise.".into()),
            ..TurnOptions::default()
        };
        let args = driver.build_args_with_options("hi", &opts);
        assert!(args.windows(2).any(|w| w == ["--model", "opus-4"]));
        assert!(args
            .windows(2)
            .any(|w| w == ["--append-system-prompt", "Be concise."]));
    }

    #[test]
    fn parse_stream_event_covers_all_event_types() {
        let delta = parse_stream_event(
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"hi "}}}"#,
        );
        assert_eq!(delta, vec![TurnEvent::Delta { text: "hi ".into() }]);

        let thinking = parse_stream_event(
            r#"{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"hmm"}}"#,
        );
        assert_eq!(thinking, vec![TurnEvent::Thinking { text: "hmm".into() }]);

        let cmd_events = parse_stream_event(
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"ls -la"}}]}}"#,
        );
        assert!(cmd_events.iter().any(
            |e| matches!(e, TurnEvent::ToolCall { id, name, .. } if id == "t1" && name == "Bash")
        ));
        assert!(cmd_events
            .iter()
            .any(|e| matches!(e, TurnEvent::Command { command, .. } if command == "ls -la")));

        let diff_events = parse_stream_event(
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t2","name":"Edit","input":{"file_path":"src/main.rs","old_string":"old","new_string":"new"}}]}}"#,
        );
        assert!(diff_events.iter().any(|e| matches!(
            e,
            TurnEvent::Diff { path, diff }
                if path == "src/main.rs" && diff.contains("-old") && diff.contains("+new")
        )));

        let result_events = parse_stream_event(
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t1","content":[{"type":"text","text":"Cargo.toml"}],"is_error":false}]}}"#,
        );
        assert_eq!(
            result_events,
            vec![TurnEvent::ToolResult {
                id: "t1".into(),
                name: "tool".into(),
                output: "Cargo.toml".into(),
                is_error: false,
            }]
        );

        let sys = parse_stream_event(r#"{"type":"system","subtype":"init","model":"claude"}"#);
        assert!(matches!(sys.as_slice(), [TurnEvent::Progress { stage, .. }] if stage == "init"));

        let usage = parse_stream_event(
            r#"{"type":"result","result":"done","usage":{"input_tokens":10,"cache_read_input_tokens":5,"output_tokens":20}}"#,
        );
        assert_eq!(
            usage,
            vec![TurnEvent::Usage {
                usage: TokenUsage {
                    input_tokens: 15,
                    output_tokens: 20,
                    total_tokens: 35,
                    model: None,
                }
            }]
        );
    }

    #[tokio::test]
    async fn driver_capabilities_are_honest() {
        let driver = ClaudeCodeDriver::new("cc", ClaudeCodeConfig::default());
        let caps = driver.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "run" && c.supported));
        assert!(caps.iter().any(|c| c.name == "stream" && c.supported));
        assert!(caps.iter().any(|c| c.name == "cancel" && c.supported));
        assert!(caps.iter().any(|c| c.name == "tools" && c.supported));
        assert!(caps
            .iter()
            .any(|c| c.name == "model_controls" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }

    #[tokio::test]
    async fn driver_missing_binary_fails_cleanly_and_health_is_honest() {
        let config = ClaudeCodeConfig {
            binary: "a2all-definitely-missing-binary".into(),
            ..ClaudeCodeConfig::default()
        };
        let driver = ClaudeCodeDriver::new("cc", config);
        let health = driver.health().await;
        assert_eq!(health.status, HealthStatus::Unavailable);
        assert!(health
            .remediation
            .as_deref()
            .unwrap_or("")
            .contains("claude-code"));

        let out = driver
            .run(Message {
                role: "user".into(),
                content: "x".into(),
            })
            .await
            .expect_err("missing binary must error");
        assert!(matches!(out, Error::Harness(_)));
    }

    #[tokio::test]
    async fn driver_streams_without_duplicating_and_honors_cancel() {
        let py = std::env::var("A2ALL_TEST_PYTHON").unwrap_or_else(|_| "python3".into());
        if std::process::Command::new(&py)
            .arg("--version")
            .output()
            .is_err()
        {
            eprintln!("SKIP: {py} not available");
            return;
        }
        let dir = std::env::temp_dir().join(format!("a2all-cc-mock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmp dir");
        let script = dir.join("mock_claude.py");
        let body = r#"
import json, sys, time
args = sys.argv[1:]
assert "--verbose" in args, f"missing --verbose in {args}"
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
mode = "slow" if "SLOW" in args else "normal"
emit({"type": "system", "subtype": "init", "model": "mock-claude"})
emit({"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "hello "}}})
if mode == "slow":
    time.sleep(5)
emit({"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "world"}}})
emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "hello world"}]}})
emit({"type": "result", "result": "hello world", "usage": {"input_tokens": 4, "output_tokens": 2}})
"#;
        std::fs::write(&script, body).expect("write script");

        let wrapper = dir.join("mock_claude.sh");
        std::fs::write(
            &wrapper,
            format!(
                "#!/usr/bin/env sh\nexec \"{py}\" -u \"{}\" \"$@\"\n",
                script.display()
            ),
        )
        .expect("write wrapper");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&wrapper).expect("meta").permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&wrapper, perms).expect("chmod");
        }

        let driver = ClaudeCodeDriver::new(
            "cc-mock",
            ClaudeCodeConfig {
                binary: wrapper.to_string_lossy().into(),
                ..ClaudeCodeConfig::default()
            },
        );
        assert_eq!(driver.health().await.status, HealthStatus::Healthy);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let out = driver
            .run_stream(RunContext {
                turn_id: "t1".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx,
                cancel: cancel_rx,
            })
            .await
            .expect("stream run");
        assert!(!out.cancelled);
        assert_eq!(out.message.content, "hello world");
        assert_eq!(out.usage.as_ref().map(|u| u.total_tokens), Some(6));

        let mut deltas = String::new();
        while let Ok(ev) = rx.try_recv() {
            if let TurnEvent::Delta { text } = ev {
                deltas.push_str(&text);
            }
        }
        assert_eq!(deltas, "hello world");

        // Mid-stream cancellation test
        let (tx2, mut rx2) = tokio::sync::mpsc::unbounded_channel();
        let (cancel_tx2, cancel_rx2) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(async move {
            driver
                .run_stream(RunContext {
                    turn_id: "t2".into(),
                    session_id: 1,
                    prompt: Message {
                        role: "user".into(),
                        content: "SLOW".into(),
                    },
                    history: Vec::new(),
                    options: TurnOptions::default(),
                    events: tx2,
                    cancel: cancel_rx2,
                })
                .await
        });
        // Wait for the first delta before cancelling.
        let mut got_delta = false;
        while let Some(ev) = rx2.recv().await {
            if matches!(ev, TurnEvent::Delta { .. }) {
                got_delta = true;
                let _ = cancel_tx2.send(true);
                break;
            }
        }
        assert!(got_delta);
        let cancelled_out = handle.await.expect("join").expect("ok");
        assert!(cancelled_out.cancelled);
        let mut saw_cancelled_ev = false;
        while let Ok(ev) = rx2.try_recv() {
            if matches!(ev, TurnEvent::Cancelled { .. }) {
                saw_cancelled_ev = true;
            }
        }
        assert!(saw_cancelled_ev);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
