//! Agent Client Protocol (ACP) driver.
//!
//! ACP is a JSON-RPC 2.0 protocol (newline-delimited) between an editor
//! ("client") and an agent. This driver speaks the minimal flow needed for
//! a single turn:
//!
//! 1. `initialize` (protocol version handshake)
//! 2. `session/new` (creates a session, returns `sessionId`)
//! 3. `session/prompt` (user content) — while this is in flight the agent
//!    streams `session/update` notifications carrying
//!    `agent_message_chunk` text
//! 4. accumulate the chunks into one assistant [`Message`]
//!
//! The protocol core ([`drive_session`]) is transport-agnostic: it runs
//! over any read/write line stream, which makes it testable via a real
//! subprocess speaking ACP (e.g. a Python implementation).

use a2all_core::{
    Error, HarnessCapability, HealthStatus, Message, ProviderHealth, Result, TurnEvent,
};
use a2all_rpc::RpcError;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error as ThisError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

use crate::proc::{read_line_bounded, BoundedLine, MAX_LINE_BYTES};
use crate::{
    find_executable, format_prompt_with_attachments, wait_cancelled, Harness, RunContext,
    TurnOutput,
};

/// Errors that can occur while driving an ACP session.
#[derive(Debug, ThisError)]
pub enum AcpError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("agent returned rpc error: {0}")]
    Rpc(RpcError),
    #[error("agent stream closed mid-session")]
    Closed,
    #[error("agent timed out")]
    Timeout,
    #[error("session cancelled")]
    Cancelled,
    #[error("malformed agent message: {0}")]
    Malformed(String),
}

/// A JSON-RPC notification received from the agent (no `id`).
#[derive(Debug, Deserialize)]
pub struct AcpNotification {
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

/// Minimal JSON-RPC client over a newline-delimited read/write stream.
///
/// Reads one response (matched by request id) while buffering any
/// interleaved notifications, which is exactly the pattern ACP uses:
/// `session/prompt` responses are interleaved with `session/update`
/// notifications.
pub struct AcpClient<R, W> {
    reader: BufReader<R>,
    writer: W,
    next_id: u64,
    /// Notifications received so far, in order.
    pub notifications: Vec<AcpNotification>,
}

impl<R: AsyncRead + Unpin, W: AsyncWrite + Unpin> AcpClient<R, W> {
    pub fn new(reader: BufReader<R>, writer: W) -> Self {
        Self {
            reader,
            writer,
            next_id: 0,
            notifications: Vec::new(),
        }
    }

    /// Send a request and wait for its response, buffering notifications.
    pub async fn request(
        &mut self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, AcpError> {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let line = format!("{req}\n");
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.flush().await?;

        loop {
            let mut buf: Vec<u8> = Vec::new();
            match read_line_bounded(&mut self.reader, &mut buf, MAX_LINE_BYTES).await? {
                BoundedLine::Eof => return Err(AcpError::Closed),
                BoundedLine::TooLong => {
                    return Err(AcpError::Malformed("agent line too long".into()))
                }
                BoundedLine::Line => {}
            }
            let text = String::from_utf8_lossy(&buf);
            let line = text.trim();
            if line.is_empty() {
                continue;
            }
            let value: Value =
                serde_json::from_str(line).map_err(|e| AcpError::Malformed(e.to_string()))?;
            // A notification has a `method` and no response `result`/`error`.
            if value.get("method").is_some() {
                let notif: AcpNotification = serde_json::from_value(value.clone())
                    .map_err(|e| AcpError::Malformed(format!("bad notification: {e}")))?;
                self.notifications.push(notif);
                continue;
            }
            // A response is matched by its id.
            if value.get("id").and_then(|v| v.as_u64()) == Some(id) {
                if let Some(err) = value.get("error") {
                    let rpc_err: RpcError = serde_json::from_value(err.clone())
                        .map_err(|e| AcpError::Malformed(format!("bad error object: {e}")))?;
                    return Err(AcpError::Rpc(rpc_err));
                }
                return Ok(value.get("result").cloned().unwrap_or(Value::Null));
            }
            // A response to a different (outstanding) id: ignore.
        }
    }
    /// Send a request and wait for its response, invoking `on_notification`
    /// live for every interleaved notification and honoring `cancel`.
    pub async fn request_stream<F>(
        &mut self,
        method: &str,
        params: Value,
        cancel: &mut watch::Receiver<bool>,
        mut on_notification: F,
    ) -> std::result::Result<Value, AcpError>
    where
        F: FnMut(&AcpNotification),
    {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let line = format!("{req}\n");
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.flush().await?;

        loop {
            let mut buf: Vec<u8> = Vec::new();
            let read_res = tokio::select! {
                biased;
                _ = wait_cancelled(cancel) => {
                    return Err(AcpError::Cancelled);
                }
                res = read_line_bounded(&mut self.reader, &mut buf, MAX_LINE_BYTES) => res,
            };
            match read_res? {
                BoundedLine::Eof => return Err(AcpError::Closed),
                BoundedLine::TooLong => {
                    return Err(AcpError::Malformed("agent line too long".into()))
                }
                BoundedLine::Line => {}
            }
            let text = String::from_utf8_lossy(&buf);
            let line = text.trim();
            if line.is_empty() {
                continue;
            }
            let value: Value =
                serde_json::from_str(line).map_err(|e| AcpError::Malformed(e.to_string()))?;
            if value.get("method").is_some() {
                let notif: AcpNotification = serde_json::from_value(value.clone())
                    .map_err(|e| AcpError::Malformed(format!("bad notification: {e}")))?;
                on_notification(&notif);
                self.notifications.push(notif);
                continue;
            }
            if value.get("id").and_then(|v| v.as_u64()) == Some(id) {
                if let Some(err) = value.get("error") {
                    let rpc_err: RpcError = serde_json::from_value(err.clone())
                        .map_err(|e| AcpError::Malformed(format!("bad error object: {e}")))?;
                    return Err(AcpError::Rpc(rpc_err));
                }
                return Ok(value.get("result").cloned().unwrap_or(Value::Null));
            }
        }
    }

    /// Send a best-effort `session/cancel` JSON-RPC notification.
    pub async fn send_cancel(&mut self, session_id: &str) {
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": session_id },
        });
        let line = format!("{notif}\n");
        let _ = self.writer.write_all(line.as_bytes()).await;
        let _ = self.writer.flush().await;
    }
}

/// Convert an ACP `session/update` notification `params` object into [`TurnEvent`]s.
pub fn parse_acp_update(params: &Value) -> Vec<TurnEvent> {
    let mut events = Vec::new();
    let Some(update) = params.get("update") else {
        return events;
    };
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    match kind {
        "agent_message_chunk" => {
            for text in extract_acp_text(update.get("content")) {
                if !text.is_empty() {
                    events.push(TurnEvent::Delta { text });
                }
            }
        }
        "agent_thought_chunk" => {
            for text in extract_acp_text(update.get("content")) {
                if !text.is_empty() {
                    events.push(TurnEvent::Thinking { text });
                }
            }
        }
        "tool_call" => {
            let id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let name = update
                .get("title")
                .or_else(|| update.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let input = update
                .get("rawInput")
                .or_else(|| update.get("input"))
                .cloned()
                .unwrap_or_else(|| json!({}));
            events.push(TurnEvent::ToolCall {
                id,
                name: name.clone(),
                input: input.clone(),
            });
            if update.get("kind").and_then(Value::as_str) == Some("execute") {
                let command = input
                    .get("command")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or(name);
                let status = update
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("running")
                    .to_string();
                events.push(TurnEvent::Command {
                    command,
                    status,
                    output: None,
                });
            }
            push_acp_diff_blocks(update.get("content"), &mut events);
        }
        "tool_call_update" => {
            let id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let name = update
                .get("title")
                .or_else(|| update.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let status = update
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("updated");
            let is_error = matches!(status, "failed" | "error");
            let output = extract_acp_tool_output(update);
            push_acp_diff_blocks(update.get("content"), &mut events);
            if update.get("kind").and_then(Value::as_str) == Some("execute") {
                let command = update
                    .pointer("/rawInput/command")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| name.clone());
                events.push(TurnEvent::Command {
                    command,
                    status: status.to_string(),
                    output: (!output.is_empty()).then(|| output.clone()),
                });
            }
            if !output.is_empty() || matches!(status, "completed" | "failed" | "error") {
                events.push(TurnEvent::ToolResult {
                    id,
                    name,
                    output,
                    is_error,
                });
            } else {
                events.push(TurnEvent::Progress {
                    stage: "tool".into(),
                    detail: format!("{name}: {status}"),
                });
            }
        }
        "plan" => {
            let detail = match update.get("entries").and_then(Value::as_array) {
                Some(entries) if !entries.is_empty() => {
                    let active = entries
                        .iter()
                        .find(|e| e.get("status").and_then(Value::as_str) == Some("in_progress"))
                        .or_else(|| entries.first())
                        .and_then(|e| e.get("content").and_then(Value::as_str))
                        .unwrap_or("Updating plan");
                    format!("{active} ({} step(s))", entries.len())
                }
                _ => "Plan updated".into(),
            };
            events.push(TurnEvent::Progress {
                stage: "plan".into(),
                detail,
            });
        }
        _ => {}
    }
    events
}

fn extract_acp_text(content: Option<&Value>) -> Vec<String> {
    match content {
        Some(Value::Object(obj)) => obj
            .get("text")
            .and_then(Value::as_str)
            .map(|s| vec![s.to_string()])
            .unwrap_or_default(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .and_then(Value::as_str)
                    .or_else(|| item.pointer("/content/text").and_then(Value::as_str))
                    .map(str::to_string)
            })
            .collect(),
        Some(Value::String(s)) => vec![s.clone()],
        _ => Vec::new(),
    }
}

fn extract_acp_tool_output(update: &Value) -> String {
    if let Some(raw) = update.get("rawOutput") {
        if let Some(s) = raw.as_str() {
            return s.to_string();
        }
        if !raw.is_null() {
            return raw.to_string();
        }
    }
    let texts = extract_acp_text(update.get("content"));
    texts.join("\n")
}

fn push_acp_diff_blocks(content: Option<&Value>, events: &mut Vec<TurnEvent>) {
    let Some(items) = content.and_then(Value::as_array) else {
        return;
    };
    for item in items {
        if item.get("type").and_then(Value::as_str) != Some("diff") {
            continue;
        }
        let path = item
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let diff = if let Some(d) = item.get("diff").and_then(Value::as_str) {
            d.to_string()
        } else {
            let old = item.get("oldText").and_then(Value::as_str).unwrap_or("");
            let new = item.get("newText").and_then(Value::as_str).unwrap_or("");
            let mut buf = format!(
                "@@ -1,{} +1,{} @@\n",
                if old.is_empty() {
                    0
                } else {
                    old.lines().count()
                },
                if new.is_empty() {
                    0
                } else {
                    new.lines().count()
                }
            );
            for line in old.lines() {
                buf.push('-');
                buf.push_str(line);
                buf.push('\n');
            }
            for line in new.lines() {
                buf.push('+');
                buf.push_str(line);
                buf.push('\n');
            }
            buf
        };
        if !diff.is_empty() {
            events.push(TurnEvent::Diff { path, diff });
        }
    }
}

/// Drive a single ACP turn over any read/write line transport.
///
/// This is the transport-agnostic core: initialize, open a session, prompt,
/// and accumulate `agent_message_chunk` text from `session/update`
/// notifications.
pub async fn drive_session<R, W>(
    reader: BufReader<R>,
    writer: W,
    prompt: &str,
    cwd: Option<&std::path::Path>,
) -> std::result::Result<Message, AcpError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let out = drive_session_stream(reader, writer, prompt, cwd, &tx, cancel_rx).await?;
    Ok(out.message)
}

/// Drive a single ACP turn while emitting [`TurnEvent`]s live and honoring `cancel`.
pub async fn drive_session_stream<R, W>(
    reader: BufReader<R>,
    writer: W,
    prompt: &str,
    cwd: Option<&std::path::Path>,
    events: &mpsc::UnboundedSender<TurnEvent>,
    mut cancel: watch::Receiver<bool>,
) -> std::result::Result<TurnOutput, AcpError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut client = AcpClient::new(reader, writer);

    // 1. Handshake.
    match client
        .request_stream(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {}
            }),
            &mut cancel,
            |_| {},
        )
        .await
    {
        Ok(_) => {}
        Err(AcpError::Cancelled) => {
            let _ = events.send(TurnEvent::Cancelled {
                reason: "cancelled by user".into(),
            });
            return Ok(TurnOutput {
                message: Message {
                    role: "assistant".into(),
                    content: String::new(),
                },
                usage: None,
                cancelled: true,
            });
        }
        Err(e) => return Err(e),
    }

    // 2. Open a session.
    let new = match client
        .request_stream(
            "session/new",
            json!({
                "cwd": cwd.map(|p| p.to_string_lossy()),
                "mcpServers": []
            }),
            &mut cancel,
            |_| {},
        )
        .await
    {
        Ok(v) => v,
        Err(AcpError::Cancelled) => {
            let _ = events.send(TurnEvent::Cancelled {
                reason: "cancelled by user".into(),
            });
            return Ok(TurnOutput {
                message: Message {
                    role: "assistant".into(),
                    content: String::new(),
                },
                usage: None,
                cancelled: true,
            });
        }
        Err(e) => return Err(e),
    };
    let session_id = new
        .get("sessionId")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| AcpError::Malformed("session/new returned no sessionId".into()))?;

    let _ = events.send(TurnEvent::Progress {
        stage: "session".into(),
        detail: format!("ACP session {session_id} started"),
    });

    // 3. Prompt while streaming session/update notifications live.
    let mut accumulated = String::new();
    let prompt_res = client
        .request_stream(
            "session/prompt",
            json!({
                "sessionId": session_id,
                "content": [{ "type": "text", "text": prompt }]
            }),
            &mut cancel,
            |notif| {
                if notif.method != "session/update" {
                    return;
                }
                let Some(params) = &notif.params else {
                    return;
                };
                for ev in parse_acp_update(params) {
                    if let TurnEvent::Delta { ref text } = ev {
                        accumulated.push_str(text);
                    }
                    let _ = events.send(ev);
                }
            },
        )
        .await;

    match prompt_res {
        Ok(_) => {}
        Err(AcpError::Cancelled) => {
            client.send_cancel(&session_id).await;
            let _ = events.send(TurnEvent::Cancelled {
                reason: "cancelled by user".into(),
            });
            return Ok(TurnOutput {
                message: Message {
                    role: "assistant".into(),
                    content: accumulated,
                },
                usage: None,
                cancelled: true,
            });
        }
        Err(e) => return Err(e),
    }

    if accumulated.trim().is_empty() {
        return Err(AcpError::Malformed(
            "no agent_message_chunk content in session".into(),
        ));
    }

    Ok(TurnOutput {
        message: Message {
            role: "assistant".into(),
            content: accumulated,
        },
        usage: None,
        cancelled: false,
    })
}

/// Configuration for an ACP agent subprocess.
#[derive(Debug, Clone)]
pub struct AcpConfig {
    /// Agent executable (e.g. an ACP agent binary, or an interpreter).
    pub command: String,
    /// Arguments to the command.
    pub args: Vec<String>,
    /// Working directory for the agent.
    pub cwd: Option<PathBuf>,
    /// Optional environment variable overrides.
    pub env: Vec<(String, String)>,
    /// Optional wall-clock timeout for the whole session.
    pub timeout: Option<Duration>,
}

impl Default for AcpConfig {
    fn default() -> Self {
        Self {
            command: "acp-agent".into(),
            args: Vec::new(),
            cwd: None,
            env: Vec::new(),
            timeout: None,
        }
    }
}

/// A harness that drives an ACP agent over its process stdio.
pub struct AcpDriver {
    id: String,
    config: AcpConfig,
    sandbox: Option<crate::sandbox::SandboxConfig>,
}

impl AcpDriver {
    pub fn new(id: impl Into<String>, config: AcpConfig) -> Self {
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

    pub fn config(&self) -> &AcpConfig {
        &self.config
    }
}

#[async_trait]
impl Harness for AcpDriver {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "acp"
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
        let mut cmd = tokio::process::Command::new(&self.config.command);
        cmd.args(&self.config.args);
        if let Some(cwd) = &self.config.cwd {
            cmd.current_dir(cwd);
        }
        for (k, v) in &self.config.env {
            cmd.env(k, v);
        }
        cmd.stdin(std::process::Stdio::piped());
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::null());
        cmd.kill_on_drop(true);
        crate::proc::configure_group(&mut cmd);
        crate::sandbox::apply_sandbox(
            &mut cmd,
            self.sandbox.as_ref(),
            self.config.cwd.as_deref(),
            &self.config.command,
            &self.config.env,
        );

        let mut child = cmd
            .spawn()
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.command)))?;
        let mut guard = crate::proc::GroupGuard::new(&child);

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::Harness("failed to take child stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Harness("failed to take child stdout".into()))?;

        let reader = BufReader::new(stdout);
        let session = drive_session(reader, stdin, &prompt.content, self.config.cwd.as_deref());
        let result = match self.config.timeout {
            Some(d) => match tokio::time::timeout(d, session).await {
                Ok(r) => r,
                Err(_) => Err(AcpError::Timeout),
            },
            None => session.await,
        };

        // Always reap the child so we don't leave zombies.
        crate::proc::kill_and_reap(&mut guard, &mut child).await;

        result.map_err(|e| Error::Harness(format!("acp session failed: {e}")))
    }

    async fn run_stream(&self, ctx: RunContext) -> Result<TurnOutput> {
        let prompt_text =
            format_prompt_with_attachments(&ctx.prompt.content, &ctx.options.attachments);
        let mut cmd = tokio::process::Command::new(&self.config.command);
        cmd.args(&self.config.args);
        if let Some(cwd) = &self.config.cwd {
            cmd.current_dir(cwd);
        }
        for (k, v) in &self.config.env {
            cmd.env(k, v);
        }
        cmd.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        crate::proc::configure_group(&mut cmd);
        crate::sandbox::apply_sandbox(
            &mut cmd,
            self.sandbox.as_ref(),
            self.config.cwd.as_deref(),
            &self.config.command,
            &self.config.env,
        );

        let mut child = cmd
            .spawn()
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.command)))?;
        let mut guard = crate::proc::GroupGuard::new(&child);

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::Harness("failed to take child stdin".into()))?;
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

        let reader = BufReader::new(stdout);
        let session = drive_session_stream(
            reader,
            stdin,
            &prompt_text,
            self.config.cwd.as_deref(),
            &ctx.events,
            ctx.cancel,
        );
        let result = match self.config.timeout {
            Some(d) => match tokio::time::timeout(d, session).await {
                Ok(r) => r,
                Err(_) => Err(AcpError::Timeout),
            },
            None => session.await,
        };

        // Give the agent a brief chance to observe `session/cancel` before killing.
        if matches!(&result, Ok(out) if out.cancelled) {
            let _ = tokio::time::timeout(Duration::from_millis(150), child.wait()).await;
        }
        crate::proc::kill_and_reap(&mut guard, &mut child).await;
        let stderr = stderr_task.await.unwrap_or_default();

        match result {
            Ok(out) => {
                if !out.cancelled {
                    let _ = ctx.events.send(TurnEvent::Completed {
                        message: out.message.clone(),
                        usage: out.usage.clone(),
                    });
                }
                Ok(out)
            }
            Err(e) => {
                let stderr_trimmed = stderr.trim();
                if stderr_trimmed.is_empty() {
                    Err(Error::Harness(format!("acp session failed: {e}")))
                } else {
                    Err(Error::Harness(format!(
                        "acp session failed: {e} ({stderr_trimmed})"
                    )))
                }
            }
        }
    }

    async fn health(&self) -> ProviderHealth {
        match find_executable(&self.config.command) {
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
                detail: format!("Executable '{}' not found", self.config.command),
                remediation: Some(
                    "Install an ACP-compatible agent binary or set the command in Harnesses."
                        .into(),
                ),
                latency_ms: None,
                model: self.default_model(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn acp_driver_capabilities_are_honest() {
        let driver = AcpDriver::new("acp", AcpConfig::default());
        let caps = driver.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "run" && c.supported));
        assert!(caps.iter().any(|c| c.name == "stream" && c.supported));
        assert!(caps.iter().any(|c| c.name == "cancel" && c.supported));
        assert!(caps.iter().any(|c| c.name == "tools" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }

    #[tokio::test]
    async fn acp_driver_missing_command_fails_cleanly() {
        let config = AcpConfig {
            command: "a2all-definitely-missing-binary".into(),
            ..AcpConfig::default()
        };
        let driver = AcpDriver::new("acp", config);
        let health = driver.health().await;
        assert_eq!(health.status, HealthStatus::Unavailable);
        assert!(health
            .remediation
            .as_deref()
            .unwrap_or("")
            .contains("ACP-compatible"));

        let out = driver
            .run(Message {
                role: "user".into(),
                content: "x".into(),
            })
            .await
            .expect_err("missing command must error");
        assert!(matches!(out, Error::Harness(_)));
    }

    /// A real end-to-end check through a spawned process that speaks a
    /// minimal ACP dialect, proving the stdio adapter works.
    const PY_MOCK_AGENT: &str = r#"
import json, sys, os, threading, time

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

cancel_file = os.environ.get("A2ALL_CANCEL_MARKER")
cancelled = threading.Event()

def handle_prompt(rid, text):
    send({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "py-1",
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": {"type": "text", "text": "thinking..."},
            },
        },
    })
    send({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "py-1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-1",
                "title": "Run tests",
                "kind": "execute",
                "rawInput": {"command": "echo hi"},
                "content": [{"type": "diff", "path": "a.rs", "oldText": "x", "newText": "y"}],
            },
        },
    })
    send({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "py-1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc-1",
                "title": "Run tests",
                "kind": "execute",
                "status": "completed",
                "rawOutput": "hi",
            },
        },
    })
    for chunk in ("acp says: ", text):
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "py-1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": chunk},
                },
            },
        })
        if text == "WAIT":
            cancelled.wait(timeout=5.0)
            return
    send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "py-1"}})
    elif method == "session/prompt":
        text = ""
        for block in req["params"].get("content", []):
            if block.get("type") == "text":
                text = block.get("text", "")
        if text == "WAIT":
            t = threading.Thread(target=handle_prompt, args=(rid, text), daemon=True)
            t.start()
        else:
            handle_prompt(rid, text)
    elif method == "session/cancel":
        if cancel_file:
            with open(cancel_file, "w") as f:
                f.write(req.get("params", {}).get("sessionId", ""))
        cancelled.set()
        break
    else:
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "error": {"code": -32601, "message": "method not found"},
        })
"#;

    #[tokio::test]
    async fn acp_driver_process_adapter() {
        let py = std::env::var("A2ALL_TEST_PYTHON").unwrap_or_else(|_| "python3".into());
        if std::process::Command::new(&py)
            .arg("--version")
            .output()
            .is_err()
        {
            eprintln!("SKIP: {py} not available");
            return;
        }
        let dir = std::env::temp_dir().join(format!("a2all-acp-mock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmp dir");
        let script_path = dir.join("mock_acp_agent.py");
        std::fs::write(&script_path, PY_MOCK_AGENT).expect("write script");

        let config = AcpConfig {
            command: py,
            args: vec![script_path.to_string_lossy().into()],
            ..AcpConfig::default()
        };
        let driver = AcpDriver::new("py-mock", config);
        let msg = driver
            .run(Message {
                role: "user".into(),
                content: "ping".into(),
            })
            .await
            .expect("run via process adapter");
        assert_eq!(msg.content, "acp says: ping");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_driver_streams_tools_and_sends_session_cancel() {
        let py = std::env::var("A2ALL_TEST_PYTHON").unwrap_or_else(|_| "python3".into());
        if std::process::Command::new(&py)
            .arg("--version")
            .output()
            .is_err()
        {
            eprintln!("SKIP: {py} not available");
            return;
        }
        let dir =
            std::env::temp_dir().join(format!("a2all-acp-stream-mock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmp dir");
        let script_path = dir.join("mock_acp_agent.py");
        let cancel_marker = dir.join("cancelled.txt");
        std::fs::write(&script_path, PY_MOCK_AGENT).expect("write script");

        let driver = AcpDriver::new(
            "py-stream",
            AcpConfig {
                command: py.clone(),
                args: vec!["-u".into(), script_path.to_string_lossy().into()],
                ..AcpConfig::default()
            },
        );
        assert_eq!(driver.health().await.status, HealthStatus::Healthy);

        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let out = driver
            .run_stream(RunContext {
                turn_id: "t1".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "hello".into(),
                },
                history: Vec::new(),
                options: a2all_core::TurnOptions::default(),
                events: tx,
                cancel: cancel_rx,
            })
            .await
            .expect("stream run");
        assert!(!out.cancelled);
        assert_eq!(out.message.content, "acp says: hello");
        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Thinking { text } if text == "thinking...")));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::ToolCall { id, .. } if id == "tc-1")));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Command { command, .. } if command == "echo hi")));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Diff { path, .. } if path == "a.rs")));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::ToolResult { id, output, .. } if id == "tc-1" && output == "hi")));

        // Cancellation sends session/cancel notification to the agent.
        let cancel_driver = AcpDriver::new(
            "py-cancel",
            AcpConfig {
                command: py,
                args: vec!["-u".into(), script_path.to_string_lossy().into()],
                env: vec![(
                    "A2ALL_CANCEL_MARKER".into(),
                    cancel_marker.to_string_lossy().into(),
                )],
                ..AcpConfig::default()
            },
        );
        let (tx2, mut rx2) = mpsc::unbounded_channel();
        let (cancel_tx2, cancel_rx2) = watch::channel(false);
        let handle = tokio::spawn(async move {
            cancel_driver
                .run_stream(RunContext {
                    turn_id: "t2".into(),
                    session_id: 1,
                    prompt: Message {
                        role: "user".into(),
                        content: "WAIT".into(),
                    },
                    history: Vec::new(),
                    options: a2all_core::TurnOptions::default(),
                    events: tx2,
                    cancel: cancel_rx2,
                })
                .await
        });
        while let Some(ev) = rx2.recv().await {
            if matches!(ev, TurnEvent::Delta { .. }) {
                let _ = cancel_tx2.send(true);
                break;
            }
        }
        let cancelled_out = handle.await.expect("join").expect("ok");
        assert!(cancelled_out.cancelled);
        assert_eq!(
            std::fs::read_to_string(&cancel_marker)
                .unwrap_or_default()
                .trim(),
            "py-1"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
