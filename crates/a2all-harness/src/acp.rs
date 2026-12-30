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

use a2all_core::{Error, HarnessCapability, Message, Result};
use a2all_rpc::RpcError;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error as ThisError;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

use crate::Harness;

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
            let mut buf = String::new();
            let n = self.reader.read_line(&mut buf).await?;
            if n == 0 {
                return Err(AcpError::Closed);
            }
            let line = buf.trim();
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
    let mut client = AcpClient::new(reader, writer);

    // 1. Handshake.
    client
        .request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {}
            }),
        )
        .await?;

    // 2. Open a session.
    let new = client
        .request(
            "session/new",
            json!({
                "cwd": cwd.map(|p| p.to_string_lossy()),
                "mcpServers": []
            }),
        )
        .await?;
    let session_id = new
        .get("sessionId")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| AcpError::Malformed("session/new returned no sessionId".into()))?;

    // 3. Prompt.
    client
        .request(
            "session/prompt",
            json!({
                "sessionId": session_id,
                "content": [{ "type": "text", "text": prompt }]
            }),
        )
        .await?;

    // 4. Accumulate assistant text from session/update chunks.
    let mut text = String::new();
    for notif in &client.notifications {
        if notif.method != "session/update" {
            continue;
        }
        let params = match &notif.params {
            Some(p) => p,
            None => continue,
        };
        let update = match params.get("update") {
            Some(u) => u,
            None => continue,
        };
        if update.get("sessionUpdate").and_then(|v| v.as_str()) != Some("agent_message_chunk") {
            continue;
        }
        if let Some(t) = update
            .get("content")
            .and_then(|c| c.get("text"))
            .and_then(|t| t.as_str())
        {
            text.push_str(t);
        }
    }

    if text.trim().is_empty() {
        return Err(AcpError::Malformed(
            "no agent_message_chunk content in session".into(),
        ));
    }
    Ok(Message {
        role: "assistant".into(),
        content: text,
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
}

impl AcpDriver {
    pub fn new(id: impl Into<String>, config: AcpConfig) -> Self {
        Self {
            id: id.into(),
            config,
        }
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
                name: "steer".into(),
                supported: false,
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

        let mut child = cmd
            .spawn()
            .map_err(|e| Error::Harness(format!("spawn {}: {e}", self.config.command)))?;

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
        let _ = child.kill().await;
        let _ = child.wait().await;

        result.map_err(|e| Error::Harness(format!("acp session failed: {e}")))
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
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }

    #[tokio::test]
    async fn acp_driver_missing_command_fails_cleanly() {
        let config = AcpConfig {
            command: "a2all-definitely-missing-binary".into(),
            ..AcpConfig::default()
        };
        let driver = AcpDriver::new("acp", config);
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
import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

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
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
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
        let _ = std::fs::remove_file(&script_path);
    }
}
