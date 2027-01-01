use a2all_core::{
    Attachment, Error, HealthStatus, Message, ProviderHealth, Result, TokenUsage, TurnEvent,
    TurnOptions,
};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex};

pub mod acp;
pub mod claude_code;
pub mod openai_compatible;
pub(crate) mod proc;
pub mod sandbox;

pub use acp::{drive_session, drive_session_stream, AcpConfig, AcpDriver};
pub use claude_code::{parse_stream_event, parse_stream_json, ClaudeCodeConfig, ClaudeCodeDriver};
pub use openai_compatible::{build_messages, OpenAiCompatibleConfig, OpenAiCompatibleDriver};
pub use sandbox::{landlock_supported, ResourceLimits, SandboxConfig};

/// Context passed to [`Harness::run_stream`] for a single turn.
#[derive(Debug, Clone)]
pub struct RunContext {
    pub turn_id: String,
    pub session_id: i64,
    pub prompt: Message,
    pub history: Vec<Message>,
    pub options: TurnOptions,
    pub events: mpsc::UnboundedSender<TurnEvent>,
    pub cancel: watch::Receiver<bool>,
}

/// Result returned when a streaming turn completes or is cancelled.
#[derive(Debug, Clone)]
pub struct TurnOutput {
    pub message: Message,
    pub usage: Option<TokenUsage>,
    pub cancelled: bool,
}

/// Append attachment metadata and contents to a prompt.
/// Returns `prompt` unchanged when `attachments` is empty.
pub fn format_prompt_with_attachments(prompt: &str, attachments: &[Attachment]) -> String {
    if attachments.is_empty() {
        return prompt.to_string();
    }
    let mut out = String::from(prompt);
    out.push_str("\n\n---\nAttachments:\n");
    for att in attachments {
        out.push_str("\n### ");
        out.push_str(&att.name);
        if let Some(path) = att.path.as_deref().filter(|p| !p.is_empty()) {
            out.push_str(" (");
            out.push_str(path);
            out.push(')');
        }
        out.push('\n');
        if let Some(mime) = att.mime_type.as_deref().filter(|m| !m.is_empty()) {
            out.push_str("MIME: ");
            out.push_str(mime);
            out.push('\n');
        }
        if att.content.starts_with("data:image/") {
            out.push_str(&format!("[image attachment, {} bytes]\n", att.size_bytes));
        } else {
            let fence = backtick_fence_for(&att.content);
            out.push_str(&fence);
            out.push('\n');
            out.push_str(&att.content);
            if !att.content.ends_with('\n') {
                out.push('\n');
            }
            out.push_str(&fence);
            out.push('\n');
        }
    }
    out
}

fn backtick_fence_for(content: &str) -> String {
    let mut max_run = 0usize;
    let mut cur = 0usize;
    for ch in content.chars() {
        if ch == '`' {
            cur += 1;
            max_run = max_run.max(cur);
        } else {
            cur = 0;
        }
    }
    "`".repeat(max_run.max(2) + 1)
}

/// Resolve an executable either by explicit path or by searching `PATH`.
pub fn find_executable(cmd: &str) -> Option<PathBuf> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = Path::new(trimmed);
    if candidate.components().count() > 1 || candidate.is_absolute() {
        return is_executable_file(candidate).then(|| candidate.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(trimmed);
        if is_executable_file(&full) {
            return Some(full);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Wait until the cancellation watch channel becomes `true`.
/// Parks forever if the sender is dropped before signalling cancellation.
pub(crate) async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Split text into word-sized chunks while preserving all whitespace exactly.
fn split_word_chunks(text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut seen_non_ws = false;
    for ch in text.chars() {
        if ch.is_whitespace() && seen_non_ws {
            current.push(ch);
            chunks.push(std::mem::take(&mut current));
            seen_non_ws = false;
        } else {
            if !ch.is_whitespace() {
                seen_non_ws = true;
            }
            current.push(ch);
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn estimate_usage(input: &str, output: &str, model: Option<String>) -> TokenUsage {
    let input_tokens = input.split_whitespace().count() as u64;
    let output_tokens = output.split_whitespace().count() as u64;
    TokenUsage {
        input_tokens,
        output_tokens,
        total_tokens: input_tokens + output_tokens,
        model,
    }
}

fn emit_mock_tool_demo(events: &mpsc::UnboundedSender<TurnEvent>) {
    let _ = events.send(TurnEvent::ToolCall {
        id: "demo-tool-1".into(),
        name: "read_file".into(),
        input: json!({ "path": "Cargo.toml" }),
    });
    let _ = events.send(TurnEvent::ToolResult {
        id: "demo-tool-1".into(),
        name: "read_file".into(),
        output: "[workspace]\nresolver = \"2\"".into(),
        is_error: false,
    });
    let _ = events.send(TurnEvent::Command {
        command: "cargo test -p a2all-harness".into(),
        status: "completed".into(),
        output: Some("test result: ok.".into()),
    });
    let _ = events.send(TurnEvent::Diff {
        path: "src/lib.rs".into(),
        diff: "@@ -1,2 +1,3 @@\n fn main() {}\n+// demo change\n".into(),
    });
}

/// The universal Harness abstraction: one trait over all agent drivers.
#[async_trait::async_trait]
pub trait Harness: Send + Sync {
    fn id(&self) -> &str;
    fn name(&self) -> &str;
    /// Declare capabilities honestly; missing ones are false, never faked.
    async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>>;
    /// Run one turn.
    async fn run(&self, prompt: Message) -> Result<Message>;
    /// Run one turn while streaming structured [`TurnEvent`]s and honoring cancellation.
    async fn run_stream(&self, ctx: RunContext) -> Result<TurnOutput> {
        let _ = ctx.events.send(TurnEvent::Progress {
            stage: "running".into(),
            detail: format!("Running turn on {}", self.name()),
        });
        let message = self.run(ctx.prompt).await?;
        if !message.content.is_empty() {
            let _ = ctx.events.send(TurnEvent::Delta {
                text: message.content.clone(),
            });
        }
        let _ = ctx.events.send(TurnEvent::Completed {
            message: message.clone(),
            usage: None,
        });
        Ok(TurnOutput {
            message,
            usage: None,
            cancelled: false,
        })
    }
    /// Optional turn cancellation signal; drivers that manage live turns may override.
    async fn cancel(&self, _turn_id: &str) -> Result<()> {
        Ok(())
    }
    /// Optional steering; returns an error if unsupported (never emulated).
    async fn steer(&self, prompt: Message) -> Result<()> {
        let _ = prompt;
        Err(Error::Harness(format!(
            "steering not supported by {}",
            self.id()
        )))
    }
    /// Honest health probe for this harness instance.
    async fn health(&self) -> ProviderHealth {
        ProviderHealth {
            id: self.id().to_string(),
            name: self.name().to_string(),
            status: HealthStatus::Healthy,
            detail: "Ready".into(),
            remediation: None,
            latency_ms: None,
            model: self.default_model(),
        }
    }
    /// Default model configured on this harness, if any.
    fn default_model(&self) -> Option<String> {
        None
    }
    /// Optionally query available model identifiers from the backend.
    async fn fetch_models(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

/// Deterministic in-memory harness used by tests and offline mode.
pub struct MockHarness {
    pub id: String,
    pub last_prompt: std::sync::Mutex<Option<Message>>,
}

impl MockHarness {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            last_prompt: std::sync::Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl Harness for MockHarness {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "mock"
    }

    async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>> {
        Ok(vec![
            a2all_core::HarnessCapability {
                name: "run".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "stream".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "cancel".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "tools".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "steer".into(),
                supported: false,
            },
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        *self.last_prompt.lock().unwrap() = Some(prompt.clone());
        Ok(Message {
            role: "assistant".into(),
            content: format!("[{} echo] {}", self.id, prompt.content),
        })
    }

    async fn run_stream(&self, mut ctx: RunContext) -> Result<TurnOutput> {
        *self.last_prompt.lock().unwrap() = Some(ctx.prompt.clone());
        let _ = ctx.events.send(TurnEvent::Progress {
            stage: "starting".into(),
            detail: format!("Running mock turn on {}", self.id),
        });

        let prompt_text =
            format_prompt_with_attachments(&ctx.prompt.content, &ctx.options.attachments);
        if ctx.prompt.content.contains("/tools") || ctx.prompt.content.contains("/demo") {
            emit_mock_tool_demo(&ctx.events);
        }

        let full_response = format!("[{} echo] {}", self.id, prompt_text);
        let chunks = split_word_chunks(&full_response);
        let mut accumulated = String::new();

        for chunk in chunks {
            if *ctx.cancel.borrow() {
                let _ = ctx.events.send(TurnEvent::Cancelled {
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
            tokio::select! {
                biased;
                _ = wait_cancelled(&mut ctx.cancel) => {
                    let _ = ctx.events.send(TurnEvent::Cancelled {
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
                _ = tokio::time::sleep(Duration::from_millis(8)) => {}
            }
            accumulated.push_str(&chunk);
            let _ = ctx.events.send(TurnEvent::Delta { text: chunk });
        }

        let model = ctx.options.model.clone().or_else(|| Some("mock".into()));
        let usage = estimate_usage(&prompt_text, &accumulated, model);
        let _ = ctx.events.send(TurnEvent::Usage {
            usage: usage.clone(),
        });
        let message = Message {
            role: "assistant".into(),
            content: accumulated,
        };
        let _ = ctx.events.send(TurnEvent::Completed {
            message: message.clone(),
            usage: Some(usage.clone()),
        });
        Ok(TurnOutput {
            message,
            usage: Some(usage),
            cancelled: false,
        })
    }
}

/// Deterministic in-memory harness that genuinely supports mid-turn steering.
pub struct SteerableMockHarness {
    pub id: String,
    pub chunk_delay: Duration,
    pub last_prompt: std::sync::Mutex<Option<Message>>,
    pub steered: std::sync::Mutex<Vec<Message>>,
    active_steer: Mutex<Option<mpsc::UnboundedSender<Message>>>,
}

impl SteerableMockHarness {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            chunk_delay: Duration::from_millis(15),
            last_prompt: std::sync::Mutex::new(None),
            steered: std::sync::Mutex::new(Vec::new()),
            active_steer: Mutex::new(None),
        }
    }

    pub fn with_chunk_delay(mut self, chunk_delay: Duration) -> Self {
        self.chunk_delay = chunk_delay;
        self
    }
}

#[async_trait::async_trait]
impl Harness for SteerableMockHarness {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "steerable-mock"
    }

    async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>> {
        Ok(vec![
            a2all_core::HarnessCapability {
                name: "run".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "stream".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "cancel".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "steer".into(),
                supported: true,
            },
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        *self.last_prompt.lock().unwrap() = Some(prompt.clone());
        Ok(Message {
            role: "assistant".into(),
            content: format!("[{} echo] {}", self.id, prompt.content),
        })
    }

    async fn run_stream(&self, mut ctx: RunContext) -> Result<TurnOutput> {
        *self.last_prompt.lock().unwrap() = Some(ctx.prompt.clone());
        let (steer_tx, mut steer_rx) = mpsc::unbounded_channel::<Message>();
        {
            let mut active = self.active_steer.lock().await;
            *active = Some(steer_tx);
        }

        let _ = ctx.events.send(TurnEvent::Progress {
            stage: "starting".into(),
            detail: format!("Running steerable mock turn on {}", self.id),
        });

        let prompt_text =
            format_prompt_with_attachments(&ctx.prompt.content, &ctx.options.attachments);
        let mut queue: std::collections::VecDeque<String> =
            split_word_chunks(&format!("[{} echo] {}", self.id, prompt_text))
                .into_iter()
                .collect();
        let mut accumulated = String::new();
        let mut cancelled = false;

        while let Some(chunk) = queue.pop_front() {
            let sleep = tokio::time::sleep(self.chunk_delay);
            tokio::pin!(sleep);

            loop {
                tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut ctx.cancel) => {
                        cancelled = true;
                        break;
                    }
                    maybe_steer = steer_rx.recv() => {
                        if let Some(msg) = maybe_steer {
                            let _ = ctx.events.send(TurnEvent::Steered {
                                content: msg.content.clone(),
                            });
                            let extra = format!(" [steered: {}]", msg.content);
                            queue.extend(split_word_chunks(&extra));
                        }
                    }
                    _ = &mut sleep => {
                        break;
                    }
                }
            }

            if cancelled {
                break;
            }
            accumulated.push_str(&chunk);
            let _ = ctx.events.send(TurnEvent::Delta { text: chunk });

            while let Ok(msg) = steer_rx.try_recv() {
                let _ = ctx.events.send(TurnEvent::Steered {
                    content: msg.content.clone(),
                });
                let extra = format!(" [steered: {}]", msg.content);
                queue.extend(split_word_chunks(&extra));
            }
        }

        // Drain any steer that arrived just as the last chunk completed.
        if !cancelled {
            while let Ok(msg) = steer_rx.try_recv() {
                let _ = ctx.events.send(TurnEvent::Steered {
                    content: msg.content.clone(),
                });
                let extra = format!(" [steered: {}]", msg.content);
                for chunk in split_word_chunks(&extra) {
                    accumulated.push_str(&chunk);
                    let _ = ctx.events.send(TurnEvent::Delta { text: chunk });
                }
            }
        }

        {
            let mut active = self.active_steer.lock().await;
            *active = None;
        }

        if cancelled {
            let _ = ctx.events.send(TurnEvent::Cancelled {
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

        let model = ctx
            .options
            .model
            .clone()
            .or_else(|| Some("steerable-mock".into()));
        let usage = estimate_usage(&prompt_text, &accumulated, model);
        let _ = ctx.events.send(TurnEvent::Usage {
            usage: usage.clone(),
        });
        let message = Message {
            role: "assistant".into(),
            content: accumulated,
        };
        let _ = ctx.events.send(TurnEvent::Completed {
            message: message.clone(),
            usage: Some(usage.clone()),
        });
        Ok(TurnOutput {
            message,
            usage: Some(usage),
            cancelled: false,
        })
    }

    async fn steer(&self, prompt: Message) -> Result<()> {
        self.steered.lock().unwrap().push(prompt.clone());
        let mut active = self.active_steer.lock().await;
        match active.as_ref() {
            Some(tx) => {
                if tx.send(prompt).is_err() {
                    *active = None;
                    return Err(Error::Harness("active turn has already ended".into()));
                }
                Ok(())
            }
            None => Err(Error::Harness("no active turn to steer".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_harness_runs_and_records_prompt() {
        let h = MockHarness::new("mock-1");
        let out = h
            .run(Message {
                role: "user".into(),
                content: "ping".into(),
            })
            .await
            .expect("run succeeds");
        assert_eq!(out.content, "[mock-1 echo] ping");
        let last = h.last_prompt.lock().unwrap().take();
        assert_eq!(last.unwrap().content, "ping");
    }

    #[tokio::test]
    async fn mock_harness_steering() {
        let h = MockHarness::new("mock-2");
        let res = h
            .steer(Message {
                role: "user".into(),
                content: "stop".into(),
            })
            .await;
        assert!(res.is_err(), "steer must fail when capability is false");
    }

    #[tokio::test]
    async fn capabilities_are_honest() {
        let h = MockHarness::new("mock-3");
        let caps = h.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "run" && c.supported));
        assert!(caps.iter().any(|c| c.name == "stream" && c.supported));
        assert!(caps.iter().any(|c| c.name == "cancel" && c.supported));
        assert!(caps.iter().any(|c| c.name == "tools" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }

    #[test]
    fn format_prompt_with_attachments_preserves_plain_and_appends_files() {
        assert_eq!(format_prompt_with_attachments("hello", &[]), "hello");
        let formatted = format_prompt_with_attachments(
            "review",
            &[Attachment {
                name: "demo.md".into(),
                path: Some("docs/demo.md".into()),
                mime_type: Some("text/markdown".into()),
                content: "```rust\nfn main() {}\n```".into(),
                size_bytes: 23,
            }],
        );
        assert!(formatted.contains("### demo.md (docs/demo.md)"));
        assert!(formatted.contains("````"));
        assert!(formatted.contains("fn main() {}"));
    }

    #[tokio::test]
    async fn mock_harness_run_stream_emits_deltas_and_tools() {
        let h = MockHarness::new("mock-s");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let out = h
            .run_stream(RunContext {
                turn_id: "t1".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "/tools show me".into(),
                },
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx,
                cancel: cancel_rx,
            })
            .await
            .expect("stream");
        assert!(!out.cancelled);
        assert_eq!(out.message.content, "[mock-s echo] /tools show me");
        assert!(out.usage.is_some());

        let mut events = Vec::new();
        let mut deltas = String::new();
        while let Ok(ev) = rx.try_recv() {
            if let TurnEvent::Delta { ref text } = ev {
                deltas.push_str(text);
            }
            events.push(ev);
        }
        assert_eq!(deltas, out.message.content);
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::ToolCall { .. })));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::ToolResult { .. })));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Command { .. })));
        assert!(events.iter().any(|e| matches!(e, TurnEvent::Diff { .. })));
        assert!(events.iter().any(|e| matches!(e, TurnEvent::Usage { .. })));
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Completed { .. })));
    }

    #[tokio::test]
    async fn mock_harness_run_stream_honors_cancel() {
        let h = MockHarness::new("mock-c");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            h.run_stream(RunContext {
                turn_id: "tc".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "one two three four five six seven eight".into(),
                },
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx,
                cancel: cancel_rx,
            })
            .await
        });
        while let Some(ev) = rx.recv().await {
            if matches!(ev, TurnEvent::Delta { .. }) {
                let _ = cancel_tx.send(true);
                break;
            }
        }
        let out = handle.await.expect("join").expect("ok");
        assert!(out.cancelled);
        let mut saw_cancel = false;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, TurnEvent::Cancelled { .. }) {
                saw_cancel = true;
            }
        }
        assert!(saw_cancel);
    }

    #[tokio::test]
    async fn steerable_mock_incorporates_mid_turn_steer() {
        let h = std::sync::Arc::new(
            SteerableMockHarness::new("steer-1").with_chunk_delay(Duration::from_millis(20)),
        );
        let caps = h.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "steer" && c.supported));

        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let h_task = h.clone();
        let handle = tokio::spawn(async move {
            h_task
                .run_stream(RunContext {
                    turn_id: "ts".into(),
                    session_id: 1,
                    prompt: Message {
                        role: "user".into(),
                        content: "alpha beta gamma delta".into(),
                    },
                    history: Vec::new(),
                    options: TurnOptions::default(),
                    events: tx,
                    cancel: cancel_rx,
                })
                .await
        });

        while let Some(ev) = rx.recv().await {
            if matches!(ev, TurnEvent::Delta { .. }) {
                h.steer(Message {
                    role: "user".into(),
                    content: "focus on rust".into(),
                })
                .await
                .expect("mid-turn steer");
                break;
            }
        }
        let out = handle.await.expect("join").expect("ok");
        assert!(!out.cancelled);
        assert!(out.message.content.contains("[steered: focus on rust]"));
        assert_eq!(h.steered.lock().unwrap().len(), 1);
        let mut saw_steered = false;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, TurnEvent::Steered { content } if content == "focus on rust") {
                saw_steered = true;
            }
        }
        assert!(saw_steered);
    }
}
