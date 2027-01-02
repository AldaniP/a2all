//! OpenAI-compatible HTTP harness for gateways such as FreeLLMAPI.

use crate::{format_prompt_with_attachments, wait_cancelled, Harness, RunContext, TurnOutput};
use a2all_core::{
    Attachment, Error, HarnessCapability, HealthStatus, Message, ProviderHealth, Result,
    TokenUsage, TurnEvent, TurnOptions,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const HEALTH_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SSE_LINE_BYTES: usize = 8 * 1024 * 1024;
const CA_BUNDLE_ENV_VARS: &[&str] = &["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"];

fn build_http_client() -> reqwest::Client {
    let mut builder = reqwest::Client::builder();
    for var in CA_BUNDLE_ENV_VARS {
        let Ok(path) = std::env::var(var) else {
            continue;
        };
        let path = path.trim();
        if path.is_empty() {
            continue;
        }
        let Ok(bytes) = std::fs::read(path) else {
            continue;
        };
        let Ok(certs) = reqwest::Certificate::from_pem_bundle(&bytes) else {
            continue;
        };
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
        break;
    }
    builder.build().unwrap_or_else(|_| reqwest::Client::new())
}

fn format_reqwest_error(err: &reqwest::Error) -> String {
    use std::error::Error as _;
    let mut msg = err.to_string();
    let mut src = err.source();
    while let Some(cause) = src {
        let text = cause.to_string();
        if !text.is_empty() && !msg.contains(&text) {
            msg.push_str(": ");
            msg.push_str(&text);
        }
        src = cause.source();
    }
    msg
}

#[derive(Debug, Clone)]
pub struct OpenAiCompatibleConfig {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub system_prompt: Option<String>,
}

impl OpenAiCompatibleConfig {
    pub fn new(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.into(),
            model: model.into(),
            temperature: None,
            max_tokens: None,
            system_prompt: None,
        }
    }
}

/// Build an OpenAI chat-completions `messages` array.
///
/// `history` contains prior turns and excludes the current `prompt`.
pub fn build_messages(
    system_prompt: Option<&str>,
    history: &[Message],
    prompt: &Message,
    attachments: &[Attachment],
) -> Vec<Value> {
    let mut messages = Vec::with_capacity(history.len() + 2);
    if let Some(sys) = system_prompt.filter(|s| !s.trim().is_empty()) {
        messages.push(json!({ "role": "system", "content": sys }));
    }
    for msg in history {
        messages.push(json!({ "role": msg.role, "content": msg.content }));
    }
    let role = if prompt.role.trim().is_empty() {
        "user"
    } else {
        prompt.role.as_str()
    };
    let content = format_prompt_with_attachments(&prompt.content, attachments);
    messages.push(json!({ "role": role, "content": content }));
    messages
}

pub struct OpenAiCompatibleDriver {
    id: String,
    config: OpenAiCompatibleConfig,
    client: reqwest::Client,
}

impl OpenAiCompatibleDriver {
    pub fn new(id: impl Into<String>, config: OpenAiCompatibleConfig) -> Self {
        Self {
            id: id.into(),
            config,
            client: build_http_client(),
        }
    }

    pub fn config(&self) -> &OpenAiCompatibleConfig {
        &self.config
    }
}

#[derive(Default)]
struct ToolCallAccum {
    id: String,
    name: String,
    arguments: String,
    emitted: bool,
}

fn parse_usage(value: &Value, default_model: &str) -> Option<TokenUsage> {
    let usage = value.get("usage").filter(|v| v.is_object())?;
    let input_tokens = usage
        .get("prompt_tokens")
        .or_else(|| usage.get("input_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = usage
        .get("completion_tokens")
        .or_else(|| usage.get("output_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_tokens = usage
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(input_tokens + output_tokens);
    let model = value
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.trim().is_empty())
        .map(str::to_string)
        .or_else(|| Some(default_model.to_string()));
    Some(TokenUsage {
        input_tokens,
        output_tokens,
        total_tokens,
        model,
    })
}

fn flush_tool_calls(
    tool_calls: &mut BTreeMap<usize, ToolCallAccum>,
    events: &mpsc::UnboundedSender<TurnEvent>,
) -> usize {
    let mut emitted = 0usize;
    for tc in tool_calls.values_mut() {
        if tc.emitted {
            continue;
        }
        tc.emitted = true;
        let input = if tc.arguments.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str::<Value>(&tc.arguments)
                .unwrap_or_else(|_| json!({ "raw": tc.arguments }))
        };
        let _ = events.send(TurnEvent::ToolCall {
            id: tc.id.clone(),
            name: if tc.name.is_empty() {
                "tool".into()
            } else {
                tc.name.clone()
            },
            input,
        });
        emitted += 1;
    }
    emitted
}

fn format_http_error(status: reqwest::StatusCode, raw_body: &str) -> String {
    let detail = serde_json::from_str::<Value>(raw_body)
        .ok()
        .and_then(|v| {
            v.pointer("/error/message")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            let trimmed = raw_body.trim();
            if trimmed.is_empty() {
                "unknown upstream error".into()
            } else {
                trimmed.chars().take(300).collect()
            }
        });
    let code = status.as_u16();
    if code == 401 || code == 403 {
        format!("OpenAI-compatible HTTP {code} (invalid or expired API key): {detail}")
    } else {
        format!("OpenAI-compatible HTTP {code}: {detail}")
    }
}

#[allow(clippy::too_many_arguments)]
fn process_sse_data_line(
    data: &str,
    default_model: &str,
    events: &mpsc::UnboundedSender<TurnEvent>,
    accumulated: &mut String,
    tool_calls: &mut BTreeMap<usize, ToolCallAccum>,
    emitted_tools: &mut usize,
    last_usage: &mut Option<TokenUsage>,
) -> bool {
    let payload = data.trim();
    if payload == "[DONE]" {
        *emitted_tools += flush_tool_calls(tool_calls, events);
        return true;
    }
    if payload.is_empty() {
        return false;
    }
    let Ok(chunk) = serde_json::from_str::<Value>(payload) else {
        return false;
    };
    if let Some(usage) = parse_usage(&chunk, default_model) {
        *last_usage = Some(usage.clone());
        let _ = events.send(TurnEvent::Usage { usage });
    }
    if let Some(choice) = chunk.pointer("/choices/0") {
        if let Some(reasoning) = choice
            .pointer("/delta/reasoning_content")
            .or_else(|| choice.pointer("/delta/reasoning"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let _ = events.send(TurnEvent::Thinking {
                text: reasoning.to_string(),
            });
        }
        if let Some(text) = choice
            .pointer("/delta/content")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            accumulated.push_str(text);
            let _ = events.send(TurnEvent::Delta {
                text: text.to_string(),
            });
        }
        if let Some(tcs) = choice
            .pointer("/delta/tool_calls")
            .and_then(Value::as_array)
        {
            for (pos, tc) in tcs.iter().enumerate() {
                let index = tc
                    .get("index")
                    .and_then(Value::as_u64)
                    .map(|i| i as usize)
                    .unwrap_or(pos);
                let entry = tool_calls.entry(index).or_default();
                if let Some(id) = tc
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry.id = id.to_string();
                }
                if let Some(name) = tc
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry.name.push_str(name);
                }
                if let Some(args) = tc.pointer("/function/arguments").and_then(Value::as_str) {
                    entry.arguments.push_str(args);
                }
            }
        }
        if matches!(
            choice.get("finish_reason").and_then(Value::as_str),
            Some("tool_calls") | Some("stop")
        ) {
            *emitted_tools += flush_tool_calls(tool_calls, events);
        }
    }
    false
}

#[async_trait::async_trait]
impl Harness for OpenAiCompatibleDriver {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "free-llm-api"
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
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        let (tx, _rx) = mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let out = self
            .run_stream(RunContext {
                turn_id: "sync".into(),
                session_id: 0,
                prompt,
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx,
                cancel: cancel_rx,
            })
            .await?;
        Ok(out.message)
    }

    async fn run_stream(&self, mut ctx: RunContext) -> Result<TurnOutput> {
        let url = format!("{}/chat/completions", self.config.base_url);
        let model = ctx
            .options
            .model
            .as_deref()
            .filter(|m| !m.trim().is_empty())
            .unwrap_or(&self.config.model)
            .to_string();
        let temperature = ctx.options.temperature.or(self.config.temperature);
        let max_tokens = ctx.options.max_tokens.or(self.config.max_tokens);
        let system_prompt = ctx
            .options
            .system_prompt
            .as_deref()
            .or(self.config.system_prompt.as_deref());

        let mut payload = json!({
            "model": model,
            "messages": build_messages(
                system_prompt,
                &ctx.history,
                &ctx.prompt,
                &ctx.options.attachments,
            ),
            "stream": true,
            "stream_options": { "include_usage": true },
        });
        if let Some(temp) = temperature {
            payload["temperature"] = json!(temp);
        }
        if let Some(max_toks) = max_tokens {
            payload["max_tokens"] = json!(max_toks);
        }

        let mut req = self.client.post(url).json(&payload);
        if !self.config.api_key.trim().is_empty() {
            req = req.bearer_auth(&self.config.api_key);
        }

        let send_res = tokio::select! {
            biased;
            _ = wait_cancelled(&mut ctx.cancel) => {
                let _ = ctx.events.send(TurnEvent::Cancelled {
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
            res = req.send() => res,
        };

        let mut response = send_res.map_err(|e| {
            Error::Harness(format!(
                "OpenAI-compatible request failed: {}",
                format_reqwest_error(&e)
            ))
        })?;

        let status = response.status();
        if !status.is_success() {
            let raw_body = response.text().await.unwrap_or_default();
            return Err(Error::Harness(format_http_error(status, &raw_body)));
        }

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        // Non-SSE JSON fallback for compatible gateways that ignore `stream: true`.
        if content_type.contains("application/json") && !content_type.contains("text/event-stream")
        {
            let body: Value = response.json().await.map_err(|e| {
                Error::Harness(format!("OpenAI-compatible response malformed: {e}"))
            })?;

            let mut emitted_tools = 0usize;
            if let Some(reasoning) = body
                .pointer("/choices/0/message/reasoning_content")
                .or_else(|| body.pointer("/choices/0/message/reasoning"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                let _ = ctx.events.send(TurnEvent::Thinking {
                    text: reasoning.to_string(),
                });
            }
            if let Some(tcs) = body
                .pointer("/choices/0/message/tool_calls")
                .and_then(Value::as_array)
            {
                for tc in tcs {
                    let id = tc
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let name = tc
                        .pointer("/function/name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string();
                    let raw_args = tc
                        .pointer("/function/arguments")
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let input = serde_json::from_str::<Value>(raw_args)
                        .unwrap_or_else(|_| json!({ "raw": raw_args }));
                    let _ = ctx.events.send(TurnEvent::ToolCall { id, name, input });
                    emitted_tools += 1;
                }
            }

            let content = body
                .pointer("/choices/0/message/content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if content.trim().is_empty() && emitted_tools == 0 {
                return Err(Error::Harness(
                    "OpenAI-compatible provider returned no assistant content".into(),
                ));
            }
            if !content.is_empty() {
                let _ = ctx.events.send(TurnEvent::Delta {
                    text: content.clone(),
                });
            }
            let usage = parse_usage(&body, &model);
            if let Some(ref u) = usage {
                let _ = ctx.events.send(TurnEvent::Usage { usage: u.clone() });
            }
            let message = Message {
                role: "assistant".into(),
                content,
            };
            let _ = ctx.events.send(TurnEvent::Completed {
                message: message.clone(),
                usage: usage.clone(),
            });
            return Ok(TurnOutput {
                message,
                usage,
                cancelled: false,
            });
        }

        let mut pending_bytes: Vec<u8> = Vec::new();
        let mut accumulated = String::new();
        let mut tool_calls: BTreeMap<usize, ToolCallAccum> = BTreeMap::new();
        let mut emitted_tools = 0usize;
        let mut last_usage: Option<TokenUsage> = None;
        let mut done = false;

        while !done {
            let chunk_res = tokio::select! {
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
                        usage: last_usage,
                        cancelled: true,
                    });
                }
                res = response.chunk() => res,
            };

            let maybe_chunk = chunk_res.map_err(|e| {
                Error::Harness(format!(
                    "OpenAI-compatible stream error: {}",
                    format_reqwest_error(&e)
                ))
            })?;
            let Some(bytes) = maybe_chunk else {
                break;
            };
            pending_bytes.extend_from_slice(&bytes);

            while let Some(pos) = pending_bytes.iter().position(|&b| b == b'\n') {
                let mut line_bytes: Vec<u8> = pending_bytes.drain(..=pos).collect();
                line_bytes.pop();
                if line_bytes.last() == Some(&b'\r') {
                    line_bytes.pop();
                }
                let line = String::from_utf8_lossy(&line_bytes);
                let trimmed = line.trim_start();
                if let Some(data) = trimmed.strip_prefix("data:") {
                    if process_sse_data_line(
                        data,
                        &model,
                        &ctx.events,
                        &mut accumulated,
                        &mut tool_calls,
                        &mut emitted_tools,
                        &mut last_usage,
                    ) {
                        done = true;
                        break;
                    }
                }
            }
            if !done && pending_bytes.len() > MAX_SSE_LINE_BYTES {
                return Err(Error::Harness(
                    "OpenAI-compatible SSE line exceeded 8 MiB limit".into(),
                ));
            }
        }

        if !done && !pending_bytes.is_empty() {
            let tail = String::from_utf8_lossy(&pending_bytes);
            if let Some(data) = tail.trim_start().strip_prefix("data:") {
                process_sse_data_line(
                    data,
                    &model,
                    &ctx.events,
                    &mut accumulated,
                    &mut tool_calls,
                    &mut emitted_tools,
                    &mut last_usage,
                );
            }
        }
        emitted_tools += flush_tool_calls(&mut tool_calls, &ctx.events);

        if accumulated.trim().is_empty() && emitted_tools == 0 {
            return Err(Error::Harness(
                "OpenAI-compatible provider returned no assistant content".into(),
            ));
        }

        let message = Message {
            role: "assistant".into(),
            content: accumulated,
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
        if self.config.api_key.trim().is_empty() {
            return ProviderHealth {
                id: self.id.clone(),
                name: self.name().into(),
                status: HealthStatus::Unconfigured,
                detail: "API key is not configured".into(),
                remediation: Some("Add your API key in Settings → Providers.".into()),
                latency_ms: None,
                model: self.default_model(),
            };
        }

        let url = format!("{}/models", self.config.base_url);
        let start = Instant::now();
        let res = self
            .client
            .get(url)
            .bearer_auth(&self.config.api_key)
            .timeout(HEALTH_TIMEOUT)
            .send()
            .await;
        let latency_ms = Some(start.elapsed().as_millis() as u64);

        match res {
            Ok(resp) => {
                let status = resp.status();
                let code = status.as_u16();
                if status.is_success() {
                    ProviderHealth {
                        id: self.id.clone(),
                        name: self.name().into(),
                        status: HealthStatus::Healthy,
                        detail: format!("Connected (HTTP {code})"),
                        remediation: None,
                        latency_ms,
                        model: self.default_model(),
                    }
                } else if code == 401 || code == 403 {
                    ProviderHealth {
                        id: self.id.clone(),
                        name: self.name().into(),
                        status: HealthStatus::Error,
                        detail: format!("Unauthorized (HTTP {code})"),
                        remediation: Some(
                            "Invalid or expired API key. Update it in Settings → Providers.".into(),
                        ),
                        latency_ms,
                        model: self.default_model(),
                    }
                } else if code == 429 || status.is_server_error() {
                    ProviderHealth {
                        id: self.id.clone(),
                        name: self.name().into(),
                        status: HealthStatus::Degraded,
                        detail: format!("Provider returned HTTP {code}"),
                        remediation: Some("Check provider status or try again shortly.".into()),
                        latency_ms,
                        model: self.default_model(),
                    }
                } else {
                    ProviderHealth {
                        id: self.id.clone(),
                        name: self.name().into(),
                        status: HealthStatus::Error,
                        detail: format!("Unexpected HTTP {code}"),
                        remediation: Some(
                            "Verify the base URL points to an OpenAI-compatible API endpoint."
                                .into(),
                        ),
                        latency_ms,
                        model: self.default_model(),
                    }
                }
            }
            Err(err) => {
                let detail = if err.is_timeout() {
                    "Connection timed out".to_string()
                } else {
                    format!("Connection failed: {}", format_reqwest_error(&err))
                };
                ProviderHealth {
                    id: self.id.clone(),
                    name: self.name().into(),
                    status: HealthStatus::Unavailable,
                    detail,
                    remediation: Some("Check base URL and provider status.".into()),
                    latency_ms,
                    model: self.default_model(),
                }
            }
        }
    }

    fn default_model(&self) -> Option<String> {
        Some(self.config.model.clone())
    }

    async fn fetch_models(&self) -> Result<Vec<String>> {
        let url = format!("{}/models", self.config.base_url);
        let mut req = self.client.get(url).timeout(HEALTH_TIMEOUT);
        if !self.config.api_key.trim().is_empty() {
            req = req.bearer_auth(&self.config.api_key);
        }
        let response = req.send().await.map_err(|e| {
            Error::Harness(format!("fetch models failed: {}", format_reqwest_error(&e)))
        })?;
        let status = response.status();
        if !status.is_success() {
            let raw = response.text().await.unwrap_or_default();
            return Err(Error::Harness(format_http_error(status, &raw)));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|e| Error::Harness(format!("fetch models response malformed: {e}")))?;
        let mut models = Vec::new();
        if let Some(arr) = body.get("data").and_then(Value::as_array) {
            for item in arr {
                if item.get("available").and_then(Value::as_bool) == Some(false) {
                    continue;
                }
                if let Some(id) = item
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    if !models.iter().any(|m: &String| m == id) {
                        models.push(id.to_string());
                    }
                }
            }
        }
        Ok(models)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, String) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.expect("read req");
            if n == 0 {
                break buf.len();
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let content_len = headers
            .lines()
            .find_map(|line| {
                let lower = line.to_ascii_lowercase();
                lower
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_len {
            let n = stream.read(&mut tmp).await.expect("read body");
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body = String::from_utf8_lossy(&buf[header_end..]).to_string();
        (headers, body)
    }

    #[test]
    fn config_normalizes_base_url() {
        let config = OpenAiCompatibleConfig::new("http://127.0.0.1:31415/v1/", "test", "auto");
        assert_eq!(config.base_url, "http://127.0.0.1:31415/v1");
        assert_eq!(config.temperature, None);
        assert_eq!(config.max_tokens, None);
        assert_eq!(config.system_prompt, None);
    }

    #[test]
    fn build_messages_includes_system_history_and_attachments() {
        let msgs = build_messages(
            Some("Be helpful."),
            &[
                Message {
                    role: "user".into(),
                    content: "q1".into(),
                },
                Message {
                    role: "assistant".into(),
                    content: "a1".into(),
                },
            ],
            &Message {
                role: "user".into(),
                content: "q2".into(),
            },
            &[Attachment {
                name: "a.txt".into(),
                path: None,
                mime_type: None,
                content: "abc".into(),
                size_bytes: 3,
            }],
        );
        assert_eq!(msgs.len(), 4);
        assert_eq!(msgs[0]["role"], "system");
        assert_eq!(msgs[1]["content"], "q1");
        assert!(msgs[3]["content"].as_str().unwrap().contains("a.txt"));
    }

    #[tokio::test]
    async fn sse_streams_tokens_reasoning_tool_calls_and_usage() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let (_headers, body) = read_http_request(&mut sock).await;
            let req: Value = serde_json::from_str(&body).expect("req json");
            assert_eq!(req["stream"], true);
            assert_eq!(req["model"], "gpt-override");
            assert_eq!(req["max_tokens"], 128);
            assert_eq!(req["messages"][0]["role"], "system");

            sock.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .await
            .expect("write hdr");
            let frames = [
                "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think \"}}]}\n\n",
                // Split a delta line across two writes to test chunk buffering.
                "data: {\"choices\":[{\"delta\":{\"content\":\"Hel",
                "lo \"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"get_time\",\"arguments\":\"{\\\"tz\\\":\\\"UTC\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                "data: {\"model\":\"gpt-override\",\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n",
                "data: [DONE]\n\n",
            ];
            for f in frames {
                sock.write_all(f.as_bytes()).await.expect("write frame");
                sock.flush().await.expect("flush");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });

        let driver = OpenAiCompatibleDriver::new(
            "oai",
            OpenAiCompatibleConfig::new(format!("http://{addr}/v1"), "sk-test", "default-m"),
        );
        let caps = driver.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "stream" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));

        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let out = driver
            .run_stream(RunContext {
                turn_id: "t1".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
                history: Vec::new(),
                options: TurnOptions {
                    model: Some("gpt-override".into()),
                    max_tokens: Some(128),
                    system_prompt: Some("sys".into()),
                    ..TurnOptions::default()
                },
                events: tx,
                cancel: cancel_rx,
            })
            .await
            .expect("stream ok");

        server.await.expect("server");
        assert_eq!(out.message.content, "Hello world");
        assert_eq!(out.usage.as_ref().map(|u| u.total_tokens), Some(15));

        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(events
            .iter()
            .any(|e| matches!(e, TurnEvent::Thinking { text } if text == "think ")));
        assert!(events.iter().any(|e| matches!(
            e,
            TurnEvent::ToolCall { id, name, input }
                if id == "call_1" && name == "get_time" && input["tz"] == "UTC"
        )));
        assert!(events.iter().any(|e| matches!(e, TurnEvent::Usage { .. })));
    }

    #[tokio::test]
    async fn sse_mid_stream_cancel_stops_promptly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let _server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let _ = read_http_request(&mut sock).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = sock
                .write_all(b"data: {\"choices\":[{\"delta\":{\"content\":\"part1\"}}]}\n\n")
                .await;
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let driver = OpenAiCompatibleDriver::new(
            "oai-cancel",
            OpenAiCompatibleConfig::new(format!("http://{addr}/v1"), "sk-test", "m"),
        );
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            driver
                .run_stream(RunContext {
                    turn_id: "tc".into(),
                    session_id: 1,
                    prompt: Message {
                        role: "user".into(),
                        content: "go".into(),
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
        assert_eq!(out.message.content, "part1");
    }

    #[tokio::test]
    async fn json_fallback_health_401_and_fetch_models() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            for idx in 0..3 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let (hdrs, _) = read_http_request(&mut sock).await;
                let resp = match idx {
                    0 => {
                        assert!(hdrs.starts_with("POST /v1/chat/completions"));
                        let body = r#"{"model":"fallback-m","choices":[{"message":{"role":"assistant","content":"json ok"}}],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    1 => {
                        assert!(hdrs.starts_with("GET /v1/models"));
                        let body = r#"{"error":{"message":"bad key"}}"#;
                        format!(
                            "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    _ => {
                        assert!(hdrs.starts_with("GET /v1/models"));
                        let body = r#"{"data":[{"id":"gpt-a"},{"id":"gpt-b"},{"id":"gpt-a"}]}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                };
                sock.write_all(resp.as_bytes()).await.expect("write resp");
            }
        });

        let driver = OpenAiCompatibleDriver::new(
            "oai-fb",
            OpenAiCompatibleConfig::new(format!("http://{addr}/v1"), "sk-ok", "auto"),
        );
        let msg = driver
            .run(Message {
                role: "user".into(),
                content: "hi".into(),
            })
            .await
            .expect("json fallback");
        assert_eq!(msg.content, "json ok");

        let health = driver.health().await;
        assert_eq!(health.status, HealthStatus::Error);
        assert!(health
            .remediation
            .as_deref()
            .unwrap_or("")
            .contains("Invalid or expired API key"));

        let models = driver.fetch_models().await.expect("models");
        assert_eq!(models, vec!["gpt-a", "gpt-b"]);

        server.await.expect("server");

        let unconf = OpenAiCompatibleDriver::new(
            "oai-empty",
            OpenAiCompatibleConfig::new(format!("http://{addr}/v1"), "", "auto"),
        );
        assert_eq!(unconf.health().await.status, HealthStatus::Unconfigured);
    }

    #[tokio::test]
    async fn fetch_models_filters_unavailable_and_reasoning_field_fallback_works() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            for idx in 0..3 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let (_hdrs, _) = read_http_request(&mut sock).await;
                let resp = match idx {
                    0 => {
                        let body = r#"{"data":[{"id":"live-a","available":true},{"id":"down-b","available":false},{"id":"implicit-c"}]}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    1 => concat!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                        "data: {\"choices\":[{\"delta\":{\"reasoning\":\"sse-r\"}}]}\n\n",
                        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n",
                        "data: [DONE]\n\n"
                    )
                    .to_string(),
                    _ => {
                        let body = r#"{"choices":[{"message":{"role":"assistant","reasoning":"json-r","content":"done"}}]}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                };
                sock.write_all(resp.as_bytes()).await.expect("write resp");
            }
        });

        let driver = OpenAiCompatibleDriver::new(
            "oai-r",
            OpenAiCompatibleConfig::new(format!("http://{addr}/v1"), "sk-ok", "auto"),
        );

        let models = driver.fetch_models().await.expect("models");
        assert_eq!(models, vec!["live-a", "implicit-c"]);

        let (tx1, mut rx1) = mpsc::unbounded_channel();
        let (_ctx1, crx1) = watch::channel(false);
        let out1 = driver
            .run_stream(RunContext {
                turn_id: "t-sse".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx1,
                cancel: crx1,
            })
            .await
            .expect("sse");
        assert_eq!(out1.message.content, "ok");
        let mut saw_sse_r = false;
        while let Ok(ev) = rx1.try_recv() {
            if matches!(ev, TurnEvent::Thinking { text } if text == "sse-r") {
                saw_sse_r = true;
            }
        }
        assert!(saw_sse_r);

        let (tx2, mut rx2) = mpsc::unbounded_channel();
        let (_ctx2, crx2) = watch::channel(false);
        let out2 = driver
            .run_stream(RunContext {
                turn_id: "t-json".into(),
                session_id: 1,
                prompt: Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
                history: Vec::new(),
                options: TurnOptions::default(),
                events: tx2,
                cancel: crx2,
            })
            .await
            .expect("json");
        assert_eq!(out2.message.content, "done");
        let mut saw_json_r = false;
        while let Ok(ev) = rx2.try_recv() {
            if matches!(ev, TurnEvent::Thinking { text } if text == "json-r") {
                saw_json_r = true;
            }
        }
        assert!(saw_json_r);

        server.await.expect("server");
    }

    #[tokio::test]
    async fn format_reqwest_error_includes_source_and_ca_fallback_works() {
        // Point SSL_CERT_FILE to a nonexistent path and verify client construction falls back cleanly.
        let prev = std::env::var_os("SSL_CERT_FILE");
        std::env::set_var("SSL_CERT_FILE", "/nonexistent/a2all-missing-ca.pem");
        let client = build_http_client();
        match prev {
            Some(v) => std::env::set_var("SSL_CERT_FILE", v),
            None => std::env::remove_var("SSL_CERT_FILE"),
        }

        // Trigger a real connection refused error on an ephemeral closed port.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        drop(listener);
        let err = client
            .get(format!("http://{addr}/v1/models"))
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .expect_err("expected connect error");
        let formatted = format_reqwest_error(&err);
        assert!(formatted.contains("error sending request"));
        assert!(formatted.len() > err.to_string().len() || formatted == err.to_string());
    }
}
