//! JSON-RPC 2.0 over Unix domain sockets for local IPC.
//!
//! Newline-delimited JSON: each request and response is a single line of
//! JSON. The server dispatches to a [`Service`] implementation; clients use
//! [`Client`].

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;

/// Standard JSON-RPC 2.0 error codes.
pub const PARSE_ERROR: i32 = -32700;
pub const INVALID_REQUEST: i32 = -32600;
pub const METHOD_NOT_FOUND: i32 = -32601;
pub const INVALID_PARAMS: i32 = -32602;
pub const INTERNAL_ERROR: i32 = -32603;

/// A JSON-RPC 2.0 error object.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (code {})", self.message, self.code)
    }
}

/// Helper: build a METHOD_NOT_FOUND error for `method`.
pub fn method_not_found(method: &str) -> RpcError {
    RpcError::new(METHOD_NOT_FOUND, format!("method not found: {method}"))
}

/// Helper: build an INVALID_PARAMS error.
pub fn invalid_params(message: impl Into<String>) -> RpcError {
    RpcError::new(INVALID_PARAMS, message)
}

/// Helper: build an INTERNAL_ERROR error.
pub fn internal_error(message: impl Into<String>) -> RpcError {
    RpcError::new(INTERNAL_ERROR, message)
}

/// A JSON-RPC 2.0 request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

/// A JSON-RPC 2.0 notification (no `id` field).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Notification {
    pub jsonrpc: String,
    pub method: String,
    pub params: Value,
}

/// Clonable handle for emitting JSON-RPC notifications during request execution.
#[derive(Clone)]
pub struct StreamWriter {
    tx: Option<mpsc::UnboundedSender<Notification>>,
}

impl StreamWriter {
    /// Wrap a notification channel sender.
    pub fn new(tx: mpsc::UnboundedSender<Notification>) -> Self {
        Self { tx: Some(tx) }
    }

    /// Create a no-op writer for non-streaming calls and unit tests.
    pub fn noop() -> Self {
        Self { tx: None }
    }

    /// Emit a notification. Returns `false` if the subscriber has disconnected.
    pub fn send(&self, method: &str, params: Value) -> bool {
        let Some(tx) = &self.tx else {
            return true;
        };
        tx.send(Notification {
            jsonrpc: "2.0".into(),
            method: method.into(),
            params,
        })
        .is_ok()
    }
}

/// A JSON-RPC 2.0 response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl Response {
    fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: Some(result),
            error: None,
        }
    }

    fn fail(id: Value, error: RpcError) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Server-side dispatch: implement this to expose RPC methods.
#[async_trait]
pub trait Service: Send {
    /// Handle one request. Return a result value or an RPC error.
    async fn on_request(&mut self, method: &str, params: &Value) -> Result<Value, RpcError>;
}

/// Concurrent server-side dispatch supporting streaming notifications.
#[async_trait]
pub trait ConcurrentService: Send + Sync {
    /// Handle one request, optionally emitting notifications through `notify`.
    async fn on_request(
        &self,
        method: &str,
        params: &Value,
        notify: StreamWriter,
    ) -> Result<Value, RpcError>;
}

/// Serve JSON-RPC on a Unix socket. Connections are handled sequentially.
pub async fn serve(listener: UnixListener, service: &mut impl Service) -> io::Result<()> {
    loop {
        let (stream, _addr) = listener.accept().await?;
        tracing::debug!("rpc connection accepted");
        handle_connection(stream, service).await;
    }
}

/// Serve JSON-RPC concurrently on a Unix socket, spawning one task per connection.
///
/// Each connection uses a dedicated writer task so notifications emitted via
/// [`StreamWriter`] flush immediately while the request handler is still running.
pub async fn serve_concurrent<S: ConcurrentService + 'static>(
    listener: UnixListener,
    service: Arc<S>,
) -> io::Result<()> {
    loop {
        let (stream, _addr) = listener.accept().await?;
        tracing::debug!("rpc connection accepted");
        let svc = Arc::clone(&service);
        tokio::spawn(async move {
            handle_connection_concurrent(stream, svc).await;
        });
    }
}

/// Handle one client connection (multiple request/response pairs).
pub async fn handle_connection(stream: UnixStream, service: &mut impl Service) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line).await {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) => {
                tracing::debug!(error = %err, "rpc read error");
                break;
            }
        }
        if line.trim().is_empty() {
            continue;
        }
        let response = dispatch_line(&line, service).await;
        let json = match serde_json::to_string(&response) {
            Ok(s) => s,
            Err(_) => break,
        };
        if let Err(err) = write_line(&mut write_half, &json).await {
            tracing::debug!(error = %err, "rpc write error");
            break;
        }
    }
}

async fn handle_connection_concurrent<S: ConcurrentService + 'static>(
    stream: UnixStream,
    service: Arc<S>,
) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    let writer_task = tokio::spawn(async move {
        while let Some(json) = out_rx.recv().await {
            if let Err(err) = write_line(&mut write_half, &json).await {
                tracing::debug!(error = %err, "rpc write error");
                break;
            }
        }
    });

    loop {
        let mut line = String::new();
        match reader.read_line(&mut line).await {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) => {
                tracing::debug!(error = %err, "rpc read error");
                break;
            }
        }
        if line.trim().is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Request>(line.trim()) {
            Ok(req) => {
                let params = req.params.unwrap_or(Value::Null);
                let (notif_tx, mut notif_rx) = mpsc::unbounded_channel::<Notification>();
                let notify = StreamWriter::new(notif_tx);
                let notif_out_tx = out_tx.clone();
                let forward_task = tokio::spawn(async move {
                    while let Some(notif) = notif_rx.recv().await {
                        if let Ok(json) = serde_json::to_string(&notif) {
                            if notif_out_tx.send(json).is_err() {
                                break;
                            }
                        }
                    }
                });

                let span = tracing::debug_span!("rpc_request", method = %req.method);
                let result = tracing::Instrument::instrument(
                    service.on_request(&req.method, &params, notify),
                    span,
                )
                .await;
                if let Err(err) = &result {
                    if err.code == INTERNAL_ERROR {
                        tracing::warn!(method = %req.method, code = err.code, "rpc internal error");
                    } else {
                        tracing::debug!(method = %req.method, code = err.code, "rpc request failed");
                    }
                }
                // Wait for notifications emitted before return to be queued ahead of the response.
                let _ = forward_task.await;

                match result {
                    Ok(value) => Response::ok(req.id, value),
                    Err(err) => Response::fail(req.id, err),
                }
            }
            Err(_) => {
                tracing::warn!("rpc request is not valid JSON");
                Response::fail(
                    Value::Null,
                    RpcError::new(PARSE_ERROR, "request is not valid JSON"),
                )
            }
        };
        let json = match serde_json::to_string(&response) {
            Ok(s) => s,
            Err(_) => break,
        };
        if out_tx.send(json).is_err() {
            break;
        }
    }

    drop(out_tx);
    let _ = writer_task.await;
}

/// One request line -> one response.
async fn dispatch_line(line: &str, service: &mut impl Service) -> Response {
    match serde_json::from_str::<Request>(line.trim()) {
        Ok(req) => {
            let params = req.params.unwrap_or(Value::Null);
            let span = tracing::debug_span!("rpc_request", method = %req.method);
            match tracing::Instrument::instrument(service.on_request(&req.method, &params), span)
                .await
            {
                Ok(result) => Response::ok(req.id, result),
                Err(err) => {
                    if err.code == INTERNAL_ERROR {
                        tracing::warn!(method = %req.method, code = err.code, "rpc internal error");
                    } else {
                        tracing::debug!(method = %req.method, code = err.code, "rpc request failed");
                    }
                    Response::fail(req.id, err)
                }
            }
        }
        Err(_) => {
            tracing::warn!("rpc request is not valid JSON");
            Response::fail(
                Value::Null,
                RpcError::new(PARSE_ERROR, "request is not valid JSON"),
            )
        }
    }
}

async fn write_line(writer: &mut OwnedWriteHalf, json: &str) -> io::Result<()> {
    writer.write_all(json.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
}

/// A JSON-RPC client over a Unix socket.
pub struct Client {
    reader: BufReader<OwnedReadHalf>,
    write: OwnedWriteHalf,
    next_id: u64,
}

impl Client {
    pub async fn connect(path: &Path) -> io::Result<Self> {
        let stream = UnixStream::connect(path).await?;
        let (read, write) = stream.into_split();
        Ok(Self {
            reader: BufReader::new(read),
            write,
            next_id: 1,
        })
    }

    fn next_request_id(&mut self) -> Value {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        Value::from(id)
    }

    /// Call a method and return the result value, ignoring any interleaved notifications.
    pub async fn call(
        &mut self,
        method: &str,
        params: Option<Value>,
    ) -> Result<Value, ClientError> {
        self.call_stream(method, params, |_, _| {}).await
    }

    /// Call a method, invoking `on_notification` for each JSON-RPC notification
    /// received before the matching response.
    pub async fn call_stream<F>(
        &mut self,
        method: &str,
        params: Option<Value>,
        mut on_notification: F,
    ) -> Result<Value, ClientError>
    where
        F: FnMut(&str, Value),
    {
        let req_id = self.next_request_id();
        let request = Request {
            jsonrpc: "2.0".into(),
            id: req_id.clone(),
            method: method.into(),
            params,
        };
        let json = format!(
            "{}\n",
            serde_json::to_string(&request).map_err(|e| ClientError::Io(io::Error::other(e)))?
        );
        self.write
            .write_all(json.as_bytes())
            .await
            .map_err(ClientError::Io)?;
        self.write.flush().await.map_err(ClientError::Io)?;

        loop {
            let mut line = String::new();
            let n = self
                .reader
                .read_line(&mut line)
                .await
                .map_err(ClientError::Io)?;
            if n == 0 {
                return Err(ClientError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before response",
                )));
            }
            if line.trim().is_empty() {
                continue;
            }
            let value: Value =
                serde_json::from_str(&line).map_err(|_| ClientError::MalformedResponse)?;
            let is_notification = value.get("method").and_then(Value::as_str).is_some()
                && value.get("result").is_none()
                && value.get("error").is_none();
            if is_notification {
                let notif_method = value
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let notif_params = value.get("params").cloned().unwrap_or(Value::Null);
                on_notification(notif_method, notif_params);
                continue;
            }

            let response: Response =
                serde_json::from_value(value).map_err(|_| ClientError::MalformedResponse)?;
            if response.id != req_id {
                return Err(ClientError::MalformedResponse);
            }
            return match (response.result, response.error) {
                (Some(result), None) => Ok(result),
                (None, Some(err)) => Err(ClientError::Rpc(err)),
                _ => Err(ClientError::MalformedResponse),
            };
        }
    }
}

/// Client-side errors.
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("malformed response from server")]
    MalformedResponse,
    #[error("rpc error (code {}): {}", .0.code, .0.message)]
    Rpc(RpcError),
}

/// Default socket path: `$A2ALL_SOCKET`, else `~/.a2all/a2all.sock`.
pub fn default_socket_path() -> PathBuf {
    if let Ok(p) = std::env::var("A2ALL_SOCKET") {
        return PathBuf::from(p);
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".a2all").join("a2all.sock")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::Notify;

    /// Echo service: `echo` returns params, `sum` adds two ints, else method-not-found.
    struct Echo;

    #[async_trait]
    impl Service for Echo {
        async fn on_request(&mut self, method: &str, params: &Value) -> Result<Value, RpcError> {
            match method {
                "echo" => Ok(params.clone()),
                "sum" => {
                    let a = params
                        .get("a")
                        .and_then(|v| v.as_i64())
                        .ok_or_else(|| RpcError::new(INVALID_PARAMS, "sum requires params.a"))?;
                    let b = params
                        .get("b")
                        .and_then(|v| v.as_i64())
                        .ok_or_else(|| RpcError::new(INVALID_PARAMS, "sum requires params.b"))?;
                    Ok(Value::from(a + b))
                }
                _ => Err(RpcError::new(
                    METHOD_NOT_FOUND,
                    format!("method not found: {method}"),
                )),
            }
        }
    }

    struct StreamingEcho {
        cancel_signal: Arc<Notify>,
        started_signal: Arc<Notify>,
    }

    #[async_trait]
    impl ConcurrentService for StreamingEcho {
        async fn on_request(
            &self,
            method: &str,
            params: &Value,
            notify: StreamWriter,
        ) -> Result<Value, RpcError> {
            match method {
                "stream" => {
                    let count = params.get("count").and_then(Value::as_u64).unwrap_or(2);
                    for i in 0..count {
                        notify.send("turn.event", json!({"seq": i}));
                    }
                    Ok(json!({"sent": count}))
                }
                "wait_cancel" => {
                    notify.send("turn.event", json!({"stage": "waiting"}));
                    self.started_signal.notify_one();
                    self.cancel_signal.notified().await;
                    notify.send("turn.event", json!({"stage": "cancelled"}));
                    Ok(json!({"cancelled": true}))
                }
                "cancel" => {
                    self.cancel_signal.notify_one();
                    Ok(json!({"ok": true}))
                }
                _ => Err(method_not_found(method)),
            }
        }
    }

    fn unique_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("a2all-rpc-{name}-{}.sock", std::process::id()))
    }

    #[tokio::test]
    async fn echo_roundtrip() {
        let path = unique_path("echo");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            let mut svc = Echo;
            let _ = serve(listener, &mut svc).await;
        });

        let mut client = Client::connect(&path).await.expect("connect");
        let out = client
            .call("echo", Some(json!({"hello": "world"})))
            .await
            .expect("echo ok");
        assert_eq!(out, json!({"hello": "world"}));

        let sum = client
            .call("sum", Some(json!({"a": 2, "b": 3})))
            .await
            .expect("sum ok");
        assert_eq!(sum, json!(5));

        let err = client.call("nope", None).await.expect_err("method missing");
        match err {
            ClientError::Rpc(e) => assert_eq!(e.code, METHOD_NOT_FOUND),
            other => panic!("unexpected: {other:?}"),
        }

        server.abort();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn call_stream_delivers_interleaved_notifications() {
        let path = unique_path("stream");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).expect("bind");
        let svc = Arc::new(StreamingEcho {
            cancel_signal: Arc::new(Notify::new()),
            started_signal: Arc::new(Notify::new()),
        });
        let server = tokio::spawn(async move {
            let _ = serve_concurrent(listener, svc).await;
        });

        let mut client = Client::connect(&path).await.expect("connect");
        let mut events = Vec::new();
        let result = client
            .call_stream("stream", Some(json!({"count": 3})), |method, params| {
                events.push((method.to_string(), params));
            })
            .await
            .expect("stream ok");

        assert_eq!(result, json!({"sent": 3}));
        assert_eq!(
            events,
            vec![
                ("turn.event".to_string(), json!({"seq": 0})),
                ("turn.event".to_string(), json!({"seq": 1})),
                ("turn.event".to_string(), json!({"seq": 2})),
            ]
        );

        // Plain `call` ignores notifications cleanly and returns final result.
        let ignored = client
            .call("stream", Some(json!({"count": 2})))
            .await
            .expect("call ok");
        assert_eq!(ignored, json!({"sent": 2}));

        server.abort();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn concurrent_cancel_succeeds_while_streaming_waits() {
        let path = unique_path("concurrent");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).expect("bind");
        let started_signal = Arc::new(Notify::new());
        let svc = Arc::new(StreamingEcho {
            cancel_signal: Arc::new(Notify::new()),
            started_signal: Arc::clone(&started_signal),
        });
        let server = tokio::spawn(async move {
            let _ = serve_concurrent(listener, svc).await;
        });

        let stream_path = path.clone();
        let stream_task = tokio::spawn(async move {
            let mut client = Client::connect(&stream_path).await.expect("connect");
            let mut stages = Vec::new();
            let res = client
                .call_stream("wait_cancel", None, |method, params| {
                    assert_eq!(method, "turn.event");
                    if let Some(stage) = params.get("stage").and_then(Value::as_str) {
                        stages.push(stage.to_string());
                    }
                })
                .await
                .expect("wait_cancel ok");
            (res, stages)
        });

        tokio::time::timeout(std::time::Duration::from_secs(5), started_signal.notified())
            .await
            .expect("stream started");

        let mut cancel_client = Client::connect(&path).await.expect("cancel connect");
        let cancel_res = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cancel_client.call("cancel", None),
        )
        .await
        .expect("cancel did not block")
        .expect("cancel ok");
        assert_eq!(cancel_res, json!({"ok": true}));

        let (stream_res, stages) =
            tokio::time::timeout(std::time::Duration::from_secs(5), stream_task)
                .await
                .expect("stream completed")
                .expect("join ok");
        assert_eq!(stream_res, json!({"cancelled": true}));
        assert_eq!(stages, vec!["waiting".to_string(), "cancelled".to_string()]);

        server.abort();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn parse_error_on_garbage() {
        let path = unique_path("parse");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            let mut svc = Echo;
            let _ = serve(listener, &mut svc).await;
        });

        // Raw stream: send garbage, expect a PARSE_ERROR response line.
        let stream = UnixStream::connect(&path).await.expect("connect");
        let (read, mut write) = stream.into_split();
        let mut reader = BufReader::new(read);
        write.write_all(b"this is not json\n").await.expect("write");
        write.flush().await.expect("flush");
        let mut line = String::new();
        reader.read_line(&mut line).await.expect("read");
        let resp: Response = serde_json::from_str(&line).expect("response json");
        assert_eq!(resp.error.expect("has error").code, PARSE_ERROR);

        server.abort();
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn error_constants() {
        assert_eq!(PARSE_ERROR, -32700);
        assert_eq!(INVALID_REQUEST, -32600);
        assert_eq!(METHOD_NOT_FOUND, -32601);
        assert_eq!(INVALID_PARAMS, -32602);
        assert_eq!(INTERNAL_ERROR, -32603);
    }

    #[test]
    fn response_serde_roundtrip() {
        let resp = Response::ok(json!(1), json!(true));
        let s = serde_json::to_string(&resp).expect("serialize");
        let parsed: Response = serde_json::from_str(&s).expect("deserialize");
        assert_eq!(parsed.result, Some(json!(true)));
        assert!(parsed.error.is_none());
    }
}
