# a2all-rpc — Subsystem Contract

This crate provides JSON-RPC 2.0 communication over Unix domain sockets for local IPC.

## Responsibilities
- Implement a lightweight (`tokio`, `serde`, `serde_json`, `thiserror`, `async-trait`, `tracing`) JSON-RPC server and client over Unix streams.
- Provide typed request, notification, response, and error envelopes with standard JSON-RPC 2.0 error codes.
- Define both `Service` (sequential, legacy) and `ConcurrentService` (concurrent per connection with streaming notifications via `StreamWriter`).
- Enable concurrent local daemon control (e.g. `session.cancel` while a streaming request runs) for CLI and UI clients.
- Emit `tracing` spans (`rpc_request` with `method`) and lifecycle/error events without logging raw request lines, `params`, or secrets.

## Protocol
- Newline-delimited JSON-RPC 2.0 messages over a Unix stream.
- `serve` / `handle_connection`: sequential request/response dispatch for `Service`.
- `serve_concurrent`: spawns one Tokio task per connection and a dedicated writer task per connection draining an unbounded queue so `Notification` messages sent via `StreamWriter` flush immediately ahead of the final `Response`.
- `Client`: assigns incrementing numeric request ids (`next_id`), provides `call_stream` to handle interleaved notifications, and `call` (which delegates to `call_stream` ignoring notifications).
