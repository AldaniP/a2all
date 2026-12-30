# a2all-rpc — Subsystem Contract

This crate provides JSON-RPC 2.0 communication over Unix domain sockets for local IPC.

## Responsibilities
- Implement a zero-dependency (except tokio/serde/thiserror) JSON-RPC server and client over Unix streams.
- Provide typed request/response/error envelopes with standard JSON-RPC 2.0 error codes.
- Define the `Service` trait so the engine can expose typed handlers without knowing transport details.
- Enable high-performance local daemon control for CLI and UI clients.

## Protocol
- Newline-delimited JSON-RPC 2.0 messages over a Unix stream (one request line, one response line).
- Servers handle connections sequentially; each connection may carry many request/response pairs.
