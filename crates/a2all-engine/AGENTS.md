# a2all-engine — Subsystem Contract

This crate is the daemon backend of the a2all system.

## Layout
- `lib.rs`: `Engine` runtime (owns harnesses + doc store, routes turns by
  harness id, persists both messages) and `RpcService` (exposes engine
  methods over RPC).
- `main.rs`: `a2all-engine` binary — runs a demo turn or serves the RPC
  daemon (`--serve`, `--db <path>`).
- `cli.rs`: `a2all-cli` binary — a thin JSON-RPC client for the daemon.

## Responsibilities
- Orchestrate agent harnesses and manage execution.
- Provide IPC endpoints and CLI control.
- Manage stateful connections and background services via tokio.
- Route turns by harness *instance* id, reading capabilities, not driver names.
