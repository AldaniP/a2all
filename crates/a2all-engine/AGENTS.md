# a2all-engine — Subsystem Contract

This crate is the daemon backend of the a2all system.

## Layout
- `lib.rs`: `Engine` runtime (owns harnesses + plugins + doc store, routes
  turns by harness id, fires plugin hooks around each turn, persists both
  messages) and `RpcService` (exposes engine methods over RPC).
- `main.rs`: `a2all-engine` binary — runs a demo turn or serves the RPC
  daemon (`--serve`, `--db <path>`).
- `cli.rs`: `a2all-cli` binary — a thin JSON-RPC client for the daemon.

## Responsibilities
- Orchestrate agent harnesses and manage execution.
- Provide IPC endpoints and CLI control.
- Manage stateful connections and background services via tokio.
- Route turns by harness *instance* id, reading capabilities, not driver names.

## Harness builders
- `with_mock(id)` — offline deterministic driver.
- `with_claude_code(id, cfg)` — Claude Code `stream-json` driver.
- `with_acp(id, cfg)` — ACP agent driver (JSON-RPC over stdio).
- `with_plugin(Box<dyn Plugin>)` — extension hooks registered before turns.