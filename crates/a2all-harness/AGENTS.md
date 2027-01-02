# a2all-harness — Subsystem Contract

This crate defines the universal `Harness` trait and all agent drivers.

## Responsibilities
- Provide the single `Harness` abstraction over native, subprocess, and HTTP-compatible agents.
- Declare honest capabilities (`run`, `stream`, `cancel`, `tools`, `model_controls`, `steer`); never emulate a missing capability.
- Keep each driver isolated behind the trait so the engine reads capabilities, not driver names.
- Stream structured `a2all_core::TurnEvent`s via `Harness::run_stream` and honor cooperative cancellation (`watch::Receiver<bool>`).

## Core API (`src/lib.rs`)
- `Harness` trait:
  - `id(&self) -> &str`, `name(&self) -> &str`
  - `capabilities(&self) -> Result<Vec<HarnessCapability>>`
  - `run(&self, prompt: Message) -> Result<Message>`
  - `run_stream(&self, ctx: RunContext) -> Result<TurnOutput>` (default emits `Progress`, delegates to `run`, emits `Delta` + `Completed`)
  - `cancel(&self, _turn_id: &str) -> Result<()>`
  - `steer(&self, prompt: Message) -> Result<()>` (default returns an error; never emulated)
  - `health(&self) -> ProviderHealth` (default returns `HealthStatus::Healthy`)
  - `default_model(&self) -> Option<String>`
  - `fetch_models(&self) -> Result<Vec<String>>`
- `RunContext` (`turn_id`, `session_id`, `prompt`, `history`, `options`, `events`, `cancel`) and `TurnOutput` (`message`, `usage`, `cancelled`).
- Helpers:
  - `format_prompt_with_attachments(prompt, attachments)` — appends attachment headers/fenced contents (with safe dynamic backtick fences), returning `prompt` unchanged when empty.
  - `find_executable(cmd)` — resolves explicit paths or searches `PATH` for an executable file (`mode & 0o111 != 0` on Unix).

## Drivers
- `MockHarness` (`run`, `stream`, `cancel`, `tools`; `steer: false`): deterministic in-memory driver for tests and offline mode.
- `SteerableMockHarness` (`run`, `stream`, `cancel`, `steer: true`): in-memory driver with mid-turn `steer()` support.
- `ClaudeCodeDriver` (`run`, `stream`, `cancel`, `tools`, `model_controls`; `steer: false`): shells out to `claude` CLI with `-p <prompt> --output-format stream-json --verbose`, bounded stdout reading (`proc::read_line_bounded`), process-group kill on cancel/timeout/drop, and wall-clock timeout (`A2ALL_TURN_TIMEOUT_SECS`, default 1800, `0` disables).
- `AcpDriver` (`run`, `stream`, `cancel`, `tools`; `steer: false`): speaks newline-delimited JSON-RPC 2.0 ACP over subprocess stdio with bounded line reading and process-group kill on cancel/timeout/drop.
- `OpenAiCompatibleDriver` (`run`, `stream`, `cancel`, `tools`, `model_controls`; `steer: false`): HTTP driver for OpenAI-compatible gateways (`{base_url}/chat/completions`, `{base_url}/models`). Loads custom CA bundles from `SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`, or `CURL_CA_BUNDLE` (via `Certificate::from_pem_bundle`), walks `Error::source()` in transport error messages, filters `available: false` models, parses SSE (8 MiB line cap, `delta.reasoning_content`/`delta.reasoning`, indexed `tool_calls`, `usage`, `[DONE]`) with non-SSE JSON fallback.

## Subprocess Helpers (`src/proc.rs`)
- `configure_group(cmd)`: puts spawned children into their own process group on Unix (`process_group(0)`).
- `GroupGuard`: RAII guard that `SIGKILL`s the child's process group on drop unless disarmed after normal reap (`disarm()`), paired with `kill_and_reap(&mut guard, &mut child)`.
- `read_line_bounded(reader, buf, max)` / `MAX_LINE_BYTES` (8 MiB).

## Contract Tests (`tests/contract.rs`)
- Shared Unix suite run against `MockHarness`, `SteerableMockHarness`, `ClaudeCodeDriver`, and `AcpDriver` (via fake shell scripts) covering honest capabilities, exactly-once `Completed`/`Cancelled`, cancel/timeout/drop process-group kill, malformed and oversized (>8 MiB) stdout lines, and mid-stream child death returning `Err`.
