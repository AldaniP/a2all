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
- `MockHarness` (`run`, `stream`, `cancel`, `tools`; `steer: false`): deterministic in-memory driver for tests and offline mode. `run_stream` streams word-by-word `Delta`s, honors `cancel`, estimates `Usage`, and emits sample `ToolCall`, `ToolResult`, `Command`, and `Diff` events when the prompt contains `/tools` or `/demo`.
- `SteerableMockHarness` (`run`, `stream`, `cancel`, `steer: true`): in-memory driver with an active turn steer channel (`tokio::sync::Mutex<Option<mpsc::UnboundedSender<Message>>>`). Mid-turn `steer()` calls emit `TurnEvent::Steered` and incorporate the steered instruction into the streamed output.
- `ClaudeCodeDriver` (`run`, `stream`, `cancel`, `tools`, `model_controls`, `sandbox`; `steer: false`): shells out to the `claude` CLI with `-p <prompt> --output-format stream-json --verbose`, supporting `--model` and `--append-system-prompt` via `build_args_with_options`. `parse_stream_event` maps `stream_event`/`content_block_delta`, `assistant` (text/thinking/tool_use + `Bash`->`Command`, `Edit`/`Write`/`MultiEdit`->`Diff`), `user` (`tool_result`), `system`, and `result` (`usage` summing `input_tokens` + cache tokens) into `TurnEvent`s. `run_stream` avoids duplicating deltas across `content_block_delta`, `assistant`, and `result`, reads stdout via `proc::read_line_bounded` (skipping lines exceeding `MAX_LINE_BYTES` without buffering them), kills/reaps the whole process group on cancel/timeout/drop/read-error, and enforces a wall-clock turn timeout (`A2ALL_TURN_TIMEOUT_SECS`, default 1800, `0` disables). Supports optional `.with_sandbox(SandboxConfig)` (default off unless `A2ALL_SANDBOX=1`); `sandbox` capability is `true` only when requested and enforced by Linux Landlock. `parse_stream_json` is preserved for non-streaming callers. `health()` checks `find_executable(&self.config.binary)`.
- `AcpDriver` (`run`, `stream`, `cancel`, `tools`, `sandbox`; `steer: false`): speaks newline-delimited JSON-RPC 2.0 ACP (`initialize` -> `session/new` -> `session/prompt`) over subprocess stdio, using `proc::read_line_bounded` (rejecting lines exceeding `MAX_LINE_BYTES` as `AcpError::Malformed`). `drive_session_stream` emits live `Delta` (`agent_message_chunk`), `Thinking` (`agent_thought_chunk`), `ToolCall`/`Command`/`Diff` (`tool_call`), `ToolResult`/`Progress` (`tool_call_update`/`plan`), and sends `session/cancel` before cleanup on cancel. `run` and `run_stream` spawn in a new process group, kill/reap the whole group on cancel/timeout/drop, and support optional `.with_sandbox(SandboxConfig)` (default off unless `A2ALL_SANDBOX=1`; `AcpConfig.env` entries are applied verbatim after scrubbing). `drive_session` delegates to `drive_session_stream`. `health()` checks `find_executable(&self.config.command)`.
- `OpenAiCompatibleDriver` (`run`, `stream`, `cancel`, `tools`, `model_controls`; `steer: false`): HTTP driver for OpenAI-compatible gateways (`{base_url}/chat/completions`, `{base_url}/models`). Loads custom CA bundles from `SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`, or `CURL_CA_BUNDLE` (via `Certificate::from_pem_bundle`) for `rustls-tls` and walks `Error::source()` in transport error messages. `OpenAiCompatibleConfig` holds `base_url`, `api_key`, `model`, `temperature`, `max_tokens`, and `system_prompt` (`new(base_url, api_key, model)` sets optional fields to `None`). `build_messages` formats system prompt, prior `history`, and current `prompt` with attachments. `run_stream` sends `stream: true` with `stream_options.include_usage = true`, parses chunk-buffered SSE (8 MiB max line guard, UTF-8 splits, `delta.content`, `delta.reasoning_content`/`delta.reasoning`, indexed `delta.tool_calls`, `usage`, and `[DONE]`) with a non-SSE `application/json` fallback, and stops promptly on cancel. `fetch_models()` queries `GET /models` (filtering out entries with `available: false`), and `health()` validates API key presence and probes `GET /models` with a 5s timeout.

## Subprocess Helpers (`src/proc.rs`)
- `configure_group(cmd)`: puts spawned children into their own process group on Unix (`process_group(0)`).
- `GroupGuard`: RAII guard that `SIGKILL`s the child's process group on drop unless disarmed after normal reap (`disarm()`), paired with `kill_and_reap(&mut guard, &mut child)` for cancel/timeout/error teardown.
- `read_line_bounded(reader, buf, max)` / `MAX_LINE_BYTES` (8 MiB): reads one `\n`-terminated line without buffering past `max`, returning `BoundedLine::{Eof, Line, TooLong}` and discarding oversized line remainders.

## Execution Sandbox (`src/sandbox.rs`)
- `SandboxConfig` (off by default; enabled via `.with_sandbox(...)` on `ClaudeCodeDriver`/`AcpDriver` or `A2ALL_SANDBOX=1`; leaves `ClaudeCodeConfig`/`AcpConfig` unchanged) and `ResourceLimits` (`RLIMIT_CPU`=300s, `RLIMIT_NOFILE`=4096, `RLIMIT_AS`=8 GiB, clamped to inherited hard limits).
- Environment scrubbing (all platforms): keeps only `PATH`, `HOME`, `LANG`, plus `env_allowlist`; never inherits secret-like names (`*_KEY`, `*_TOKEN`, `*_SECRET`, `*_PASSWORD`, `*_PASSWD`, `*_CREDENTIAL(S)`, or bare equivalents) from the parent; injects `env_extra` and driver-level `AcpConfig.env` verbatim after scrubbing.
- Linux Landlock (`landlock` crate 0.4, `#[cfg(target_os = "linux")]`): rulesets are built in the parent process (`ABI::V3` FS rights: read-only `/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/etc`, `/opt`, `/proc`, executable path, `extra_ro_paths`; rw device files `/dev/{null,zero,urandom,random,full}`; read-write `cwd`/workspace, optional `tmp`, `extra_rw_paths`; optional `deny_network` via `AccessNet::from_all(ABI::V10)` with `BestEffort`) and applied in `pre_exec` with no allocations or logging. Degrades honestly with a `tracing::warn!` and `sandbox: false` capability when the kernel lacks Landlock support (`ENOSYS`/`EOPNOTSUPP`). On macOS and other non-Linux targets, Landlock and rlimits are no-ops and `sandbox` reports `false`.

## Contract Tests (`tests/contract.rs`)
- Shared Unix suite run against offline drivers (`MockHarness`, `SteerableMockHarness`, and `ClaudeCodeDriver`/`AcpDriver` via fake shell scripts) covering honest capabilities (including `sandbox`), exactly-once `Completed`/`Cancelled` terminal events, cancel/timeout/drop process-group kill (verifying grandchildren die), malformed and oversized (>8 MiB) stdout lines, mid-stream child death returning `Err`, subprocess env scrubbing, Linux rlimits, and Landlock write isolation (gracefully skipped when the host kernel lacks Landlock).
