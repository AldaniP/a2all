# a2all-engine — Subsystem Contract

This crate is the daemon backend and CLI client of the a2all system.

## Layout
- `lib.rs`:
  - `Engine` runtime with interior mutability (`std::sync::RwLock` for harnesses,
    providers, routing, cached health, disabled set; `tokio::sync::RwLock` for
    `active_turns`), configurable `config_dir` (defaults to `~/.a2all`),
    smart `preferred_harness_id()` routing, atomic `provider.json` (mode `0600`
    on Unix; legacy single-provider + multi-provider schemas) and
    `harnesses.json` persistence, `run_turn` / `run_turn_with_options`,
    `run_turn_stream` (with activity & usage persistence, plugin `on_turn_event`,
    and `PriorityFallback` retry on non-cancel error), `cancel_session`, and
    capability-gated `steer_session`.
  - `build_daemon_engine(store)` (and `build_daemon_engine_with_config_dir`):
    loads configured OpenAI-compatible providers (`provider.json`,
    `FREELLMAPI_*` / `OPENAI_*` env, macOS FreeLLMAPI SQLite DB), always
    registers `claude-code`, `acp`, and `engine-mock` without blocking startup
    on external HTTP probes.
  - `RpcService`: implements both `a2all_rpc::ConcurrentService` (for
    concurrent streaming + mid-turn cancel/steer) and legacy `a2all_rpc::Service`
    (delegating with `StreamWriter::noop()`).
- `main.rs`: `a2all-engine` binary — runs a demo turn or serves the concurrent
  RPC daemon (`--serve`, `--db <path>`) over a mode-`0600` Unix socket.
- `cli.rs`: `a2all-cli` binary — streaming JSON-RPC client and interactive
  `chat` REPL with Ctrl+C cancellation and unit-tested argument parsing.

## Responsibilities
- Orchestrate agent harnesses concurrently and manage execution/cancellation.
- Route turns by harness *instance* id using honest declared capabilities;
  never emulate steering on drivers where `steer` is `false`.
- Redact raw `api_key` values in all RPC responses (`has_api_key`,
  `api_key_preview`).
- Persist sessions, messages (with attachment/turn metadata), activities, and
  usage logs via `a2all-doc`.
- Expose full RPC surface: `engine.{status,health}`,
  `harness.{list,configure}`, `session.{create,list,search,messages,delete,
  rename,pin,archive,trash,restore,empty_trash,duplicate,update_settings,
  export,active,cancel,steer,regenerate,resend}`, `run.{turn,stream}`,
  `activity.list`, and
  `provider.{list,configure,clear,models,test,usage,routing.get,routing.set}`.

## Harness builders
- `with_mock(id)` — offline deterministic driver.
- `with_claude_code(id, cfg)` — Claude Code `stream-json` driver.
- `with_acp(id, cfg)` — ACP agent driver (JSON-RPC over stdio).
- `with_openai_compatible(id, cfg)` — OpenAI-compatible HTTP driver.
- `register_arc(Arc<dyn Harness>)` — register a shared harness handle.
- `with_plugin(Box<dyn Plugin>)` — extension hooks registered before turns.
- `with_config_dir(dir)` — override config persistence directory (used in tests).