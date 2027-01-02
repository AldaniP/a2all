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
- `context.rs`:
  - Token estimation (`estimate_tokens`, `estimate_message_tokens`), positive env
    parsing (`parse_positive_usize`, `env_usize`), and `apply_budget` trimming
    policy (preserves leading `system` messages—or the first message if none
    lead—and the most recent message, counting `system_prompt` and prompt tokens).
- `policy.rs`:
  - Permission-policy loading (`A2ALL_POLICY` inline JSON or file path, then
    `<config_dir>/policy.json`, else `default_policy`: workspace-confined, allow
    `read_file`, `ask` for `write_file`/`run_command`/`network`; invalid explicit
    policy fails closed to `ask` with no allow rules), `evaluate_tool_call` (redacts
    targets/reasons/tool names via both `a2all-plugin` and `redact_for_log`),
    `policy_mode_for_caps` (`"enforce"` iff driver declares `tool_interpose: true`,
    else `"audit_only"`), and approval/denial `TurnEvent::Progress` builders.
- `main.rs`: `a2all-engine` binary — initializes `tracing` via
  `a2all_engine::init_logging()` (`A2ALL_LOG`, default `info`, stderr) and runs
  a demo turn or serves the concurrent RPC daemon (`--serve`, `--db <path>`,
  `--socket <path>`, `-h`/`--help`; exits `2` on unknown flags or missing values)
  over a mode-`0600` Unix socket.
- `cli.rs`: `a2all-cli` binary — streaming JSON-RPC client and interactive
  `chat` REPL with Ctrl+C cancellation and unit-tested argument parsing.

## Responsibilities
- Orchestrate agent harnesses concurrently and manage execution/cancellation.
- Evaluate `ToolCall` events in `run_turn_stream` against the active
  `PermissionPolicy`, persisting secret-redacted `policy_audit` rows via
  `a2all-doc`. `Deny` cancels the turn with a `policy_denied` notice; `Ask`
  emits `approval_required` with an approval id and pauses until resolved via
  `approval.resolve` or session cancellation. Drivers without
  `tool_interpose: true` are reported honestly as `policy_mode: "audit_only"`
  (no emulated pre-execution blocking; subprocess CLIs run tools internally).
- Instrument turns with `tracing` `turn` spans (`session_id`, `turn_id`) and
  events for start, finish, cancel, error, provider errors, and token usage;
  redact credentials via `redact_for_log` and never log secrets or full prompts.
- Enforce configurable context budgets (`SessionSettings.context_budget_tokens`,
  `Engine::with_context_budget`, or `A2ALL_CONTEXT_BUDGET_TOKENS`), emitting a
  `TurnEvent::Progress { stage: "context_trimmed", .. }` notice and activity.
- Enforce optional per-turn guards for tool calls
  (`SessionSettings.max_steps`, `Engine::with_max_tool_calls`, or
  `A2ALL_MAX_TOOL_CALLS`) and reported total tokens
  (`Engine::with_max_turn_tokens` or `A2ALL_MAX_TURN_TOKENS`), cancelling the
  turn and emitting `step_limit` / `token_limit` notices.
- Route turns by harness *instance* id using honest declared capabilities;
  never emulate steering on drivers where `steer` is `false`.
- Redact raw `api_key` values in all RPC responses (`has_api_key`,
  `api_key_preview`).
- Persist sessions, messages (with attachment/turn metadata), activities,
  usage logs, and policy audit/approval rows via `a2all-doc`.
- Expose full RPC surface: `engine.{status,health}`,
  `harness.{list,configure}`, `approval.{list,resolve}`, `policy.audit`,
  `session.{create,list,search,messages,delete,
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
- `with_policy(policy)` — attach a `PermissionPolicy` to evaluate `ToolCall` events.
- `with_context_budget(tokens)` — override default context budget.
- `with_max_tool_calls(n)` — override per-turn tool-call limit.
- `with_max_turn_tokens(n)` — override per-turn reported token limit.