# a2all-plugin — Subsystem Contract

This crate provides user customization hooks for the a2all engine.

## Layout
- `lib.rs`: `Plugin` trait, `PluginContext`, `PluginRegistry`, and a built-in `LoggingPlugin`. Hooks run around each engine turn (`on_before_run` / `on_after_run`), on session creation (`on_session_create`), and for streaming turn events (`on_turn_event`).

## Responsibilities
- Define the single plugin extension point: `Plugin` (`Send + Sync`).
- Invoke plugins in registration order through `PluginRegistry`, including `on_turn_event(&self, ctx: &PluginContext, event: &a2all_core::TurnEvent)`.
- Keep plugins side-effect-free by default; built-in `LoggingPlugin` is for demonstration/testing only.

## Integration
The engine exposes `Engine::with_plugin` and calls the before/after run hooks inside `Engine::run_turn`, passing a mutable context so plugins can tag or inspect turn data without mutating core state directly. Streaming turns invoke `PluginRegistry::on_turn_event` with an immutable `&PluginContext` and `&a2all_core::TurnEvent`.

## Permission policy (optional)
`permission` module: `PermissionPolicy` (rules allow/ask/deny over `ActionKind` write_file/read_file/run_command/network with glob patterns; first match wins, default `ask`), loaded via `PermissionPolicy::from_json` (`{"workspace_root","default","rules":[{id,kind,pattern,effect,reason}]}`). Built-in guards run before rules and cannot be overridden: command denylist (`rm -rf /`, `curl|sh`, mkfs, fork bomb...) and workspace confinement (rejects `..`, canonicalizes, denies symlink escapes). `redact_secrets(&str)` masks keys/bearer tokens/`sk-...`. `AuditRecord {action, decision, timestamp_ms, rule_id}` is serde-serializable (targets are redacted) for persistence.

Engine wiring: `registry.register(Box::new(PermissionPlugin::new(policy)))` (use `Arc` + a wrapper if you need to keep a handle). The plugin audits `ToolCall` turn events and optionally redacts prompts (`with_prompt_redaction`). Hooks are observe-only, so to *enforce*, the engine/harness should call `PermissionPlugin::check(&Action)` (or `action_from_tool_call`) before executing a tool and honor `Decision`; drain records with `drain_audit()` to persist them.
