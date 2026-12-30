# a2all-plugin — Subsystem Contract

This crate provides user customization hooks for the a2all engine.

## Layout
- `lib.rs`: `Plugin` trait, `PluginContext`, `PluginRegistry`, and a
  built-in `LoggingPlugin`. Hooks run around each engine turn
  (`on_before_run` / `on_after_run`) plus `on_session_create`.

## Responsibilities
- Define the single plugin extension point: `Plugin` (`Send + Sync`).
- Invoke plugins in registration order through `PluginRegistry`.
- Keep plugins side-effect-free by default; built-in `LoggingPlugin`
  is for demonstration/testing only.

## Integration
The engine exposes `Engine::with_plugin` and calls the before/after run
hooks inside `Engine::run_turn`, passing a mutable context so plugins
can tag or inspect turn data without mutating core state directly.