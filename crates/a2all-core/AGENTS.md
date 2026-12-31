# a2all-core — Subsystem Contract

This crate defines shared interfaces, errors, and common types across all a2all modules.

## Responsibilities
- Define the core `Error` and `Result` types.
- Provide data models for agent messages, capabilities, attachments, token usage, routing policies, turn options, provider health, activities, streaming turn events, and session settings.
- Maintain minimal external dependencies (`thiserror`, `serde`, `serde_json` only).

## Key Types
- `Error`, `Result<T>`, `Message`, `HarnessCapability`, `run_harness_check()`
- `Attachment`, `TokenUsage`, `RoutingPolicy`, `TurnOptions`
- `HealthStatus`, `ProviderHealth`
- `ActivityKind` (with `as_str`, `Display`, `FromStr`), `ActivityEntry`
- `TurnEvent` (tagged with `type`, `snake_case`)
- `SessionSettings` (includes optional `context_budget_tokens` and `max_steps`, `serde(default, skip_serializing_if = "Option::is_none")`)
