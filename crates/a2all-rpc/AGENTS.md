# a2all-rpc — Subsystem Contract

This crate provides JSON-RPC 2.0 communication over Unix domain sockets for local IPC.

## Responsibilities
- Implement a lightweight (`tokio`, `serde`, `serde_json`, `thiserror`, `async-trait`, `tracing`) JSON-RPC server and client over Unix streams.
- Provide typed request, notification, response, and error envelopes with standard JSON-RPC 2.0 error codes.
- Define both `Service` (sequential, legacy) and `ConcurrentService` (concurrent per connection with streaming notifications via `StreamWriter`).
- Enable concurrent local daemon control (e.g. `session.cancel` while a streaming request runs) for CLI and UI clients.
- Emit `tracing` spans (`rpc_request` with `method`) and lifecycle/error events without logging raw request lines, `params`, or secrets.

## Protocol
- Newline-delimited JSON-RPC 2.0 messages over a Unix stream.
- `serve` / `handle_connection`: sequential request/response dispatch for `Service`.
- `serve_concurrent`: spawns one Tokio task per connection and a dedicated writer task per connection draining an unbounded queue so `Notification` messages sent via `StreamWriter` flush immediately ahead of the final `Response`.
- `Client`: assigns incrementing numeric request ids (`next_id`), provides `call_stream` to handle interleaved notifications, and `call` (which delegates to `call_stream` ignoring notifications).

## Policy & Approval RPC Contract
- `harness.list`: each entry now includes `policy_mode`: `"enforce"` when the driver declares capability `tool_interpose: true`, or `"audit_only"` otherwise. Drivers that run tools inside their own CLI (without `tool_interpose: true`) cannot block tool execution before the subprocess starts; for those drivers the engine honestly reports `"audit_only"`, still persists redacted audit rows, emits notices, pauses event forwarding on `Ask`, and signals turn cancellation on `Deny`/rejected approval.
- `approval.list` — params: `{ session_id?: number, include_resolved?: boolean, limit?: number }` (defaults: `include_resolved: false`, `limit: 100`, clamped `1..=1000`).
  - Returns: `{ "approvals": [PolicyAuditEntry, ...] }` (newest first; rows with `approval_id IS NOT NULL` only — use `policy.audit` for `allow`/`deny` rows).
  - `PolicyAuditEntry`: `{ id, approval_id?, session_id?, turn_id?, harness_id?, tool_name?, action_kind, target, decision ("allow"|"ask"|"deny"), reason?, rule_id?, policy_mode ("enforce"|"audit_only"), approval_status? ("pending"|"approved"|"denied"|"cancelled"), resolved_at?, timestamp_ms, created_at }` (`target`/`reason`/`tool_name` are secret-redacted).
- `approval.resolve` — params: `{ id: string, allow: boolean }`.
  - Returns: `{ "id": string, "allowed": boolean, "status": "approved" | "denied", "active": boolean, "entry": PolicyAuditEntry }` (`active` is `true` if a live paused turn was resumed/cancelled, `false` if only a stale DB row was resolved). Returns `-32602` (`INVALID_PARAMS`) if missing or already resolved.
- `policy.audit` — params: `{ session_id?: number, limit?: number }` (default `limit: 100`, clamped `1..=1000`).
  - Returns: `{ "entries": [PolicyAuditEntry, ...] }` (all audit rows, newest first).
- Streaming `turn.event` notifications emitted as `TurnEvent::Progress`:
  - `stage: "approval_required"`, `detail`: JSON string `{ id, session_id, turn_id, harness_id, tool_name, action_kind, target, reason, rule_id, policy_mode }`.
  - `stage: "approval_resolved"`, `detail`: JSON string `{ id, allowed, status ("approved"|"denied"|"cancelled"), policy_mode }`.
  - `stage: "policy_denied"`, `detail`: JSON string `{ tool_name, action_kind, target, reason, rule_id, policy_mode }`.
