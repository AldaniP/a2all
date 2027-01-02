# a2all-doc — Subsystem Contract

This crate provides durable, SQLite-backed persistence for sessions, messages, activities, and usage logs.

## Responsibilities
- Own the on-disk schema (`sessions`, `messages`, `activities`, `usage_logs`, `policy_audit`) with `PRAGMA foreign_keys = ON`.
- Run idempotent migrations in `DocStore::migrate` by inspecting `PRAGMA table_info(sessions)` and `PRAGMA table_info(messages)` before issuing `ALTER TABLE ... ADD COLUMN`, and backfilling `updated_at` from `created_at` where empty.
- Provide a safe, thread-safe handle (`DocStore`) over a single SQLite connection, emitting `tracing` events for store open, session lifecycle, usage recording, and policy audits (never logging secrets or raw SQL error strings).

## Key Types
- `Session` (includes `pinned`, `archived`, `trashed_at`, `created_at`, `updated_at`, `model`, `temperature`, `max_tokens`, `system_prompt`, `context_budget_tokens`, `max_steps`)
- `StoredMessage` (includes `metadata: Option<serde_json::Value>`)
- `SessionFilter` (`Active`, `Pinned`, `Archived`, `Trash`, `All`)
- `SessionSearchHit`, `HarnessUsage`, `ModelUsage`, `UsageSummary`, `DbStats`, `ExportedSession`
- `PolicyAuditEntry`, `NewPolicyAuditEntry` (redacted permission-policy audit and approval rows)

## Key Methods on `DocStore`
- Lifecycle & settings: `create_session`, `list_sessions`, `list_sessions_filtered`, `get_session`, `delete_session`, `rename_session`, `set_session_pinned`, `set_session_archived`, `trash_session`, `restore_session`, `empty_trash`, `duplicate_session`, `update_session_settings`
- Messages & export/search: `append_message`, `append_message_with_meta`, `list_messages`, `delete_messages_from_seq`, `delete_last_assistant_message`, `export_session`, `search_sessions`
- Observability & policy audit: `append_activity`, `finish_turn_activities`, `list_activities`, `record_usage`, `usage_summary`, `db_stats`, `append_policy_audit`, `resolve_policy_approval`, `cancel_pending_approvals_for_turn`, `list_approvals`, `list_policy_audit`
