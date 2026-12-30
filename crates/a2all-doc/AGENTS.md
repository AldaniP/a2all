# a2all-doc — Subsystem Contract

This crate provides durable, SQLite-backed persistence for sessions and messages.

## Responsibilities
- Own the on-disk schema (sessions, messages) and migrations.
- Provide a safe, thread-safe handle (`DocStore`) over a single SQLite connection.
- Keep the public API ergonomic for the engine to drive crash-safe session state.
