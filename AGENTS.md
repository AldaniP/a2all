# a2all (Agent To All) — Root Contract

This repository is the source of truth for the a2all AI harness.

## Core Contract
- Agents must follow the DOX documentation hierarchy defined in this repo.
- Every crate must have its own AGENTS.md.
- Structural edits to Rust code MUST use `ast-grep` to ensure safety.
- All code must be performant and safe (Rust-first approach).
- The `Harness` trait is the single control point for every agent driver.
  Drivers declare capabilities honestly (no emulated features) and are
  routed by instance id, never by driver kind.

## Workspace Structure
- `crates/a2all-core`: Shared types, errors, and common logic.
- `crates/a2all-harness`: The universal `Harness` trait and all agent drivers.
- `crates/a2all-doc`: Durable SQLite persistence for sessions, messages, activities, and usage logs.
- `crates/a2all-rpc`: JSON-RPC 2.0 transport over Unix domain sockets.
- `crates/a2all-plugin`: Plugin hooks and registry for engine customization.
- `crates/a2all-engine`: Daemon backend (engine runtime + RPC service + CLI).
- `crates/a2all-gui`: Minimalist 2-view web GUI (`Workspace` + `Pengaturan`) on top of the RPC daemon.

## Roadmap
- [x] Core types, harness trait, SQLite doc store, engine turn loop.
- [x] JSON-RPC daemon over Unix socket + `a2all-cli` client.
- [x] Claude Code driver (`stream-json`) with pure parser + tests.
- [x] ACP driver (JSON-RPC session core + stdio adapter).
- [x] Plugin system (registry + hooks wired into engine turns).
- [x] Simplified 2-view web GUI (`Workspace` + `Pengaturan`) and macOS app bundle on top of the RPC daemon.
