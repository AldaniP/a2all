# a2all (Agent To All) — Root Contract

This repository is the source of truth for the a2all AI harness.

## Core Contract
- Agents must follow the DOX documentation hierarchy defined in this repo.
- Every crate must have its own AGENTS.md.
- Structural edits to Rust code MUST use `ast-grep` to ensure safety.
- All code must be performant and safe (Rust-first approach).

## Workspace Structure
- `crates/a2all-core`: Shared traits, types, and logic.
- `crates/a2all-engine`: Daemon backend.
