# a2all-harness — Subsystem Contract

This crate defines the universal `Harness` trait and all agent drivers.

## Responsibilities
- Provide the single `Harness` abstraction over native and ACP-compliant agents.
- Declare honest capabilities; never emulate a missing capability.
- Keep each driver isolated behind the trait so the engine reads capabilities, not driver names.
