# a2all-harness — Subsystem Contract

This crate defines the universal `Harness` trait and all agent drivers.

## Responsibilities
- Provide the single `Harness` abstraction over native and ACP-compliant agents.
- Declare honest capabilities; never emulate a missing capability.
- Keep each driver isolated behind the trait so the engine reads capabilities, not driver names.

## Drivers
- `MockHarness`: deterministic in-memory driver for tests and offline mode.
- `ClaudeCodeDriver`: shells out to the `claude` CLI (`-p <prompt>
  --output-format stream-json`) and parses the NDJSON stream. Use
  `parse_stream_json` for the pure parsing logic. `ClaudeCodeConfig`
  controls binary path, cwd, model, and extra args.
