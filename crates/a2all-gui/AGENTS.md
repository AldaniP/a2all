# a2all-gui — Subsystem Contract

This crate is the modern web dashboard for the a2all engine.

## Layout
- `src/lib.rs`: axum router (`router`, `serve`) + shared-token auth middleware.
- `src/api.rs`: JSON endpoints (`/api/status`, `/harnesses`, `/sessions`,
  `/sessions/{id}/messages`, `/run`) backed by the engine's JSON-RPC client.
- `src/fallback.rs`: serves the embedded SPA for client-side routes.
- `src/main.rs`: `a2all-gui` binary — binds a TCP socket, connects to the
  engine daemon over its Unix socket.
- `dist/index.html`: the single-page app (modern dark UI, responsive).

## Responsibilities
- Provide a modern, responsive browser UI for sessions, harnesses, and turns.
- Talk to the engine exclusively through its JSON-RPC socket (no direct
  DB access) so the daemon remains the single source of truth.
- Keep the GUI optional: `a2all-engine` and `a2all-cli` work without it.

## Integration
Run `a2all-engine --serve --db <path>` first, then `a2all-gui --rpc
<socket>` and open the printed URL. Set `A2ALL_GUI_TOKEN` to gate access.