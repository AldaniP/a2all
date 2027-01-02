# a2all-gui — Subsystem Contract

This crate is the minimalist web dashboard for the a2all engine.

## Layout
- `src/lib.rs`: axum router (`router`, `serve`) + `A2ALL_GUI_TOKEN` bearer auth middleware for `/api/*`.
- `src/api.rs`: HTTP/SSE endpoints backed by per-request `a2all-rpc` Unix socket connections, safe workspace file browsing/attachment reads, provider config sanitization, SemVer update checks (`is_newer_version`), and integration tests.
- `src/main.rs`: `a2all-gui` binary (`--addr`, `--rpc`, `--workspace`); starts in recovery mode even if the engine socket is unreachable at boot.
- `dist/index.html`: embedded single-page app served at `/` with **2 views**:
  - `Workspace` (`#viewWorkspace`, `⌘1`): thread sidebar, chat stream with XSS-safe Markdown + collapsible thinking/tool traces, clean composer (no mockup modes), and default-hidden right panel (`#inspectorPanel`, toggled via `#toggleInspectorBtn` / `⌘B`) with **Diff** and **Berkas** tabs only.
  - `Pengaturan` (`#viewSettings`, `⌘2`): Provider API CRUD/test/model picker, real registered Agen & Driver table + collapsible Claude Code / ACP forms, Diagnostics + Reconnect, Token Usage, and Update Check.
  - Preserves accessible focus-visible / focus-within rings, `aria-label`s, `role="alert"` on error banner, `prefers-reduced-motion`, and `window.a2allHost.dispatch` bridge compatibility for macOS.
- `dist/assets/fonts/*.woff2` (+ `OFL-*.txt` licenses): bundled latin-subset Inter (400–700 variable), JetBrains Mono (400–500 variable), Space Grotesk (700); served publicly at `GET /assets/font-{inter,jetbrains-mono,space-grotesk}-latin.woff2` as `font/woff2` with `public, max-age=31536000, immutable`. No Google Fonts CDN dependency.
- `dist/assets/*.svg`: 9 verbatim Figma SVG icons embedded via `include_str!` and served publicly at `GET /assets/{name}` (`nav-grid*.svg`, `nav-link*.svg`, `icon-search.svg`, `icon-shield.svg`, `icon-wifi.svg`, `icon-menu.svg`, `status-running.svg`).

## HTTP / SSE Endpoints (under `/api/*`)
All error responses return JSON `{ "error": "...", "code"?: <rpc_code> }`.

### Status, Health & Recovery
- `GET /api/status` → `engine.status` (`{ version, harnesses, sessions, active_turns }`)
- `GET /api/health` → always HTTP 200; merges `gui` (including `workspace_name` and `workspace_path`) + `socket` diagnostics into `engine.health`, or returns `overall: "offline"` / `"degraded"` with remediation when unreachable or timing out.
- `POST /api/health/reconnect` → best-effort re-syncs legacy flat `~/.a2all/provider.json` when the engine has no configured providers, then returns fresh health JSON.
- `POST /api/health/test-provider` → `provider.test`

### Harnesses
- `GET /api/harnesses` → `harness.list`
- `POST /api/harnesses/configure` → `harness.configure`

### Sessions
- `GET /api/sessions?filter=...&q=...&harness_id=...` → `session.search` when `q` is non-empty, else `session.list`
- `POST /api/sessions` → `session.create`
- `PATCH /api/sessions/{id}` → dispatches `session.rename`, `session.pin`, `session.archive`, and/or `session.update_settings`
- `DELETE /api/sessions/trash` → `session.empty_trash`
- `DELETE /api/sessions/{id}` → `session.delete`
- `POST /api/sessions/{id}/trash` → `session.trash`
- `POST /api/sessions/{id}/restore` → `session.restore`
- `POST /api/sessions/{id}/duplicate` → `session.duplicate`
- `GET /api/sessions/{id}/export?format=markdown|json` → `session.export`
- `GET /api/sessions/{id}/messages` → `session.messages`
- `POST /api/sessions/{id}/cancel` → `session.cancel`
- `POST /api/sessions/{id}/steer` → `session.steer` (passes through structured 400 error when unsupported)
- `POST /api/sessions/{id}/regenerate` → `session.regenerate`
- `POST /api/sessions/{id}/resend` → `session.resend`

### Turn Execution & Streaming
- `POST /api/run` → `run.turn`
- `POST /api/run/stream` → SSE (`text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`) forwarding every `"turn.event"` notification.

### Activities, Workspace & Attachments
- `GET /api/activities?session_id=...&kind=...&limit=...` → `activity.list`
- `GET /api/workspace/files?q=...&limit=...` → walks `workspace_root` (max depth 6, max limit 200, skips `.git`, `target`, `node_modules`, `build`, `dist`, `.next`, hidden files unless matched by `q`, ignores symlinks)
- `POST /api/attachments/read` → strict path-traversal guard (rejects absolute paths, `..`, symlink escapes outside canonical `workspace_root`, binary files, and files > 256 KB); returns `a2all_core::Attachment`

### Providers, Usage & Updates
- `GET /api/provider`, `POST /api/provider`, `DELETE /api/provider?id=...` → primary provider status merged with `provider.list`, optional `api_key` on update, `0600` persistence for legacy flat `~/.a2all/provider.json`, raw `api_key` stripped from all HTTP responses
- `GET /api/providers` → `provider.list` (sanitized)
- `GET /api/providers/models?id=...` → `provider.models`
- `GET /api/providers/usage?session_id=...` → `provider.usage`
- `GET /api/updates/check` → always HTTP 200; queries `https://api.github.com/repos/<A2ALL_UPDATE_REPO>/releases/latest` (default `AldaniP/a2all`, 6s timeout) with SemVer 2.0 `is_newer_version` comparison

## Responsibilities
- Talk to the engine exclusively over its JSON-RPC Unix socket (no direct DB access).
- Open RPC connections per request so streaming turns never contend with control calls and daemon restarts recover automatically.
- Keep `a2all-gui` dependency-lean (`a2all-core`, `a2all-rpc`, `axum`, `futures-util`, `reqwest`, `serde`, `serde_json`, `tokio`).

## Integration
Run `a2all-engine --serve --db <path>` and `a2all-gui --rpc <socket> --workspace <dir>`. Binding a non-loopback `--addr` is refused unless `A2ALL_GUI_TOKEN` is set. Set `A2ALL_GUI_TOKEN` to gate `/api/*` with bearer auth (`Authorization: Bearer <token>`), `A2ALL_APP_VERSION` to report the macOS bundle version, and `A2ALL_UPDATE_REPO` to override the GitHub release repository.