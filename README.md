# a2all

**a2all** is a local-first agent harness and native macOS desktop app for orchestrating AI agent turns over JSON-RPC.

It separates responsibilities into a core runtime, durable SQLite session store, Unix-socket JSON-RPC transport, agent drivers, plugins, engine daemon, Axum web dashboard, and native AppKit/WKWebView shell.

## Features

### Agent Runtime & Streaming
- Universal `Harness` abstraction with honest capability declarations across drivers
- Mock, Claude Code (`stream-json`), ACP (stdio JSON-RPC), and OpenAI-compatible/FreeLLMAPI drivers
- Dynamic Claude and ACP harness registration with provider health checks
- Real-time streaming over SSE backed by concurrent Unix-socket JSON-RPC notifications
- Mid-turn controls: stop/cancel, steer, regenerate, and resend
- Per-session and per-turn model controls (model, temperature, max tokens, system prompt)
- Provider usage tracking, token/latency logs, and configurable routing policies (`manual`, `default_provider`, `priority_fallback`)

### Workspace & UI
- 4 rail views: **Threads** (`⌘1`), **Harnesses** (`⌘2`), **Activity** (`⌘3`), and **Settings** (`⌘4`)
- Live tool/activity feed capturing progress, tool calls/results, commands, diffs, usage, steering, and cancellations
- Thread management: create, rename, pin, archive, trash/restore, empty trash, duplicate, and export (`markdown`/`json`)
- Full-text thread search & command palette (`⌘K`)
- File attachments via native macOS file picker or browser upload (UTF-8 text files up to 256 KB)
- Rich assistant rendering with Markdown, Mermaid diagrams, and LaTeX math
- Optional GUI bearer-token authentication (`A2ALL_GUI_TOKEN`)

### Native macOS Shell
- AppKit + `WKWebView` host targeting macOS 13.0+ with native menus (`a2all`, `File`, `Edit`, `View`, `Backend`, `Window`, `Help`)
- Menu bar status tray displaying live engine health (`Engine: Live` / `Engine: Offline` / `Engine: Starting…`) with quick actions
- Native clipboard, external-link validation, file picker, and diagnostics bridge (`a2allNative`)
- Supervised `a2all-engine` and `a2all-gui` lifecycle with crash logging and one-click restart
- Automatic & interactive GitHub Releases updater with SemVer comparison and `CryptoKit` SHA-256 verification against `SHA256SUMS.txt`

## Workspace

| Crate | Responsibility |
| --- | --- |
| `a2all-core` | Shared types, events, attachments, usage, health, and errors |
| `a2all-harness` | `Harness` trait and agent drivers |
| `a2all-doc` | SQLite persistence for sessions, messages, activities, and usage logs |
| `a2all-rpc` | Concurrent Unix-socket JSON-RPC 2.0 client/server with streaming notifications |
| `a2all-plugin` | Plugin registry and lifecycle hooks (`on_turn_event`, etc.) |
| `a2all-engine` | Engine runtime, daemon (`a2all-engine`), and CLI client (`a2all-cli`) |
| `a2all-gui` | Axum HTTP/SSE API (`a2all-gui`) and embedded SPA |

## Requirements

- Rust and Cargo (stable)
- macOS 13.0+ and Xcode Command Line Tools for the native macOS wrapper and DMG builds
- Python 3 (stdlib only) for generating app icon and DMG background assets
- Optional: Claude Code, ACP agent binary, or an OpenAI-compatible provider endpoint

## Build & Test

```bash
cargo build --workspace
cargo test --workspace
```

## Run Locally

Start the engine daemon:

```bash
cargo run -p a2all-engine --bin a2all-engine -- --serve --db ~/.a2all/a2all.db
```

Start the GUI server in another terminal:

```bash
cargo run -p a2all-gui -- --rpc ~/.a2all/a2all.sock --addr 127.0.0.1:4173
```

Open `http://127.0.0.1:4173`.

### CLI Usage (`a2all-cli`)

`a2all-cli` ships inside the `a2all-engine` crate (and is bundled in `a2all.app/Contents/MacOS/a2all-cli`):

```bash
a2all-cli [--socket <path>] [--harness <id>] <command> [args]

commands:
  status                    engine status
  harnesses                 list registered harnesses
  sessions                  list sessions
  new-session [title]       create a session
  messages <session-id>     list messages in a session
  run <prompt...>           run a turn on the engine
```

## Optional Provider Configuration

Copy `.env.example` to `.env` and set provider values when launching the engine, or configure them directly in **Settings** (`⌘4`).

Provider keys entered in the UI are stored locally in `~/.a2all/provider.json`. They are never bundled into DMGs or committed to Git.

## Releases

Each GitHub Release publishes only the essential assets:

- `a2all-macos-universal.dmg` (macOS Universal — Apple Silicon & Intel)
- `a2all-linux-x86_64.tar.gz` (Linux `x86_64` binaries: `a2all-engine`, `a2all-gui`, `a2all-cli`)
- `SHA256SUMS.txt` (SHA-256 checksums for verifying downloads)

1. Open the [Releases](https://github.com/AldaniP/a2all/releases) page (or Actions workflow artifacts).
2. Download the file for your platform (optionally verify against `SHA256SUMS.txt`).
3. On macOS, open the DMG and drag **a2all** into **Applications**.
4. Launch **a2all** and configure your provider under **Settings**.

To build locally:

```bash
./scripts/build_macos.sh                                    # Universal DMG
RUST_TARGET=aarch64-apple-darwin ./scripts/build_macos.sh   # Apple Silicon DMG
RUST_TARGET=x86_64-apple-darwin ./scripts/build_macos.sh    # Intel DMG
```

See [docs/RELEASE.md](docs/RELEASE.md) for auto-release versioning, Developer ID signing, notarization secrets, `SHA256SUMS.txt` format, Gatekeeper notes, and troubleshooting.

## Security

- GUI auth is disabled unless `A2ALL_GUI_TOKEN` is set.
- External links in the macOS wrapper are validated to `http`/`https` schemes before opening in the default browser.
- Auto-updates verify SHA-256 digests against `SHA256SUMS.txt` when present.
- Diagnostics copy never reads or prints `.env`, API keys, or `~/.a2all/provider.json`.
- Runtime databases, Unix sockets, and logs live outside the source tree under `~/.a2all`.

## License

MIT
