# a2all

**a2all** is a local-first agent harness and macOS GUI for orchestrating AI agent turns over JSON-RPC.

It separates responsibilities into a core runtime, durable session store, Unix-socket RPC transport, agent drivers, plugins, engine daemon, and native GUI shell.

## Features

- Universal `Harness` abstraction for native and ACP-style agents
- Mock, Claude Code, ACP, and OpenAI-compatible provider drivers
- Persistent SQLite sessions and messages
- JSON-RPC 2.0 daemon over Unix domain sockets
- Axum-based GUI with live session management
- Markdown-rendered assistant output
- Optional GUI bearer-token authentication
- Native macOS app window backed by AppKit and WKWebView
- FreeLLMAPI/OpenAI-compatible integration

## Workspace

| Crate | Responsibility |
| --- | --- |
| `a2all-core` | Shared types and errors |
| `a2all-harness` | Harness trait and agent drivers |
| `a2all-doc` | SQLite persistence |
| `a2all-rpc` | Unix-socket JSON-RPC client/server |
| `a2all-plugin` | Plugin registry and lifecycle hooks |
| `a2all-engine` | Engine runtime and daemon |
| `a2all-gui` | HTTP API and embedded SPA |

## Requirements

- Rust and Cargo
- macOS 13+ for the native wrapper
- Optional: a running Claude, ACP, or OpenAI-compatible provider

## Build

```bash
cargo build --workspace
cargo test --workspace
```

## Run the engine

```bash
cargo run -p a2all-engine -- --serve --db ~/.a2all/a2all.db
```

The daemon listens on the default a2all Unix socket.

## Run the GUI

```bash
cargo run -p a2all-gui -- --rpc ~/.a2all/a2all.sock --addr 127.0.0.1:4173
```

Open `http://127.0.0.1:4173`.

## Optional provider configuration

Copy `.env.example` to `.env` and set provider values when launching the engine.

Never commit API keys or provider credentials.

## macOS DMG releases

Prebuilt DMG images are produced by GitHub Actions for Intel and Apple Silicon:

1. Open a tagged release or the Actions workflow output.
2. Download `a2all-macos-arm64.dmg` or `a2all-macos-x86_64.dmg`.
3. Open the DMG and drag **a2all** into **Applications**.
4. Launch a2all and open **Settings**.
5. Enter the provider API key, base URL, and model.

The provider key is stored locally in `~/.a2all/provider.json`. It is never bundled into the DMG or committed to Git.

Release tags:

```bash
git tag v1.0.0
git push origin v1.0.0
```

The `Release macOS DMG` workflow builds both DMGs and attaches them to the GitHub release.

## Security

- GUI auth is disabled unless `A2ALL_GUI_TOKEN` is set.
- Secrets are not stored in this repository.
- Runtime databases and Unix sockets live outside the source tree.
- Do not publish `.env`, provider keys, local SQLite data, or private logs.

## License

MIT
