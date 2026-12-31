//! `a2all-gui` binary — serves the web dashboard.
//!
//! Usage: `a2all-gui [--addr <ip:port>] [--rpc <socket path>] [--workspace <dir>]`
//!
//! If the engine daemon (`a2all-engine --serve --db <path>`) is unreachable at
//! startup, the HTTP server still starts in offline/recovery mode and
//! automatically reconnects when the daemon socket becomes available.

use a2all_gui::api::AppState;
use a2all_gui::serve;
use a2all_rpc::{default_socket_path, Client};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

fn parse_next_arg(args: &[String], i: &mut usize, flag: &str) -> Result<String, std::io::Error> {
    *i += 1;
    args.get(*i).cloned().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{flag} requires a value"),
        )
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut addr: SocketAddr = std::env::var("A2ALL_GUI_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 4173)));
    let mut rpc: String = std::env::var("A2ALL_GUI_RPC")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default_socket_path().to_string_lossy().into_owned());
    let mut workspace: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                let raw = parse_next_arg(&args, &mut i, "--addr")?;
                addr = raw.parse().map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("bad --addr: {e}"),
                    )
                })?;
            }
            "--rpc" => {
                rpc = parse_next_arg(&args, &mut i, "--rpc")?;
            }
            "--workspace" => {
                workspace = Some(PathBuf::from(parse_next_arg(&args, &mut i, "--workspace")?));
            }
            "-h" | "--help" => {
                println!(
                    "Usage: a2all-gui [--addr <ip:port>] [--rpc <socket path>] [--workspace <dir>]"
                );
                return Ok(());
            }
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    let token_set = std::env::var("A2ALL_GUI_TOKEN")
        .map(|t| !t.trim().is_empty())
        .unwrap_or(false);
    if !addr.ip().is_loopback() && !token_set {
        eprintln!(
            "error: refusing to bind {addr}: non-loopback address requires A2ALL_GUI_TOKEN to be set"
        );
        std::process::exit(2);
    }

    let mut state = AppState::new(PathBuf::from(&rpc));
    if let Some(ws) = workspace {
        state = state.with_workspace_root(ws);
    }

    // Best-effort probe so operators see immediately if the engine is down,
    // without blocking the GUI recovery UI from starting.
    let probe = tokio::time::timeout(Duration::from_secs(1), async {
        let mut client = Client::connect(&state.rpc_path).await?;
        let _ = client.call("engine.status", None).await;
        Ok::<(), std::io::Error>(())
    })
    .await;

    match probe {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            eprintln!(
                "warning: engine socket {} is unreachable ({err}); starting in recovery mode",
                state.rpc_path.display()
            );
        }
        Err(_) => {
            eprintln!(
                "warning: engine socket {} timed out on startup probe; starting in recovery mode",
                state.rpc_path.display()
            );
        }
    }

    serve(state, addr)
        .await
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
}
