//! `a2all-gui` binary — serves the web dashboard.
//!
//! Usage: `a2all-gui [--addr <ip:port>] [--rpc <socket path>]`
//!
//! Requires the engine daemon (`a2all-engine --serve --db <path>`) to be
//! reachable at `--rpc` (defaults to the engine's default socket).

use a2all_gui::api::AppState;
use a2all_gui::serve;
use a2all_rpc::{default_socket_path, Client};
use std::net::SocketAddr;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut addr: SocketAddr = std::env::var("A2ALL_GUI_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 4173)));
    let mut rpc: String = std::env::var("A2ALL_GUI_RPC")
        .ok()
        .unwrap_or_else(|| default_socket_path().to_string_lossy().into_owned());
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                if i < args.len() {
                    addr = args[i].parse().map_err(|e| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("bad --addr: {e}"),
                        )
                    })?;
                }
            }
            "--rpc" => {
                i += 1;
                if i < args.len() {
                    rpc = args[i].clone();
                }
            }
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    let client = Client::connect(PathBuf::from(&rpc).as_path()).await?;
    let state = AppState::new(client);

    // Touch the engine so a cold start fails fast if the daemon is down.
    let _ = state.client.lock().await.call("engine.status", None).await;

    serve(state, addr)
        .await
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
}
