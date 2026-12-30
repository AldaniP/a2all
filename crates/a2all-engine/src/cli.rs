//! a2all-cli: a thin JSON-RPC client for the a2all engine daemon.

use a2all_rpc::{default_socket_path, Client, ClientError};
use serde_json::{json, Value};
use std::process::ExitCode;

/// Print usage on stderr.
fn usage() {
    eprintln!(
        "usage: a2all-cli [--socket <path>] [--harness <id>] <command> [args]\n\n\
         commands:\n  \
         status                          engine status\n  \
         harnesses                       list registered harnesses\n  \
         sessions                        list sessions\n  \
         new-session [title]             create a session\n  \
         messages <session-id>           list messages in a session\n  \
         run <prompt...>                 run a turn on the engine"
    );
}

fn rpc_error(err: &ClientError) -> ExitCode {
    eprintln!("error: {err}");
    ExitCode::FAILURE
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        usage();
        return ExitCode::SUCCESS;
    }

    // Scan all args: pull out flags wherever they appear; first non-flag is the
    // command, remaining non-flags are its positional args.
    let mut socket: Option<String> = None;
    let mut harness: Option<String> = None;
    let mut command: Option<&str> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--socket" => {
                i += 1;
                if i < args.len() {
                    socket = Some(args[i].clone());
                }
            }
            "--harness" => {
                i += 1;
                if i < args.len() {
                    harness = Some(args[i].clone());
                }
            }
            other => {
                if command.is_none() {
                    command = Some(other);
                } else {
                    positional.push(other.to_string());
                }
            }
        }
        i += 1;
    }
    let command = match command {
        Some(c) => c,
        None => {
            usage();
            return ExitCode::from(2);
        }
    };

    let path = socket
        .map(std::path::PathBuf::from)
        .unwrap_or_else(default_socket_path);
    let mut client = match Client::connect(&path).await {
        Ok(client) => client,
        Err(err) => {
            eprintln!("connect to {path:?} failed: {err}");
            return ExitCode::FAILURE;
        }
    };

    // Map command -> (method, params).
    let (method, params): (&str, Option<Value>) = match command {
        "status" => ("engine.status", None),
        "harnesses" => ("harness.list", None),
        "sessions" => ("session.list", None),
        "new-session" => (
            "session.create",
            Some(json!({
                "title": positional.first().map(String::as_str).unwrap_or("session")
            })),
        ),
        "messages" => {
            let id = match positional.first().and_then(|s| s.parse::<i64>().ok()) {
                Some(id) => id,
                None => {
                    eprintln!("messages requires a numeric session id");
                    return ExitCode::from(2);
                }
            };
            ("session.messages", Some(json!({ "session_id": id })))
        }
        "run" => {
            let content = positional.join(" ");
            if content.is_empty() {
                eprintln!("run requires a prompt");
                return ExitCode::from(2);
            }
            let mut p = json!({ "content": content });
            if let Some(h) = harness {
                p["harness_id"] = json!(h);
            }
            ("run.turn", Some(p))
        }
        _ => {
            eprintln!("unknown command: {command}");
            usage();
            return ExitCode::from(2);
        }
    };

    match client.call(method, params).await {
        Ok(value) => {
            println!("{value}");
            ExitCode::SUCCESS
        }
        Err(err) => rpc_error(&err),
    }
}
