//! a2all-engine binary: drives a demo turn or serves the RPC daemon.

use a2all_doc::DocStore;
use a2all_engine::{Engine, RpcService};
use a2all_rpc::{default_socket_path, serve};
use std::path::Path;

struct Args {
    serve: bool,
    db: Option<String>,
}

/// Parse CLI arguments: `--serve`, `--db <path>` or a positional db path.
fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut args = Args {
        serve: false,
        db: None,
    };
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--serve" => args.serve = true,
            "--db" => {
                i += 1;
                args.db = raw.get(i).cloned();
            }
            flag if flag.starts_with('-') => eprintln!("unknown flag: {flag}"),
            other => args.db = Some(other.to_string()),
        }
        i += 1;
    }
    args
}

fn open_store(db: &Option<String>) -> DocStore {
    match db {
        Some(path) => DocStore::open(Path::new(path)).expect("open store"),
        None => DocStore::in_memory().expect("in-memory store"),
    }
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    let store = open_store(&args.db);
    let engine = Engine::new(store).with_mock("engine-mock");

    if args.serve {
        run_server(engine).await;
    } else {
        run_demo(engine).await;
    }
}

/// Run a single demo turn and print the persisted message count.
async fn run_demo(engine: Engine) {
    let prompt = a2all_core::Message {
        role: "user".into(),
        content: "hello a2all".into(),
    };
    let session = engine
        .store()
        .create_session("demo", "engine-mock")
        .expect("session");
    match engine.run_turn("engine-mock", session, prompt).await {
        Ok(message) => {
            let messages = engine.store().list_messages(session).expect("messages");
            println!(
                "engine turn: {} ({} persisted messages)",
                message.content,
                messages.len()
            );
        }
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(1);
        }
    }
}

/// Bind the Unix socket and serve the RPC service until shutdown.
async fn run_server(engine: Engine) {
    let path = default_socket_path();
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create socket directory");
    }
    let listener = tokio::net::UnixListener::bind(&path).expect("bind socket");
    println!("a2all engine listening on {}", path.display());
    let mut service = RpcService::new(engine);
    if let Err(err) = serve(listener, &mut service).await {
        eprintln!("serve error: {err}");
        std::process::exit(1);
    }
}
