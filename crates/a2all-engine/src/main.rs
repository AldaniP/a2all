//! a2all-engine binary: drives a demo turn or serves the concurrent RPC daemon.

use a2all_doc::DocStore;
use a2all_engine::{build_daemon_engine, Engine, RpcService};
use a2all_rpc::{default_socket_path, serve_concurrent};
use std::path::Path;
use std::sync::Arc;

struct Args {
    serve: bool,
    db: Option<String>,
    socket: Option<String>,
}

const USAGE: &str = "Usage: a2all-engine [--serve] [--db <path>] [--socket <path>]\n\
                     Environment: A2ALL_SOCKET overrides the default RPC socket path.";

fn take_arg_value(raw: &[String], i: &mut usize, flag: &str) -> String {
    *i += 1;
    match raw.get(*i) {
        Some(val) if !val.is_empty() => val.clone(),
        _ => {
            eprintln!("{flag} requires a value\n{USAGE}");
            std::process::exit(2);
        }
    }
}

/// Parse CLI arguments: `--serve`, `--db <path>`, `--socket <path>`, `-h`/`--help`, or a positional db path.
fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut args = Args {
        serve: false,
        db: None,
        socket: None,
    };
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--serve" => args.serve = true,
            "--db" => args.db = Some(take_arg_value(&raw, &mut i, "--db")),
            "--socket" => args.socket = Some(take_arg_value(&raw, &mut i, "--socket")),
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            flag if flag.starts_with('-') => {
                eprintln!("unknown flag: {flag}\n{USAGE}");
                std::process::exit(2);
            }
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
    a2all_engine::init_logging();
    let args = parse_args();
    let store = open_store(&args.db);
    let engine = build_daemon_engine(store);

    if args.serve {
        run_server(engine, args.socket.as_deref()).await;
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

/// Bind the Unix socket (mode 0600 on Unix) and serve the concurrent RPC service.
async fn run_server(engine: Engine, socket_override: Option<&str>) {
    let path = socket_override
        .map(std::path::PathBuf::from)
        .unwrap_or_else(default_socket_path);
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create socket directory");
    }
    let listener = tokio::net::UnixListener::bind(&path).expect("bind socket");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    println!("a2all engine listening on {}", path.display());
    let service = Arc::new(RpcService::new(engine));
    if let Err(err) = serve_concurrent(listener, service).await {
        eprintln!("serve error: {err}");
        std::process::exit(1);
    }
}
