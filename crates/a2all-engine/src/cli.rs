//! a2all-cli: full-featured JSON-RPC client and interactive REPL for the a2all engine daemon.

use a2all_rpc::{default_socket_path, Client, ClientError};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use tokio::io::{AsyncBufReadExt, BufReader};

/// Parsed flags and positional command/arguments for `a2all-cli`.
#[derive(Debug, Clone, Default, PartialEq)]
struct ParsedCli {
    socket: Option<String>,
    harness: Option<String>,
    session: Option<i64>,
    model: Option<String>,
    system: Option<String>,
    temperature: Option<f32>,
    max_tokens: Option<u32>,
    json: bool,
    no_stream: bool,
    format: Option<String>,
    output: Option<String>,
    trash: bool,
    hard: bool,
    off: bool,
    help: bool,
    command: Option<String>,
    positional: Vec<String>,
}

/// Pure, testable CLI argument parser.
fn parse_cli(args: &[String]) -> Result<ParsedCli, String> {
    let mut parsed = ParsedCli::default();
    let mut i = 0;
    let mut end_of_flags = false;
    while i < args.len() {
        let arg = args[i].as_str();
        if end_of_flags {
            push_positional(&mut parsed, arg);
            i += 1;
            continue;
        }
        match arg {
            "--" => end_of_flags = true,
            "-h" | "--help" => parsed.help = true,
            "--json" => parsed.json = true,
            "--no-stream" => parsed.no_stream = true,
            "--trash" => parsed.trash = true,
            "--hard" => parsed.hard = true,
            "--off" => parsed.off = true,
            "--socket" => parsed.socket = Some(next_value(args, &mut i, "--socket")?),
            "--harness" => parsed.harness = Some(next_value(args, &mut i, "--harness")?),
            "--session" => {
                let raw = next_value(args, &mut i, "--session")?;
                let id = raw
                    .parse::<i64>()
                    .map_err(|_| format!("invalid --session id: {raw}"))?;
                parsed.session = Some(id);
            }
            "--model" => parsed.model = Some(next_value(args, &mut i, "--model")?),
            "--system" => parsed.system = Some(next_value(args, &mut i, "--system")?),
            "--temperature" => {
                let raw = next_value(args, &mut i, "--temperature")?;
                let temp = raw
                    .parse::<f32>()
                    .map_err(|_| format!("invalid --temperature value: {raw}"))?;
                parsed.temperature = Some(temp);
            }
            "--max-tokens" => {
                let raw = next_value(args, &mut i, "--max-tokens")?;
                let max = raw
                    .parse::<u32>()
                    .map_err(|_| format!("invalid --max-tokens value: {raw}"))?;
                parsed.max_tokens = Some(max);
            }
            "--format" => {
                let raw = next_value(args, &mut i, "--format")?;
                match raw.as_str() {
                    "markdown" | "md" | "json" => parsed.format = Some(raw),
                    _ => {
                        return Err(format!(
                            "invalid --format value: {raw} (expected markdown or json)"
                        ));
                    }
                }
            }
            "--output" => parsed.output = Some(next_value(args, &mut i, "--output")?),
            flag if flag.starts_with("--") => {
                return Err(format!("unknown flag: {flag}"));
            }
            other => push_positional(&mut parsed, other),
        }
        i += 1;
    }
    if parsed.trash && parsed.hard {
        return Err("cannot combine --trash and --hard".to_string());
    }
    Ok(parsed)
}

fn next_value(args: &[String], index: &mut usize, flag: &str) -> Result<String, String> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn push_positional(parsed: &mut ParsedCli, value: &str) {
    if parsed.command.is_none() {
        parsed.command = Some(value.to_string());
    } else {
        parsed.positional.push(value.to_string());
    }
}

/// Print usage on stderr.
fn usage() {
    eprintln!(
        "usage: a2all-cli [flags] <command> [args]\n\n\
         flags:\n  \
         --socket <path>           Unix socket path\n  \
         --harness <id>            Target harness instance id\n  \
         --session <id>            Target session id\n  \
         --model <model>           Model override\n  \
         --system <prompt>         System prompt override\n  \
         --temperature <f>         Temperature override\n  \
         --max-tokens <n>          Max output tokens override\n  \
         --json                    Print JSON output (disables raw token streaming on run)\n  \
         --no-stream               Use synchronous run.turn instead of run.stream\n  \
         --format <markdown|json>  Export format (default: markdown)\n  \
         --output <file>           Write export output to a file\n  \
         --trash                   Move session to trash (default for delete-session)\n  \
         --hard                    Permanently delete session\n  \
         --off                     Unpin or unarchive session\n\n\
         commands:\n  \
         status                              engine status\n  \
         health                              engine, DB, harness, and provider health\n  \
         harnesses                           list registered harnesses\n  \
         providers                           list configured providers and routing\n  \
         usage [session-id]                  show token usage and latency summary\n  \
         activities [session-id]             list recorded tool/turn activity\n  \
         sessions                            list sessions\n  \
         new-session [title]                 create a session\n  \
         messages <session-id>               list messages in a session\n  \
         delete-session <id> [--trash|--hard] trash or permanently delete a session\n  \
         restore-session <id>                restore a trashed/archived session\n  \
         rename-session <id> <title...>      rename a session\n  \
         pin-session <id> [--off]            pin or unpin a session\n  \
         archive-session <id> [--off]        archive or unarchive a session\n  \
         duplicate-session <id> [title...]   duplicate a session and its messages\n  \
         search <query...>                   search sessions and messages\n  \
         export <session-id>                 export a session as markdown or json\n  \
         cancel <session-id> [reason...]     cancel an active turn\n  \
         steer <session-id> <message...>     natively steer a supporting harness\n  \
         run <prompt...>                     run a turn (streams live by default)\n  \
         chat [session-id]                   interactive streaming REPL"
    );
}

fn rpc_error(err: &ClientError) -> ExitCode {
    eprintln!("error: {err}");
    ExitCode::FAILURE
}

fn parse_session_id(raw: Option<&String>, cmd: &str) -> Result<i64, String> {
    raw.and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| format!("{cmd} requires a numeric session id"))
}

fn build_options_json(cli: &ParsedCli) -> Option<Value> {
    let mut obj = serde_json::Map::new();
    if let Some(ref m) = cli.model {
        obj.insert("model".into(), json!(m));
    }
    if let Some(ref s) = cli.system {
        obj.insert("system_prompt".into(), json!(s));
    }
    if let Some(t) = cli.temperature {
        obj.insert("temperature".into(), json!(t));
    }
    if let Some(n) = cli.max_tokens {
        obj.insert("max_tokens".into(), json!(n));
    }
    if obj.is_empty() {
        None
    } else {
        Some(Value::Object(obj))
    }
}

/// Build `(method, params)` for non-streaming single-shot RPC commands.
fn map_command(cli: &ParsedCli, command: &str) -> Result<(&'static str, Option<Value>), String> {
    match command {
        "status" => Ok(("engine.status", None)),
        "health" => Ok(("engine.health", None)),
        "harnesses" => Ok(("harness.list", None)),
        "providers" => Ok(("provider.list", None)),
        "sessions" => Ok(("session.list", None)),
        "new-session" => {
            let title = if cli.positional.is_empty() {
                "session".to_string()
            } else {
                cli.positional.join(" ")
            };
            let mut p = json!({ "title": title });
            if let Some(ref h) = cli.harness {
                p["harness_id"] = json!(h);
            }
            Ok(("session.create", Some(p)))
        }
        "messages" => {
            let id = parse_session_id(cli.positional.first(), "messages")?;
            Ok(("session.messages", Some(json!({ "session_id": id }))))
        }
        "delete-session" => {
            let id = parse_session_id(cli.positional.first(), "delete-session")?;
            let method = if cli.hard {
                "session.delete"
            } else {
                "session.trash"
            };
            Ok((method, Some(json!({ "session_id": id }))))
        }
        "restore-session" => {
            let id = parse_session_id(cli.positional.first(), "restore-session")?;
            Ok(("session.restore", Some(json!({ "session_id": id }))))
        }
        "rename-session" => {
            let id = parse_session_id(cli.positional.first(), "rename-session")?;
            let title = cli.positional.get(1..).unwrap_or(&[]).join(" ");
            if title.trim().is_empty() {
                return Err("rename-session requires a non-empty title".into());
            }
            Ok((
                "session.rename",
                Some(json!({ "session_id": id, "title": title })),
            ))
        }
        "pin-session" => {
            let id = parse_session_id(cli.positional.first(), "pin-session")?;
            Ok((
                "session.pin",
                Some(json!({ "session_id": id, "pinned": !cli.off })),
            ))
        }
        "archive-session" => {
            let id = parse_session_id(cli.positional.first(), "archive-session")?;
            Ok((
                "session.archive",
                Some(json!({ "session_id": id, "archived": !cli.off })),
            ))
        }
        "duplicate-session" => {
            let id = parse_session_id(cli.positional.first(), "duplicate-session")?;
            let mut p = json!({ "session_id": id });
            let title = cli.positional.get(1..).unwrap_or(&[]).join(" ");
            if !title.trim().is_empty() {
                p["title"] = json!(title);
            }
            Ok(("session.duplicate", Some(p)))
        }
        "search" => {
            let query = cli.positional.join(" ");
            if query.trim().is_empty() {
                return Err("search requires a query".into());
            }
            Ok(("session.search", Some(json!({ "query": query }))))
        }
        "cancel" => {
            let id = parse_session_id(cli.positional.first(), "cancel")?;
            let mut p = json!({ "session_id": id });
            let reason = cli.positional.get(1..).unwrap_or(&[]).join(" ");
            if !reason.trim().is_empty() {
                p["reason"] = json!(reason);
            }
            Ok(("session.cancel", Some(p)))
        }
        "steer" => {
            let id = parse_session_id(cli.positional.first(), "steer")?;
            let content = cli.positional.get(1..).unwrap_or(&[]).join(" ");
            if content.trim().is_empty() {
                return Err("steer requires a message".into());
            }
            Ok((
                "session.steer",
                Some(json!({ "session_id": id, "content": content })),
            ))
        }
        "export" => {
            let id = parse_session_id(cli.positional.first(), "export")?;
            let format = cli.format.as_deref().unwrap_or("markdown");
            Ok((
                "session.export",
                Some(json!({ "session_id": id, "format": format })),
            ))
        }
        "usage" => {
            let sid = match cli.positional.first() {
                Some(raw) => Some(
                    raw.parse::<i64>()
                        .map_err(|_| format!("invalid session id: {raw}"))?,
                ),
                None => cli.session,
            };
            let params = sid.map(|id| json!({ "session_id": id }));
            Ok(("provider.usage", params))
        }
        "activities" => {
            let sid = match cli.positional.first() {
                Some(raw) => Some(
                    raw.parse::<i64>()
                        .map_err(|_| format!("invalid session id: {raw}"))?,
                ),
                None => cli.session,
            };
            let params = sid.map(|id| json!({ "session_id": id }));
            Ok(("activity.list", params))
        }
        "run" => {
            let content = cli.positional.join(" ");
            if content.is_empty() {
                return Err("run requires a prompt".into());
            }
            let mut p = json!({ "content": content });
            if let Some(ref h) = cli.harness {
                p["harness_id"] = json!(h);
            }
            if let Some(sid) = cli.session {
                p["session_id"] = json!(sid);
            }
            if let Some(opts) = build_options_json(cli) {
                p["options"] = opts;
            }
            Ok(("run.turn", Some(p)))
        }
        other => Err(format!("unknown command: {other}")),
    }
}

fn print_stream_event(params: &Value, quiet_status: bool) {
    match params.get("type").and_then(Value::as_str) {
        Some("delta") => {
            if let Some(text) = params.get("text").and_then(Value::as_str) {
                print!("{text}");
                let _ = std::io::stdout().flush();
            }
        }
        Some("thinking") if !quiet_status => {
            if let Some(text) = params.get("text").and_then(Value::as_str) {
                eprint!("\x1b[2m{text}\x1b[0m");
                let _ = std::io::stderr().flush();
            }
        }
        Some("tool_call") if !quiet_status => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("tool");
            eprintln!("\n[tool_call] {name}");
        }
        Some("tool_result") if !quiet_status => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("tool");
            let is_err = params
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            eprintln!(
                "[tool_result] {name} ({})",
                if is_err { "error" } else { "ok" }
            );
        }
        Some("command") if !quiet_status => {
            let cmd = params.get("command").and_then(Value::as_str).unwrap_or("");
            let status = params.get("status").and_then(Value::as_str).unwrap_or("");
            eprintln!("[command] {cmd} ({status})");
        }
        Some("diff") if !quiet_status => {
            let path = params.get("path").and_then(Value::as_str).unwrap_or("");
            eprintln!("[diff] {path}");
        }
        Some("steered") if !quiet_status => {
            let content = params.get("content").and_then(Value::as_str).unwrap_or("");
            eprintln!("\n[steered] {content}");
        }
        Some("usage") if !quiet_status => {
            if let Some(u) = params.get("usage") {
                let in_t = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
                let out_t = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
                let tot = u.get("total_tokens").and_then(Value::as_u64).unwrap_or(0);
                eprintln!("\n[usage] in={in_t} out={out_t} total={tot}");
            }
        }
        Some("cancelled") if !quiet_status => {
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("cancelled");
            eprintln!("\n[cancelled] {reason}");
        }
        Some("error") if !quiet_status => {
            let msg = params
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("error");
            eprintln!("\n[error] {msg}");
        }
        Some("progress") if !quiet_status => {
            let stage = params.get("stage").and_then(Value::as_str).unwrap_or("");
            if stage == "fallback" {
                let detail = params.get("detail").and_then(Value::as_str).unwrap_or("");
                eprintln!("[fallback] {detail}");
            }
        }
        _ => {}
    }
}

async fn run_stream_with_ctrl_c(
    socket_path: &Path,
    method: &'static str,
    params: Value,
    session_id_hint: Option<i64>,
) -> Result<Value, ClientError> {
    let sock = socket_path.to_path_buf();
    let stream_sock = sock.clone();
    let (sid_tx, sid_rx) = tokio::sync::watch::channel(session_id_hint);
    let mut task = tokio::spawn(async move {
        let mut client = Client::connect(&stream_sock).await?;
        let mut saw_delta = false;
        let out = client
            .call_stream(method, Some(params), |notif_method, notif_params| {
                if notif_method == "turn.event" {
                    if let Some(sid) = notif_params.get("session_id").and_then(Value::as_i64) {
                        let _ = sid_tx.send(Some(sid));
                    }
                    if notif_params.get("type").and_then(Value::as_str) == Some("delta") {
                        saw_delta = true;
                    }
                    print_stream_event(&notif_params, false);
                }
            })
            .await?;
        if saw_delta {
            println!();
        }
        Ok::<Value, ClientError>(out)
    });

    tokio::select! {
        res = &mut task => res.map_err(|e| ClientError::Io(std::io::Error::other(e)))?,
        _ = tokio::signal::ctrl_c() => {
            let active_sid = *sid_rx.borrow();
            if let Some(sid) = active_sid {
                eprintln!("\n[cancelling session {sid}...]");
                if let Ok(mut cancel_client) = Client::connect(&sock).await {
                    let _ = cancel_client
                        .call("session.cancel", Some(json!({ "session_id": sid })))
                        .await;
                }
            }
            match tokio::time::timeout(std::time::Duration::from_secs(5), &mut task).await {
                Ok(Ok(res)) => res,
                Ok(Err(e)) => Err(ClientError::Io(std::io::Error::other(e))),
                Err(_) => {
                    task.abort();
                    Ok(json!({ "cancelled": true }))
                }
            }
        }
    }
}

fn print_repl_help() {
    println!(
        "slash commands:\n  \
         /help                    show this help\n  \
         /quit, /exit             exit REPL\n  \
         /new [title]             create and switch to a new session\n  \
         /sessions                list sessions\n  \
         /switch <id>             switch active session\n  \
         /harness <id>            switch target harness\n  \
         /harnesses               list registered harnesses\n  \
         /model <name>            set model override\n  \
         /system <prompt>         set system prompt override\n  \
         /cancel                  cancel active turn in current session\n  \
         /steer <text>            natively steer active turn (if supported)\n  \
         /regenerate              regenerate last assistant reply\n  \
         /export [markdown|json]  export current session\n  \
         /delete <id>             move session to trash\n  \
         /status                  engine status\n  \
         /health                  engine health summary"
    );
}

async fn run_chat_repl(socket_path: PathBuf, cli: &ParsedCli) -> ExitCode {
    let mut client = match Client::connect(&socket_path).await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("connect to {socket_path:?} failed: {err}");
            return ExitCode::FAILURE;
        }
    };

    let mut active_harness = cli.harness.clone();
    let mut active_model = cli.model.clone();
    let mut active_system = cli.system.clone();
    let active_temp = cli.temperature;
    let active_max_tokens = cli.max_tokens;

    let mut session_id = match cli.positional.first().and_then(|s| s.parse::<i64>().ok()) {
        Some(id) => Some(id),
        None => cli.session,
    };

    if session_id.is_none() {
        let mut p = json!({ "title": "cli-chat" });
        if let Some(ref h) = active_harness {
            p["harness_id"] = json!(h);
        }
        match client.call("session.create", Some(p)).await {
            Ok(val) => {
                session_id = val.get("id").and_then(Value::as_i64);
                if active_harness.is_none() {
                    active_harness = val
                        .get("harness_id")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
            }
            Err(err) => return rpc_error(&err),
        }
    }

    let sid_display = session_id
        .map(|id| id.to_string())
        .unwrap_or_else(|| "none".into());
    let harness_display = active_harness.as_deref().unwrap_or("default");
    let model_display = active_model.as_deref().unwrap_or("default");
    println!(
        "a2all chat — socket: {} | session: {sid_display} | harness: {harness_display} | model: {model_display}",
        socket_path.display()
    );
    println!("Type /help for commands, Ctrl+C to cancel a running turn, /quit to exit.");

    let mut stdin = BufReader::new(tokio::io::stdin());
    loop {
        print!("a2all[{}]> ", session_id.unwrap_or(0));
        let _ = std::io::stdout().flush();

        let mut line = String::new();
        match stdin.read_line(&mut line).await {
            Ok(0) => {
                println!();
                break;
            }
            Ok(_) => {}
            Err(err) => {
                eprintln!("read error: {err}");
                return ExitCode::FAILURE;
            }
        }
        let input = line.trim();
        if input.is_empty() {
            continue;
        }

        if input.starts_with('/') {
            let mut parts = input.splitn(2, char::is_whitespace);
            let cmd = parts.next().unwrap_or("");
            let rest = parts.next().unwrap_or("").trim();
            match cmd {
                "/help" => print_repl_help(),
                "/quit" | "/exit" => break,
                "/new" => {
                    let title = if rest.is_empty() { "cli-chat" } else { rest };
                    let mut p = json!({ "title": title });
                    if let Some(ref h) = active_harness {
                        p["harness_id"] = json!(h);
                    }
                    match client.call("session.create", Some(p)).await {
                        Ok(val) => {
                            session_id = val.get("id").and_then(Value::as_i64);
                            println!("switched to session {}", session_id.unwrap_or(0));
                        }
                        Err(err) => eprintln!("error: {err}"),
                    }
                }
                "/sessions" => match client.call("session.list", None).await {
                    Ok(v) => println!("{v}"),
                    Err(err) => eprintln!("error: {err}"),
                },
                "/switch" => match rest.parse::<i64>() {
                    Ok(id) => {
                        session_id = Some(id);
                        println!("switched to session {id}");
                    }
                    Err(_) => eprintln!("usage: /switch <session-id>"),
                },
                "/harness" => {
                    if rest.is_empty() {
                        println!(
                            "harness: {}",
                            active_harness.as_deref().unwrap_or("default")
                        );
                    } else {
                        active_harness = Some(rest.to_string());
                        println!("harness set to {rest}");
                    }
                }
                "/harnesses" => match client.call("harness.list", None).await {
                    Ok(v) => println!("{v}"),
                    Err(err) => eprintln!("error: {err}"),
                },
                "/model" => {
                    if rest.is_empty() {
                        println!("model: {}", active_model.as_deref().unwrap_or("default"));
                    } else {
                        active_model = Some(rest.to_string());
                        println!("model set to {rest}");
                    }
                }
                "/system" => {
                    active_system = (!rest.is_empty()).then(|| rest.to_string());
                    println!(
                        "system prompt {}",
                        if active_system.is_some() {
                            "updated"
                        } else {
                            "cleared"
                        }
                    );
                }
                "/cancel" => {
                    if let Some(sid) = session_id {
                        match client
                            .call("session.cancel", Some(json!({ "session_id": sid })))
                            .await
                        {
                            Ok(v) => println!("{v}"),
                            Err(err) => eprintln!("error: {err}"),
                        }
                    }
                }
                "/steer" => {
                    if rest.is_empty() {
                        eprintln!("usage: /steer <text>");
                    } else if let Some(sid) = session_id {
                        match client
                            .call(
                                "session.steer",
                                Some(json!({ "session_id": sid, "content": rest })),
                            )
                            .await
                        {
                            Ok(v) => println!("{v}"),
                            Err(err) => eprintln!("error: {err}"),
                        }
                    }
                }
                "/regenerate" => {
                    if let Some(sid) = session_id {
                        let mut p = json!({ "session_id": sid });
                        if let Some(ref h) = active_harness {
                            p["harness_id"] = json!(h);
                        }
                        if let Some(opts) = build_repl_options(
                            &active_model,
                            &active_system,
                            active_temp,
                            active_max_tokens,
                        ) {
                            p["options"] = opts;
                        }
                        if let Err(err) =
                            run_stream_with_ctrl_c(&socket_path, "session.regenerate", p, Some(sid))
                                .await
                        {
                            eprintln!("error: {err}");
                        }
                    }
                }
                "/export" => {
                    let format = if rest.is_empty() { "markdown" } else { rest };
                    if let Some(sid) = session_id {
                        match client
                            .call(
                                "session.export",
                                Some(json!({ "session_id": sid, "format": format })),
                            )
                            .await
                        {
                            Ok(v) => {
                                if let Some(content) = v.get("content").and_then(Value::as_str) {
                                    println!("{content}");
                                } else {
                                    println!("{v}");
                                }
                            }
                            Err(err) => eprintln!("error: {err}"),
                        }
                    }
                }
                "/delete" => match rest.parse::<i64>() {
                    Ok(id) => match client
                        .call("session.trash", Some(json!({ "session_id": id })))
                        .await
                    {
                        Ok(v) => println!("{v}"),
                        Err(err) => eprintln!("error: {err}"),
                    },
                    Err(_) => eprintln!("usage: /delete <session-id>"),
                },
                "/status" => match client.call("engine.status", None).await {
                    Ok(v) => println!("{v}"),
                    Err(err) => eprintln!("error: {err}"),
                },
                "/health" => match client.call("engine.health", None).await {
                    Ok(v) => println!("{v}"),
                    Err(err) => eprintln!("error: {err}"),
                },
                other => eprintln!("unknown slash command: {other} (try /help)"),
            }
            continue;
        }

        let mut p = json!({ "content": input });
        if let Some(sid) = session_id {
            p["session_id"] = json!(sid);
        }
        if let Some(ref h) = active_harness {
            p["harness_id"] = json!(h);
        }
        if let Some(opts) = build_repl_options(
            &active_model,
            &active_system,
            active_temp,
            active_max_tokens,
        ) {
            p["options"] = opts;
        }
        match run_stream_with_ctrl_c(&socket_path, "run.stream", p, session_id).await {
            Ok(out) => {
                if let Some(sid) = out.get("session_id").and_then(Value::as_i64) {
                    session_id = Some(sid);
                }
            }
            Err(err) => eprintln!("error: {err}"),
        }
    }

    ExitCode::SUCCESS
}

fn build_repl_options(
    model: &Option<String>,
    system: &Option<String>,
    temperature: Option<f32>,
    max_tokens: Option<u32>,
) -> Option<Value> {
    let mut obj = serde_json::Map::new();
    if let Some(ref m) = model {
        obj.insert("model".into(), json!(m));
    }
    if let Some(ref s) = system {
        obj.insert("system_prompt".into(), json!(s));
    }
    if let Some(t) = temperature {
        obj.insert("temperature".into(), json!(t));
    }
    if let Some(n) = max_tokens {
        obj.insert("max_tokens".into(), json!(n));
    }
    if obj.is_empty() {
        None
    } else {
        Some(Value::Object(obj))
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        usage();
        return ExitCode::SUCCESS;
    }

    let cli = match parse_cli(&args) {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::from(2);
        }
    };
    if cli.help {
        usage();
        return ExitCode::SUCCESS;
    }
    let command = match cli.command.as_deref() {
        Some(c) => c,
        None => {
            usage();
            return ExitCode::from(2);
        }
    };

    let path = cli
        .socket
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(default_socket_path);

    if command == "chat" {
        return run_chat_repl(path, &cli).await;
    }

    if command == "run" && !cli.no_stream && !cli.json {
        let content = cli.positional.join(" ");
        if content.is_empty() {
            eprintln!("run requires a prompt");
            return ExitCode::from(2);
        }
        let mut p = json!({ "content": content });
        if let Some(ref h) = cli.harness {
            p["harness_id"] = json!(h);
        }
        if let Some(sid) = cli.session {
            p["session_id"] = json!(sid);
        }
        if let Some(opts) = build_options_json(&cli) {
            p["options"] = opts;
        }
        return match run_stream_with_ctrl_c(&path, "run.stream", p, cli.session).await {
            Ok(_) => ExitCode::SUCCESS,
            Err(err) => rpc_error(&err),
        };
    }

    let (method, params) = match map_command(&cli, command) {
        Ok(pair) => pair,
        Err(msg) => {
            eprintln!("{msg}");
            if msg.starts_with("unknown command:") {
                usage();
            }
            return ExitCode::from(2);
        }
    };

    let mut client = match Client::connect(&path).await {
        Ok(client) => client,
        Err(err) => {
            eprintln!("connect to {path:?} failed: {err}");
            return ExitCode::FAILURE;
        }
    };

    match client.call(method, params).await {
        Ok(value) => {
            if command == "export" {
                if let Some(out_path) = &cli.output {
                    let body = if cli.json {
                        value.to_string()
                    } else {
                        value
                            .get("content")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| value.to_string())
                    };
                    if let Err(err) = std::fs::write(out_path, body) {
                        eprintln!("failed to write {out_path}: {err}");
                        return ExitCode::FAILURE;
                    }
                    println!("exported to {out_path}");
                } else if cli.json {
                    println!("{value}");
                } else if let Some(content) = value.get("content").and_then(Value::as_str) {
                    print!("{content}");
                    if !content.ends_with('\n') {
                        println!();
                    }
                } else {
                    println!("{value}");
                }
            } else {
                println!("{value}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => rpc_error(&err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_s(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_flags_and_run_options() {
        let parsed = parse_cli(&vec_s(&[
            "--socket",
            "/tmp/a.sock",
            "--harness",
            "freellmapi",
            "--session",
            "42",
            "--model",
            "gpt-4o",
            "--system",
            "Be crisp",
            "--temperature",
            "0.2",
            "--max-tokens",
            "256",
            "--no-stream",
            "--json",
            "run",
            "hello",
            "world",
        ]))
        .expect("parse ok");
        assert_eq!(parsed.socket.as_deref(), Some("/tmp/a.sock"));
        assert_eq!(parsed.harness.as_deref(), Some("freellmapi"));
        assert_eq!(parsed.session, Some(42));
        assert_eq!(parsed.model.as_deref(), Some("gpt-4o"));
        assert_eq!(parsed.system.as_deref(), Some("Be crisp"));
        assert_eq!(parsed.temperature, Some(0.2));
        assert_eq!(parsed.max_tokens, Some(256));
        assert!(parsed.no_stream);
        assert!(parsed.json);
        assert_eq!(parsed.command.as_deref(), Some("run"));
        assert_eq!(parsed.positional, vec_s(&["hello", "world"]));

        let (method, params) = map_command(&parsed, "run").expect("map ok");
        assert_eq!(method, "run.turn");
        let p = params.unwrap();
        assert_eq!(p["content"], "hello world");
        assert_eq!(p["session_id"], 42);
        assert_eq!(p["harness_id"], "freellmapi");
        assert_eq!(p["options"]["model"], "gpt-4o");
        assert_eq!(p["options"]["max_tokens"], 256);
    }

    #[test]
    fn parse_lifecycle_and_inspection_commands() {
        let del_trash = parse_cli(&vec_s(&["delete-session", "7"])).unwrap();
        let (m, p) = map_command(&del_trash, "delete-session").unwrap();
        assert_eq!(m, "session.trash");
        assert_eq!(p.unwrap()["session_id"], 7);

        let del_hard = parse_cli(&vec_s(&["delete-session", "7", "--hard"])).unwrap();
        let (m, p) = map_command(&del_hard, "delete-session").unwrap();
        assert_eq!(m, "session.delete");
        assert_eq!(p.unwrap()["session_id"], 7);

        let both = parse_cli(&vec_s(&["delete-session", "7", "--trash", "--hard"]));
        assert!(both.is_err());

        let restore = parse_cli(&vec_s(&["restore-session", "3"])).unwrap();
        assert_eq!(
            map_command(&restore, "restore-session").unwrap().0,
            "session.restore"
        );

        let rename = parse_cli(&vec_s(&["rename-session", "3", "new", "title"])).unwrap();
        let (m, p) = map_command(&rename, "rename-session").unwrap();
        assert_eq!(m, "session.rename");
        assert_eq!(p.unwrap()["title"], "new title");

        let unpin = parse_cli(&vec_s(&["pin-session", "3", "--off"])).unwrap();
        let (m, p) = map_command(&unpin, "pin-session").unwrap();
        assert_eq!(m, "session.pin");
        assert_eq!(p.unwrap()["pinned"], false);

        let arch = parse_cli(&vec_s(&["archive-session", "3"])).unwrap();
        let (m, p) = map_command(&arch, "archive-session").unwrap();
        assert_eq!(m, "session.archive");
        assert_eq!(p.unwrap()["archived"], true);

        let dup = parse_cli(&vec_s(&["duplicate-session", "3", "copy"])).unwrap();
        let (m, p) = map_command(&dup, "duplicate-session").unwrap();
        assert_eq!(m, "session.duplicate");
        assert_eq!(p.unwrap()["title"], "copy");

        let search = parse_cli(&vec_s(&["search", "rust", "async"])).unwrap();
        let (m, p) = map_command(&search, "search").unwrap();
        assert_eq!(m, "session.search");
        assert_eq!(p.unwrap()["query"], "rust async");

        let cancel = parse_cli(&vec_s(&["cancel", "9", "user", "stop"])).unwrap();
        let (m, p) = map_command(&cancel, "cancel").unwrap();
        assert_eq!(m, "session.cancel");
        assert_eq!(p.unwrap()["reason"], "user stop");

        let steer = parse_cli(&vec_s(&["steer", "9", "focus", "tests"])).unwrap();
        let (m, p) = map_command(&steer, "steer").unwrap();
        assert_eq!(m, "session.steer");
        assert_eq!(p.unwrap()["content"], "focus tests");

        let export = parse_cli(&vec_s(&[
            "export", "9", "--format", "json", "--output", "out.json",
        ]))
        .unwrap();
        assert_eq!(export.output.as_deref(), Some("out.json"));
        let (m, p) = map_command(&export, "export").unwrap();
        assert_eq!(m, "session.export");
        assert_eq!(p.unwrap()["format"], "json");

        assert_eq!(
            map_command(&parse_cli(&vec_s(&["providers"])).unwrap(), "providers")
                .unwrap()
                .0,
            "provider.list"
        );
        assert_eq!(
            map_command(&parse_cli(&vec_s(&["health"])).unwrap(), "health")
                .unwrap()
                .0,
            "engine.health"
        );
        assert_eq!(
            map_command(&parse_cli(&vec_s(&["usage", "4"])).unwrap(), "usage")
                .unwrap()
                .1
                .unwrap()["session_id"],
            4
        );
        assert_eq!(
            map_command(
                &parse_cli(&vec_s(&["activities", "4"])).unwrap(),
                "activities"
            )
            .unwrap()
            .1
            .unwrap()["session_id"],
            4
        );
    }

    #[test]
    fn parse_errors_and_double_dash() {
        assert!(parse_cli(&vec_s(&["--bogus", "status"])).is_err());
        assert!(parse_cli(&vec_s(&["--session", "abc", "status"])).is_err());
        assert!(parse_cli(&vec_s(&["--format", "xml", "export", "1"])).is_err());
        assert!(parse_cli(&vec_s(&["--socket"])).is_err());

        let dd = parse_cli(&vec_s(&["run", "--", "-flaglike", "text"])).unwrap();
        assert_eq!(dd.positional, vec_s(&["-flaglike", "text"]));
    }
}
