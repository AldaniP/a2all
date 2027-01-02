//! Driver contract suite: every offline-runnable driver (mock, steerable mock,
//! and Claude Code / ACP via fake shell scripts) must honor the same `Harness`
//! guarantees.
#![cfg(unix)]

use a2all_core::{Message, TurnEvent, TurnOptions};
use a2all_harness::{
    AcpConfig, AcpDriver, ClaudeCodeConfig, ClaudeCodeDriver, Harness, MockHarness, RunContext,
    SteerableMockHarness, TurnOutput,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

static N: AtomicU32 = AtomicU32::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!(
            "a2all-contract-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Write an executable script; returns its path.
fn script(dir: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("agent.sh");
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn claude(body: &str) -> (ClaudeCodeDriver, TempDir) {
    let dir = TempDir::new("claude");
    let s = script(dir.path(), body);
    let cfg = ClaudeCodeConfig {
        binary: s.to_string_lossy().into_owned(),
        ..ClaudeCodeConfig::new()
    };
    (ClaudeCodeDriver::new("cc", cfg), dir)
}

const ACP_PRELUDE: &str = r#"read l; echo '{"jsonrpc":"2.0","id":0,"result":{}}'
read l; echo '{"jsonrpc":"2.0","id":1,"result":{"sessionId":"s"}}'
read l"#;

fn acp(body: &str) -> (AcpDriver, TempDir) {
    let dir = TempDir::new("acp");
    let s = script(dir.path(), &format!("{ACP_PRELUDE}\n{body}"));
    let cfg = AcpConfig {
        command: "sh".into(),
        args: vec![s.to_string_lossy().into_owned()],
        ..AcpConfig::default()
    };
    (AcpDriver::new("acp", cfg), dir)
}

const CLAUDE_OK: &str = r#"echo '{"type":"result","result":"hello"}'"#;
const ACP_OK: &str = r#"echo '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello"}}}}'
echo '{"jsonrpc":"2.0","id":2,"result":{}}'"#;

fn make_ctx(events: mpsc::UnboundedSender<TurnEvent>, cancel: watch::Receiver<bool>) -> RunContext {
    RunContext {
        turn_id: "t".into(),
        session_id: 1,
        prompt: Message {
            role: "user".into(),
            content: "hi".into(),
        },
        history: vec![],
        options: TurnOptions::default(),
        events,
        cancel,
    }
}

struct Run {
    res: a2all_core::Result<TurnOutput>,
    events: Vec<TurnEvent>,
}

impl Run {
    fn terminal(&self) -> usize {
        self.events
            .iter()
            .filter(|e| matches!(e, TurnEvent::Completed { .. } | TurnEvent::Cancelled { .. }))
            .count()
    }
}

fn is_etxtbsy(res: &a2all_core::Result<TurnOutput>) -> bool {
    matches!(res, Err(e) if {
        let s = e.to_string();
        s.contains("Text file busy") || s.contains("os error 26")
    })
}

async fn run(h: &dyn Harness, cancel_after: Option<Duration>, precancel: bool) -> Run {
    for attempt in 0..10 {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (ctx_tx, ctx_rx) = watch::channel(precancel);
        let ctx = make_ctx(tx, ctx_rx);
        let canceller = cancel_after.map(|d| {
            tokio::spawn(async move {
                tokio::time::sleep(d).await;
                let _ = ctx_tx.send(true);
                tokio::time::sleep(Duration::from_secs(60)).await;
            })
        });
        let res = tokio::time::timeout(Duration::from_secs(30), h.run_stream(ctx))
            .await
            .expect("run_stream hung");
        if let Some(task) = canceller {
            task.abort();
        }
        if is_etxtbsy(&res) && attempt < 9 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        let mut events = vec![];
        while let Ok(e) = rx.try_recv() {
            events.push(e);
        }
        return Run { res, events };
    }
    unreachable!()
}

async fn run_cancel_after_pid(h: &dyn Harness, d: &Path) -> Run {
    for attempt in 0..10 {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let fut = h.run_stream(make_ctx(tx, cancel_rx));
        tokio::pin!(fut);
        let pid = read_pid(d);
        tokio::pin!(pid);
        let res = tokio::select! {
            r = &mut fut => {
                if is_etxtbsy(&r) && attempt < 9 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                panic!("{} exited before writing pid: {r:?}", h.id());
            }
            gc_pid = &mut pid => {
                assert!(alive(gc_pid), "{}: grandchild should be running", h.id());
                let _ = cancel_tx.send(true);
                let r = tokio::time::timeout(Duration::from_secs(30), &mut fut)
                    .await
                    .expect("run_stream hung after cancel");
                assert_dies(gc_pid).await;
                r
            }
        };
        let mut events = vec![];
        while let Ok(e) = rx.try_recv() {
            events.push(e);
        }
        return Run { res, events };
    }
    unreachable!()
}

async fn run_drop_after_pid(h: &dyn Harness, d: &Path) {
    for attempt in 0..10 {
        let (tx, _rx) = mpsc::unbounded_channel();
        let (_ctx_tx, cancel) = watch::channel(false);
        let gc_pid = {
            let fut = h.run_stream(make_ctx(tx, cancel));
            tokio::pin!(fut);
            let pid = read_pid(d);
            tokio::pin!(pid);
            tokio::select! {
                r = &mut fut => {
                    if is_etxtbsy(&r) && attempt < 9 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    panic!("{} exited before writing pid: {r:?}", h.id());
                }
                p = &mut pid => p,
            }
            // `fut` is dropped here while child + grandchild are running.
        };
        assert_dies(gc_pid).await;
        return;
    }
    unreachable!()
}

fn alive(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => false,
        Ok(s) => s
            .rsplit(')')
            .next()
            .and_then(|r| r.trim().chars().next())
            .map(|c| c != 'Z')
            .unwrap_or(false),
    }
}

async fn read_pid(dir: &Path) -> u32 {
    for _ in 0..200 {
        if let Ok(s) = std::fs::read_to_string(dir.join("pid")) {
            if let Ok(p) = s.trim().parse() {
                return p;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("grandchild pid never written");
}

async fn assert_dies(pid: u32) {
    for _ in 0..200 {
        if !alive(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("grandchild {pid} survived");
}

fn spawn_grandchild(dir: &Path) -> String {
    format!("sleep 300 &\necho $! > '{}'/pid", dir.to_string_lossy())
}

// ---- capabilities ---------------------------------------------------------

async fn check_caps(h: &dyn Harness, steer: bool) {
    let caps = h.capabilities().await.unwrap();
    let mut names: Vec<_> = caps.iter().map(|c| c.name.clone()).collect();
    names.sort();
    names.dedup();
    assert_eq!(
        names.len(),
        caps.len(),
        "{}: duplicate capabilities",
        h.id()
    );
    let sup = |n: &str| caps.iter().any(|c| c.name == n && c.supported);
    assert!(sup("run") && sup("stream") && sup("cancel"), "{}", h.id());
    assert_eq!(sup("steer"), steer, "{}: steer capability", h.id());
    if !steer {
        let r = h
            .steer(Message {
                role: "user".into(),
                content: "x".into(),
            })
            .await;
        assert!(r.is_err(), "{}: steer must not be emulated", h.id());
    }
}

#[tokio::test]
async fn capabilities_are_honest() {
    check_caps(&MockHarness::new("m"), false).await;
    check_caps(&SteerableMockHarness::new("sm"), true).await;
    check_caps(&claude(CLAUDE_OK).0, false).await;
    check_caps(&acp(ACP_OK).0, false).await;
}

// ---- completion exactly once ---------------------------------------------

#[tokio::test]
async fn completes_exactly_once() {
    let mock = MockHarness::new("m");
    let smock = SteerableMockHarness::new("sm").with_chunk_delay(Duration::ZERO);
    let (cc, _d1) = claude(CLAUDE_OK);
    let (ac, _d2) = acp(ACP_OK);
    for h in [&mock as &dyn Harness, &smock, &cc, &ac] {
        let r = run(h, None, false).await;
        let out = r.res.as_ref().unwrap_or_else(|e| panic!("{}: {e}", h.id()));
        assert!(!out.cancelled, "{}", h.id());
        assert_eq!(r.terminal(), 1, "{}: {:?}", h.id(), r.events);
        assert!(matches!(r.events.last(), Some(TurnEvent::Completed { .. })));
    }
}

// ---- cancel ---------------------------------------------------------------

#[tokio::test]
async fn cancel_emits_cancelled_exactly_once() {
    let mock = MockHarness::new("m");
    let smock = SteerableMockHarness::new("sm").with_chunk_delay(Duration::ZERO);
    for h in [&mock as &dyn Harness, &smock] {
        let r = run(h, None, true).await;
        assert!(r.res.as_ref().unwrap().cancelled, "{}", h.id());
        assert_eq!(r.terminal(), 1, "{}: {:?}", h.id(), r.events);
        assert!(matches!(r.events.last(), Some(TurnEvent::Cancelled { .. })));
    }

    let d1 = TempDir::new("c-cc");
    let d2 = TempDir::new("c-acp");
    let (cc, _s1) = claude(&format!("{}\nwait", spawn_grandchild(d1.path())));
    let (ac, _s2) = acp(&format!("{}\nwait", spawn_grandchild(d2.path())));
    for (h, d) in [(&cc as &dyn Harness, &d1), (&ac as &dyn Harness, &d2)] {
        let r = run_cancel_after_pid(h, d.path()).await;
        assert!(r.res.as_ref().unwrap().cancelled, "{}", h.id());
        assert_eq!(r.terminal(), 1, "{}: {:?}", h.id(), r.events);
        assert!(matches!(r.events.last(), Some(TurnEvent::Cancelled { .. })));
    }
}

// ---- process-group kill ---------------------------------------------------

#[tokio::test]
async fn cancel_kills_grandchild_claude() {
    let d = TempDir::new("gc-claude");
    let (h, _s) = claude(&format!("{}\nwait", spawn_grandchild(d.path())));
    let r = run_cancel_after_pid(&h, d.path()).await;
    assert!(r.res.unwrap().cancelled);
}

#[tokio::test]
async fn cancel_kills_grandchild_acp() {
    let d = TempDir::new("gc-acp");
    let (h, _s) = acp(&format!("{}\nwait", spawn_grandchild(d.path())));
    let r = run_cancel_after_pid(&h, d.path()).await;
    assert!(r.res.unwrap().cancelled);
}

#[tokio::test]
async fn drop_kills_grandchild() {
    let d_cc = TempDir::new("gc-drop-cc");
    let (cc, _s1) = claude(&format!("{}\nwait", spawn_grandchild(d_cc.path())));
    let d_ac = TempDir::new("gc-drop-acp");
    let (ac, _s2) = acp(&format!("{}\nwait", spawn_grandchild(d_ac.path())));
    for (h, d) in [(&cc as &dyn Harness, &d_cc), (&ac as &dyn Harness, &d_ac)] {
        run_drop_after_pid(h, d.path()).await;
    }
}

#[tokio::test]
async fn timeout_kills_grandchild_acp() {
    let d = TempDir::new("gc-timeout");
    let dir = TempDir::new("acp-t");
    let s = script(
        dir.path(),
        &format!("{ACP_PRELUDE}\n{}\nwait", spawn_grandchild(d.path())),
    );
    let h = AcpDriver::new(
        "acp",
        AcpConfig {
            command: "sh".into(),
            args: vec![s.to_string_lossy().into_owned()],
            timeout: Some(Duration::from_millis(800)),
            ..AcpConfig::default()
        },
    );
    let r = run(&h, None, false).await;
    assert!(r.res.is_err());
    assert_dies(read_pid(d.path()).await).await;
}

// ---- hostile stdout -------------------------------------------------------

#[tokio::test]
async fn claude_survives_malformed_and_oversized_lines() {
    let (h, _d) = claude(&format!(
        "echo 'not json'\necho '{{\"type\":'\nhead -c 9500000 /dev/zero | tr '\\000' a\necho\n{CLAUDE_OK}"
    ));
    let r = run(&h, None, false).await;
    let out = r
        .res
        .as_ref()
        .expect("hostile lines must not fail the turn");
    assert_eq!(out.message.content, "hello");
    assert_eq!(r.terminal(), 1);
}

#[tokio::test]
async fn acp_rejects_malformed_and_oversized_lines() {
    let (h, _d) = acp("echo 'garbage'");
    assert!(run(&h, None, false).await.res.is_err());
    let (h, _d) = acp("head -c 9500000 /dev/zero | tr '\\000' a\necho");
    assert!(run(&h, None, false).await.res.is_err());
}

// ---- child death ----------------------------------------------------------

#[tokio::test]
async fn child_death_mid_stream_is_err() {
    let (cc, _d1) = claude(
        r#"echo '{"type":"assistant","message":{"content":[{"type":"text","text":"par"}]}}'
kill -9 $$"#,
    );
    let r = run(&cc, None, false).await;
    assert!(r.res.is_err());
    assert_eq!(r.terminal(), 0);

    let (cc, _d1) = claude("exit 3");
    assert!(run(&cc, None, false).await.res.is_err());

    let (ac, _d2) = acp("kill -9 $$");
    let r = run(&ac, None, false).await;
    assert!(r.res.is_err());
    assert_eq!(r.terminal(), 0);

    let (ac, _d2) = acp(
        r#"echo '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"par"}}}}'
kill -9 $$"#,
    );
    let r = run(&ac, None, false).await;
    assert!(r.res.is_err());
    assert_eq!(r.terminal(), 0);
}
