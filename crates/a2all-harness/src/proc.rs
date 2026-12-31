//! Shared subprocess helpers: process-group lifecycle and bounded line reads.
//!
//! Subprocess drivers spawn the agent in its own process group so that
//! cancel/timeout/drop can kill the agent *and* everything it spawned.

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Default maximum accepted length of one stdout line (bytes).
pub const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;

/// Put the child in a new process group (unix) so the whole tree can be killed.
pub(crate) fn configure_group(cmd: &mut tokio::process::Command) {
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(not(unix))]
    let _ = cmd;
}

/// Kills the child's process group on drop unless disarmed. Create right
/// after spawn; call [`GroupGuard::kill`] for explicit teardown.
pub(crate) struct GroupGuard {
    pgid: Option<u32>,
}

impl GroupGuard {
    pub(crate) fn new(child: &tokio::process::Child) -> Self {
        Self { pgid: child.id() }
    }

    /// SIGKILL the whole group now (idempotent).
    pub(crate) fn kill(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            kill_pgid(pgid);
        }
    }

    /// Disarm the guard after the child has been reaped on normal exit so a
    /// reused PGID is never signalled.
    pub(crate) fn disarm(&mut self) {
        self.pgid = None;
    }
}

impl Drop for GroupGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(unix)]
fn kill_pgid(pgid: u32) {
    if pgid <= 1 {
        return;
    }
    let Ok(pid) = libc::pid_t::try_from(pgid) else {
        return;
    };
    // SAFETY: killpg has no memory-safety preconditions; a stale/invalid
    // group yields ESRCH which we ignore.
    unsafe {
        libc::killpg(pid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_pgid(_pgid: u32) {}

/// Kill the whole process group of `child`, then the child itself, and reap it.
pub(crate) async fn kill_and_reap(guard: &mut GroupGuard, child: &mut tokio::process::Child) {
    guard.kill();
    let _ = child.kill().await;
    let _ = child.wait().await;
}

/// Outcome of a bounded line read.
#[derive(Debug, PartialEq, Eq)]
pub enum BoundedLine {
    /// End of stream, nothing buffered.
    Eof,
    /// A complete line (without trailing newline) is in the buffer.
    Line,
    /// The line exceeded the limit; its remainder was discarded and the
    /// buffer cleared.
    TooLong,
}

/// Read one `\n`-terminated line into `buf` (cleared first), never holding
/// more than `max` bytes. Over-long lines are skipped to the next newline.
pub async fn read_line_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max: usize,
) -> std::io::Result<BoundedLine> {
    buf.clear();
    let mut overflow = false;
    let mut any = false;
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return Ok(if overflow {
                BoundedLine::TooLong
            } else if any {
                BoundedLine::Line
            } else {
                BoundedLine::Eof
            });
        }
        any = true;
        let (take, found) = match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => (i + 1, true),
            None => (chunk.len(), false),
        };
        if !overflow {
            let data = &chunk[..if found { take - 1 } else { take }];
            if buf.len() + data.len() > max {
                overflow = true;
                buf.clear();
            } else {
                buf.extend_from_slice(data);
            }
        }
        reader.consume(take);
        if found {
            return Ok(if overflow {
                BoundedLine::TooLong
            } else {
                BoundedLine::Line
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn bounded_lines() {
        let data = b"ab\ntoolongline\nok\nlast";
        let mut r = BufReader::with_capacity(4, &data[..]);
        let mut b = Vec::new();
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Line
        );
        assert_eq!(b, b"ab");
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::TooLong
        );
        assert!(b.is_empty());
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Line
        );
        assert_eq!(b, b"ok");
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Line
        );
        assert_eq!(b, b"last");
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Eof
        );

        let exact_and_unterminated = b"12345\n123456";
        let mut r = BufReader::with_capacity(3, &exact_and_unterminated[..]);
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Line
        );
        assert_eq!(b, b"12345");
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::TooLong
        );
        assert!(b.is_empty());
        assert_eq!(
            read_line_bounded(&mut r, &mut b, 5).await.unwrap(),
            BoundedLine::Eof
        );
    }
}
