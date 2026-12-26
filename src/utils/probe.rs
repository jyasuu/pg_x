//! Bounded subprocess probes shared by `doctor` and `psql` lookup.

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Run a probe command with a hard deadline, retaining at most `cap`
/// bytes of stdout (the rest is drained and discarded so a chatty
/// child cannot deadlock on a full pipe or grow memory). Returns the
/// retained stdout on exit within the deadline, `None` on spawn
/// failure or timeout (the child is killed).
pub fn run_probe(
    program: &str,
    args: &[&str],
    timeout: Duration,
    cap: usize,
) -> Option<(bool, Vec<u8>)> {
    let mut child = Command::new(program)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut kept = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            match stdout.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let room = cap.saturating_sub(kept.len());
                    kept.extend_from_slice(&buf[..n.min(room)]);
                }
            }
        }
        let _ = tx.send(kept);
    });
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                // The child exited but a grandchild may still hold the
                // stdout pipe open; never join the reader unbounded.
                let wait = deadline.saturating_duration_since(Instant::now());
                return rx
                    .recv_timeout(wait.max(Duration::from_millis(100)))
                    .ok()
                    .map(|out| (status.success(), out));
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                // Detach the reader: a grandchild holding the pipe
                // would otherwise block the join past the deadline.
                // Its retained buffer is capped, so it stays bounded
                // until the pipe closes.
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_times_out_and_caps_output() {
        // A wedged probe is killed at the deadline, not waited on.
        let start = Instant::now();
        assert!(run_probe("sh", &["-c", "sleep 30"], Duration::from_millis(200), 1024).is_none());
        assert!(start.elapsed() < Duration::from_secs(5));
        // Chatty output is drained but only the cap is retained.
        let (success, out) = run_probe(
            "sh",
            &["-c", "head -c 100000 /dev/zero | tr '\\0' x"],
            Duration::from_secs(5),
            1024,
        )
        .expect("probe completes");
        assert!(success);
        assert_eq!(out.len(), 1024);
        // Non-zero exit is reported, not hidden.
        let (success, _) = run_probe("sh", &["-c", "exit 3"], Duration::from_secs(5), 1024)
            .expect("probe completes");
        assert!(!success);
    }
}
