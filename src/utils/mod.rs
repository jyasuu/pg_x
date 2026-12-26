pub mod backoff;
pub mod config;
pub mod csv;
pub mod db;
pub mod error_class;
#[cfg(feature = "excel")]
pub mod excel;
pub mod format;
pub mod fs;
#[cfg(feature = "iceberg")]
pub mod iceberg_catalog;
pub mod json;
pub mod pretty;
pub mod probe;
pub mod session_loop;
pub mod signal;
pub mod tls;

/// Write one line to stderr, ignoring write failures.
///
/// `eprintln!` panics when stderr is unwritable (a full disk behind a
/// log file, `/dev/full`, a broken journal pipe). That turned the
/// top-level error report into a panic, and the panic hook's own
/// `eprintln!` into a second panic inside the hook — an abort
/// (exit 134) instead of the intended exit 1, reproduced with
/// `pgx query ... 2>/dev/full`. Operator-facing stderr lines are
/// best-effort by nature: if stderr is gone there is nowhere left to
/// report to, so the failure is dropped and the process keeps its
/// real exit path. (Tracing already behaves this way: the redacting
/// writer returns `Err` and the fmt layer ignores it.)
pub fn eprintln_quiet(args: std::fmt::Arguments<'_>) {
    use std::io::Write as _;
    let _ = writeln!(std::io::stderr().lock(), "{args}");
}

/// Write one line to stdout and flush before returning `Ok`.
///
/// Delivery paths that ack/remove only after this returns (consume
/// stdout sink, DLQ replay to stdout) must not use `println!`: it is
/// block-buffered when stdout is a pipe or file, so `Ok` would let the
/// caller ack/remove a message still sitting in the buffer — a kill -9
/// then loses it — and it panics on a broken pipe instead of surfacing
/// an error the retry/DLQ path can handle. The replicate stdout sink
/// already had this fix locally; this is the shared form.
pub fn write_stdout_line(line: &str) -> anyhow::Result<()> {
    write_line_flushed(&mut std::io::stdout().lock(), line)
}

fn write_line_flushed(out: &mut impl std::io::Write, line: &str) -> anyhow::Result<()> {
    use anyhow::Context as _;
    writeln!(out, "{line}").context("Failed to write line to stdout")?;
    out.flush().context("Failed to flush stdout")?;
    Ok(())
}

/// `eprintln!` replacement that never panics on an unwritable stderr;
/// see [`eprintln_quiet`].
#[macro_export]
macro_rules! eprintln_quiet {
    ($($arg:tt)*) => {
        $crate::utils::eprintln_quiet(format_args!($($arg)*))
    };
}

/// Write operator output to stdout, exiting 1 on write failure.
///
/// `println!` panics when stdout is unwritable for a reason other than
/// a closed pipe (SIGPIPE already covers that for one-shot commands):
/// `pgx doctor >/dev/full` died with "failed printing to stdout: No
/// space left on device", exit 101. Unlike stderr, stdout carries the
/// command's actual output, so a failed write must not be dropped
/// silently — the operator would read truncated output as complete.
/// It also must not panic: report on stderr (best-effort) and exit 1.
/// Buffering matches `println!` (line-buffered on a tty, block-buffered
/// otherwise); `main` flushes stdout at exit so a failure hiding in
/// the final buffer is reported the same way. Streaming delivery
/// paths do not use this — they return the error to retry/DLQ via
/// [`write_stdout_line`].
pub fn println_or_exit(args: std::fmt::Arguments<'_>) {
    exit_on_stdout_error(try_write_stdout(&mut std::io::stdout().lock(), args, true));
}

/// [`println_or_exit`] without the trailing newline; flushes so a
/// partial prompt line is visible before the work it announces.
pub fn print_or_exit(args: std::fmt::Arguments<'_>) {
    use std::io::Write as _;
    let mut out = std::io::stdout().lock();
    exit_on_stdout_error(try_write_stdout(&mut out, args, false).and_then(|()| out.flush()));
}

fn try_write_stdout(
    out: &mut impl std::io::Write,
    args: std::fmt::Arguments<'_>,
    newline: bool,
) -> std::io::Result<()> {
    if newline {
        writeln!(out, "{args}")
    } else {
        write!(out, "{args}")
    }
}

fn exit_on_stdout_error(result: std::io::Result<()>) {
    if let Err(e) = result {
        eprintln_quiet(format_args!("Error: failed to write to stdout: {e}"));
        std::process::exit(1);
    }
}

/// Flush stdout at process exit, reporting failure like
/// [`println_or_exit`]: block-buffered output can hide an ENOSPC
/// until the final flush, after the command itself succeeded.
pub fn flush_stdout_or_exit() {
    use std::io::Write as _;
    exit_on_stdout_error(std::io::stdout().lock().flush());
}

/// `println!` replacement for one-shot operator output; see
/// [`println_or_exit`].
#[macro_export]
macro_rules! println_or_exit {
    () => {
        $crate::utils::println_or_exit(format_args!(""))
    };
    ($($arg:tt)*) => {
        $crate::utils::println_or_exit(format_args!($($arg)*))
    };
}

/// `print!` replacement for one-shot operator output; see
/// [`print_or_exit`].
#[macro_export]
macro_rules! print_or_exit {
    ($($arg:tt)*) => {
        $crate::utils::print_or_exit(format_args!($($arg)*))
    };
}

#[cfg(test)]
mod eprintln_quiet_tests {
    use std::io::Write as _;

    struct FailingWriter;
    impl std::io::Write for FailingWriter {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::from_raw_os_error(28)) // ENOSPC, /dev/full
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::from_raw_os_error(28))
        }
    }

    #[test]
    fn quiet_line_write_ignores_writer_failure() {
        // The exact operation eprintln_quiet performs, against a
        // writer that always fails: must return, not panic.
        let mut w = FailingWriter;
        let result = writeln!(w, "{}", format_args!("Error: {}", "boom"));
        assert!(result.is_err(), "writer really fails");
        // And the public entry point itself is callable (real stderr
        // in the test harness accepts the line).
        crate::eprintln_quiet!("eprintln_quiet smoke {}", 1);
    }
    #[test]
    fn stdout_line_flushes_and_broken_pipe_is_error_not_panic() {
        #[derive(Default)]
        struct RecordingWriter {
            buf: Vec<u8>,
            flushed: bool,
        }
        impl std::io::Write for RecordingWriter {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.buf.extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.flushed = true;
                Ok(())
            }
        }
        let mut w = RecordingWriter::default();
        super::write_line_flushed(&mut w, "{\"id\":1}").unwrap();
        assert_eq!(w.buf, b"{\"id\":1}\n");
        assert!(w.flushed, "must flush before Ok so ack/remove is safe");

        let mut failing = FailingWriter;
        assert!(super::write_line_flushed(&mut failing, "x").is_err());
    }
    #[test]
    fn operator_stdout_write_failure_is_error_not_panic() {
        // The write behind println_or_exit/print_or_exit against an
        // ENOSPC writer must surface Err (which the wrapper turns
        // into stderr + exit 1), never panic like println! does on
        // /dev/full. The exit itself is exercised by the CLI e2e.
        let mut failing = FailingWriter;
        assert!(super::try_write_stdout(&mut failing, format_args!("x"), true).is_err());
        assert!(super::try_write_stdout(&mut failing, format_args!("x"), false).is_err());

        let mut buf: Vec<u8> = Vec::new();
        super::try_write_stdout(&mut buf, format_args!("a {}", 1), true).unwrap();
        super::try_write_stdout(&mut buf, format_args!("b"), false).unwrap();
        assert_eq!(buf, b"a 1\nb");
        crate::println_or_exit!("println_or_exit smoke {}", 1);
    }
}
