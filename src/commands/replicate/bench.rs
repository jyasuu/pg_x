//! Reproducible benchmark harness (A7 performance evidence).
//!
//! These are `#[ignore]`d tests, not pass/fail gates: run them in release
//! mode via `scripts/bench.sh` (see `docs/benchmarks.md` for methodology
//! and scope limits). They measure the pipeline stages that can be
//! measured honestly without a live PostgreSQL or broker:
//!
//! - event JSON serialization (the stdout sink's core cost),
//! - `--where` filter + column transforms on top of serialization,
//! - sequential webhook delivery to a local keep-alive HTTP server
//!   (the replicate path delivers one event at a time and acks after the
//!   sink confirms, so sequential latency *is* the throughput ceiling
//!   for a single stream — see docs/benchmarks.md).
//!
//! End-to-end numbers (PG WAL decode -> sink) need a real PostgreSQL and
//! are env-gated elsewhere; this harness deliberately does not claim them.

#![cfg(test)]

use crate::replication::event::{ColVal, Row, WalEvent};
use std::time::{Duration, Instant};

/// Fixed workload: one `public.orders` insert, six columns, ~180 bytes of
/// JSON. Kept identical across stages so numbers are comparable run to run.
fn workload_event() -> WalEvent {
    let mut new = Row::new();
    for (k, v) in [
        ("id", "12345"),
        ("status", "active"),
        ("amount", "250.50"),
        ("email", "user@example.com"),
        ("note", "internal"),
        ("customer_name", "Ada"),
    ] {
        new.insert(k.into(), ColVal::Text(v.into()));
    }
    WalEvent::Insert {
        event_id: Some("bench-event-00000001".into()),
        rel_id: 1,
        schema: "public".into(),
        table: "orders".into(),
        schema_version: Some("bench1".into()),
        snapshot: false,
        new,
    }
}

fn bench_n(default: u32) -> u32 {
    std::env::var("PGX_BENCH_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn report(label: &str, n: u32, elapsed: Duration) {
    let ns = elapsed.as_nanos() as f64 / f64::from(n);
    println!(
        "{label}: {ns:.0} ns/event ({:.0} events/sec, n={n})",
        1e9 / ns
    );
}

#[cfg(feature = "webhook")]
fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 * pct / 100.0).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx]
}

#[test]
#[ignore]
fn bench_serialize_and_pipeline() {
    use super::filter::RowFilter;
    use super::transforms::ColumnTransforms;

    let n = bench_n(200_000);
    let event = workload_event();
    let json_len = serde_json::to_vec(&event).unwrap().len();
    println!("workload: public.orders insert, 6 cols, {json_len} bytes JSON");

    // Stage 1: JSON serialization alone (stdout sink core cost).
    let t = Instant::now();
    let mut bytes = 0usize;
    for _ in 0..n {
        bytes += serde_json::to_vec(&event).unwrap().len();
    }
    report("serialize json", n, t.elapsed());
    std::hint::black_box(bytes);

    // Stage 2: serialize to a sink writer (stdout path, no allocation of
    // the full Vec per event beyond serde's internal buffer).
    let t = Instant::now();
    for _ in 0..n {
        serde_json::to_writer(std::io::sink(), &event).unwrap();
    }
    report("serialize to writer (stdout sink)", n, t.elapsed());

    // Stage 3: full local pipeline per event — clone (session hands the
    // sink an owned event), where-filter, drop+rename+mask, serialize.
    let filter = RowFilter::from_sources(
        &[],
        &["public.orders:status = 'active' AND amount > 100".to_string()],
    )
    .unwrap();
    let transforms = ColumnTransforms::from_sources(
        &[],
        &[],
        &[],
        &["public.orders:note".to_string()],
        &["public.orders:customer_name=name".to_string()],
        &["public.orders:email".to_string()],
    )
    .unwrap();
    let t = Instant::now();
    let mut forwarded = 0u32;
    for _ in 0..n {
        let mut e = event.clone();
        if filter.should_forward(&e) {
            transforms.apply(&mut e);
            forwarded += serde_json::to_vec(&e).unwrap().len() as u32;
        }
    }
    report("clone+where+drop/rename/mask+serialize", n, t.elapsed());
    std::hint::black_box(forwarded);
}

/// Sequential webhook delivery against a local keep-alive HTTP/1.1 server.
/// One request in flight at a time, matching the replicate session's
/// deliver-then-ack loop. Reports throughput and per-event p50/p99.
#[cfg(feature = "webhook")]
#[test]
#[ignore]
fn bench_webhook_sequential() {
    use crate::downstream::delivery::webhook::Webhook;
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            // Accept loop: reqwest may open a fresh connection if the
            // pooled one drops; serve each connection until EOF.
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut chunk = [0u8; 4096];
                    loop {
                        // Read one request: headers, then content-length body.
                        let header_end = loop {
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break pos + 4;
                            }
                            match stream.read(&mut chunk).await {
                                Ok(0) | Err(_) => return,
                                Ok(m) => buf.extend_from_slice(&chunk[..m]),
                            }
                        };
                        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                        let content_len: usize = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|v| v.trim().parse().ok())
                            })
                            .unwrap_or(0);
                        while buf.len() < header_end + content_len {
                            match stream.read(&mut chunk).await {
                                Ok(0) | Err(_) => return,
                                Ok(m) => buf.extend_from_slice(&chunk[..m]),
                            }
                        }
                        buf.drain(..header_end + content_len);
                        if stream
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });

        let url = format!("http://{addr}/hook");
        let webhook = Webhook::with_retries(0);
        let body = serde_json::to_value(workload_event()).unwrap();
        let headers = HashMap::new();
        // Warm up connection pool / JIT-free steady state.
        for _ in 0..50 {
            webhook
                .post(&url, &headers, &body, Some("bench-event-00000001"))
                .await
                .unwrap();
        }
        let mut latencies = Vec::with_capacity(n as usize);
        let t = Instant::now();
        for _ in 0..n {
            let start = Instant::now();
            webhook
                .post(&url, &headers, &body, Some("bench-event-00000001"))
                .await
                .unwrap();
            latencies.push(start.elapsed());
        }
        let elapsed = t.elapsed();
        report("webhook sequential (local keep-alive)", n, elapsed);
        latencies.sort();
        println!(
            "webhook latency: p50={:?} p99={:?} max={:?}",
            percentile(&latencies, 50.0),
            percentile(&latencies, 99.0),
            latencies.last().copied().unwrap_or_default()
        );
        server.abort();
    });
}
