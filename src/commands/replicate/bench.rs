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
//!   for a single stream — see docs/benchmarks.md),
//! - sequential and concurrent Elasticsearch ack-confirmed pushes
//!   against a stub `_bulk` endpoint (the ack-safe path resolves only
//!   after ES confirms; sequential delivery is one `_bulk` POST per
//!   event, concurrent pushes coalesce into shared batches),
//! - sequential and multi-handle RabbitMQ publisher-confirm pushes
//!   against a real broker when `PGX_BENCH_AMQP_URL` is set (skipped
//!   otherwise; the confirm covers routing + persistence to a durable
//!   queue, so this stage includes broker disk behaviour),
//! - sequential and shared-producer concurrent Kafka sends against a
//!   real broker when `PGX_BENCH_KAFKA_BROKERS` is set (skipped
//!   otherwise; needs `--features kafka`; `acks=all` idempotent
//!   producer, librdkafka default linger included in the sequential
//!   number),
//! - sequential and shared-handle concurrent NATS JetStream publishes
//!   against a real server when `PGX_BENCH_NATS_URL` is set (skipped
//!   otherwise; the publish resolves only after the JetStream
//!   persistence ack).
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

#[cfg(any(
    feature = "webhook",
    feature = "elasticsearch",
    feature = "rabbitmq",
    feature = "kafka",
    feature = "nats"
))]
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
/// Local keep-alive HTTP/1.1 stub: reads each request (headers +
/// content-length body) and replies 200 with `response_body`.
/// Returns the bound address and the accept-loop task.
#[cfg(any(feature = "webhook", feature = "elasticsearch"))]
async fn spawn_stub_http(
    response_body: &'static [u8],
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
                    // One write for head+body: two small writes would
                    // trip Nagle against the client's delayed ACK and
                    // add a ~40 ms stall that says nothing about pgx.
                    let mut response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                        response_body.len()
                    )
                    .into_bytes();
                    response.extend_from_slice(response_body);
                    if stream.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, server)
}

#[cfg(feature = "webhook")]
#[test]
#[ignore]
fn bench_webhook_sequential() {
    use crate::downstream::delivery::webhook::Webhook;
    use std::collections::HashMap;

    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (addr, server) = spawn_stub_http(b"").await;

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

/// Ack-confirmed Elasticsearch pushes against a stub `_bulk` endpoint
/// that confirms instantly. Sequential delivery (the replicate
/// session's deliver-then-ack loop) is one `_bulk` POST per event —
/// that round trip is the single-stream ceiling the ack-safe design
/// pays. The concurrent phase shows the coalescing the same path gets
/// when pushes overlap (consume fan-out, parallel sessions): pushes
/// arriving while a flush is in flight share its batch. The stub does
/// no indexing, so these numbers are pgx-side overhead plus loopback,
/// not real Elasticsearch throughput.
#[cfg(feature = "elasticsearch")]
#[test]
#[ignore]
fn bench_elasticsearch_confirmed() {
    use crate::downstream::delivery::elasticsearch::Elasticsearch;
    use std::sync::Arc;

    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (addr, server) = spawn_stub_http(br#"{"errors":false,"items":[]}"#).await;
        let es = Arc::new(Elasticsearch::new(&format!("http://{addr}")).unwrap());
        let doc = serde_json::to_string(&workload_event()).unwrap();

        // Warm up connection pool / steady state.
        for _ in 0..50 {
            es.push_raw("bench", Some("bench-event-00000001"), &doc)
                .await
                .unwrap();
        }

        let mut latencies = Vec::with_capacity(n as usize);
        let t = Instant::now();
        for _ in 0..n {
            let start = Instant::now();
            es.push_raw("bench", Some("bench-event-00000001"), &doc)
                .await
                .unwrap();
            latencies.push(start.elapsed());
        }
        report(
            "elasticsearch confirmed sequential (stub _bulk)",
            n,
            t.elapsed(),
        );
        latencies.sort();
        println!(
            "elasticsearch latency: p50={:?} p99={:?} max={:?}",
            percentile(&latencies, 50.0),
            percentile(&latencies, 99.0),
            latencies.last().copied().unwrap_or_default()
        );

        // Concurrent pushes: 8 tasks share the buffer, so flushes
        // coalesce instead of one POST per event.
        let workers = 8u32;
        let per_worker = n / workers;
        let t = Instant::now();
        let mut joins = Vec::new();
        for _ in 0..workers {
            let es = Arc::clone(&es);
            let doc = doc.clone();
            joins.push(tokio::spawn(async move {
                for _ in 0..per_worker {
                    es.push_raw("bench", Some("bench-event-00000001"), &doc)
                        .await
                        .unwrap();
                }
            }));
        }
        for join in joins {
            join.await.unwrap();
        }
        report(
            "elasticsearch confirmed 8-concurrent (stub _bulk)",
            per_worker * workers,
            t.elapsed(),
        );
        server.abort();
    });
}

/// Publisher-confirm RabbitMQ pushes against a real broker
/// (`PGX_BENCH_AMQP_URL`; skipped with a printed note when unset, so
/// `scripts/bench.sh` still runs broker-free). Sequential delivery is
/// the replicate session's shape: publish, wait for the broker
/// confirm (mandatory + persistent + durable queue, so the confirm
/// covers routing and persistence), then ack the slot — that round
/// trip is the single-stream ceiling. The concurrent phase uses one
/// handle (connection+channel) per task, modelling parallel sessions;
/// a single handle serializes publishes by design (its lock makes
/// reconnect-after-failure race-free), so concurrency must come from
/// more sessions, not more tasks on one handle.
#[cfg(feature = "rabbitmq")]
#[test]
#[ignore]
fn bench_rabbitmq_confirmed() {
    use crate::downstream::delivery::rabbitmq::Rabbitmq;
    use lapin::options::{QueueBindOptions, QueueDeclareOptions};
    use lapin::{types::FieldTable, Connection, ConnectionProperties};
    use std::sync::Arc;

    let Ok(url) = std::env::var("PGX_BENCH_AMQP_URL") else {
        println!("rabbitmq confirmed: SKIPPED (PGX_BENCH_AMQP_URL unset)");
        return;
    };
    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let exchange = format!("pgx-bench-{suffix}");
        let queue = format!("pgx-bench-q-{suffix}");
        let body = serde_json::to_vec(&workload_event()).unwrap();
        let headers = vec![(
            "pgx-event-id".to_string(),
            "bench-event-00000001".to_string(),
        )];

        let publisher = Rabbitmq::connect(&url).await.unwrap();
        publisher.declare_exchange(&exchange).await.unwrap();
        let conn = Connection::connect(&url, ConnectionProperties::default())
            .await
            .unwrap();
        let channel = conn.create_channel().await.unwrap();
        channel
            .queue_declare(
                &queue,
                QueueDeclareOptions {
                    durable: true,
                    auto_delete: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        channel
            .queue_bind(
                &queue,
                &exchange,
                "pgx.wal",
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .unwrap();

        // Warm up connection / broker steady state.
        for _ in 0..50 {
            publisher
                .publish_with_message_id(
                    &exchange,
                    "pgx.wal",
                    &headers,
                    &body,
                    Some("bench-event-00000001"),
                )
                .await
                .unwrap();
        }

        let mut latencies = Vec::with_capacity(n as usize);
        let t = Instant::now();
        for _ in 0..n {
            let start = Instant::now();
            publisher
                .publish_with_message_id(
                    &exchange,
                    "pgx.wal",
                    &headers,
                    &body,
                    Some("bench-event-00000001"),
                )
                .await
                .unwrap();
            latencies.push(start.elapsed());
        }
        report(
            "rabbitmq confirmed sequential (real broker)",
            n,
            t.elapsed(),
        );
        latencies.sort();
        println!(
            "rabbitmq latency: p50={:?} p99={:?} max={:?}",
            percentile(&latencies, 50.0),
            percentile(&latencies, 99.0),
            latencies.last().copied().unwrap_or_default()
        );

        // Concurrent: 8 handles (parallel sessions), same exchange.
        let workers = 8u32;
        let per_worker = n / workers;
        let mut handles = Vec::new();
        for _ in 0..workers {
            handles.push(Arc::new(Rabbitmq::connect(&url).await.unwrap()));
        }
        let t = Instant::now();
        let mut joins = Vec::new();
        for handle in handles {
            let exchange = exchange.clone();
            let headers = headers.clone();
            let body = body.clone();
            joins.push(tokio::spawn(async move {
                for _ in 0..per_worker {
                    handle
                        .publish_with_message_id(
                            &exchange,
                            "pgx.wal",
                            &headers,
                            &body,
                            Some("bench-event-00000001"),
                        )
                        .await
                        .unwrap();
                }
            }));
        }
        for join in joins {
            join.await.unwrap();
        }
        report(
            "rabbitmq confirmed 8-handles (real broker)",
            per_worker * workers,
            t.elapsed(),
        );
    });
}

/// Idempotent-producer Kafka sends against a real broker
/// (`PGX_BENCH_KAFKA_BROKERS`; skipped with a printed note when unset,
/// so `scripts/bench.sh` still runs broker-free — note the stage also
/// needs `--features kafka`, which is not a default feature because it
/// links librdkafka). Sequential delivery is the replicate session's
/// shape: send one record, wait for the broker ack (`acks=all`,
/// idempotent producer — the exact `producer_config` the sink uses,
/// including librdkafka's default `linger.ms`), then ack the slot.
/// That round trip, linger included, is the single-stream ceiling.
/// The concurrent phase shares one producer across 8 tasks: unlike the
/// RabbitMQ handle, a librdkafka producer is built for concurrent
/// sends and batches them, so this shows what pipelining recovers
/// without extra sessions.
#[cfg(feature = "kafka")]
#[test]
#[ignore]
fn bench_kafka_confirmed() {
    use crate::downstream::delivery::kafka::Kafka;
    use std::sync::Arc;

    let Ok(brokers) = std::env::var("PGX_BENCH_KAFKA_BROKERS") else {
        println!("kafka confirmed: SKIPPED (PGX_BENCH_KAFKA_BROKERS unset)");
        return;
    };
    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let topic = format!("pgx-bench-{suffix}");
        let body = serde_json::to_string(&workload_event()).unwrap();
        let headers = vec![(
            "pgx-event-id".to_string(),
            "bench-event-00000001".to_string(),
        )];
        let kafka = Arc::new(Kafka::connect(&brokers).unwrap());

        // Warm up producer / topic auto-creation / broker steady state.
        for _ in 0..50 {
            kafka
                .send(&topic, Some("orders"), &headers, &body)
                .await
                .unwrap();
        }

        let mut latencies = Vec::with_capacity(n as usize);
        let t = Instant::now();
        for _ in 0..n {
            let start = Instant::now();
            kafka
                .send(&topic, Some("orders"), &headers, &body)
                .await
                .unwrap();
            latencies.push(start.elapsed());
        }
        report("kafka confirmed sequential (real broker)", n, t.elapsed());
        latencies.sort();
        println!(
            "kafka latency: p50={:?} p99={:?} max={:?}",
            percentile(&latencies, 50.0),
            percentile(&latencies, 99.0),
            latencies.last().copied().unwrap_or_default()
        );

        // Concurrent: 8 tasks, one shared producer (librdkafka batches).
        let workers = 8u32;
        let per_worker = n / workers;
        let t = Instant::now();
        let mut joins = Vec::new();
        for _ in 0..workers {
            let kafka = Arc::clone(&kafka);
            let topic = topic.clone();
            let headers = headers.clone();
            let body = body.clone();
            joins.push(tokio::spawn(async move {
                for _ in 0..per_worker {
                    kafka
                        .send(&topic, Some("orders"), &headers, &body)
                        .await
                        .unwrap();
                }
            }));
        }
        for join in joins {
            join.await.unwrap();
        }
        report(
            "kafka confirmed 8-concurrent shared producer (real broker)",
            per_worker * workers,
            t.elapsed(),
        );
    });
}

/// JetStream-ack NATS publishes against a real server
/// (`PGX_BENCH_NATS_URL`; skipped with a printed note when unset, so
/// `scripts/bench.sh` still runs broker-free). Sequential delivery is
/// the replicate session's shape: publish, wait for the JetStream
/// persistence ack, then ack the slot — that round trip is the
/// single-stream ceiling. The concurrent phase shares one handle
/// across 8 tasks; the underlying client multiplexes over one
/// connection, so this shows what pipelining recovers without extra
/// sessions.
#[cfg(feature = "nats")]
#[test]
#[ignore]
fn bench_nats_confirmed() {
    use crate::downstream::delivery::nats::Nats;
    use std::sync::Arc;

    let Ok(url) = std::env::var("PGX_BENCH_NATS_URL") else {
        println!("nats confirmed: SKIPPED (PGX_BENCH_NATS_URL unset)");
        return;
    };
    let n = bench_n(2_000);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream = format!("PGX_BENCH_{suffix}");
        let subject = format!("pgx.bench.{suffix}");
        let body = serde_json::to_vec(&workload_event()).unwrap();
        // Unique message id per publish: JetStream dedupes on
        // Nats-Msg-Id inside its window, so reusing one id would ack
        // without storing and inflate the number. The real sink sends
        // the per-event id, so the bench does too.
        let headers = |i: u32| {
            vec![
                ("Nats-Msg-Id".to_string(), format!("bench-event-{i:08}")),
                ("pgx-event-id".to_string(), format!("bench-event-{i:08}")),
            ]
        };
        let nats = Arc::new(Nats::connect(&url).await.unwrap());
        nats.ensure_stream(&stream, &subject).await.unwrap();

        // Warm up connection / server steady state.
        for i in 0..50 {
            nats.publish(&subject, &headers(i), &body).await.unwrap();
        }

        let mut latencies = Vec::with_capacity(n as usize);
        let t = Instant::now();
        for i in 0..n {
            let start = Instant::now();
            nats.publish(&subject, &headers(1_000_000 + i), &body)
                .await
                .unwrap();
            latencies.push(start.elapsed());
        }
        report("nats confirmed sequential (real server)", n, t.elapsed());
        latencies.sort();
        println!(
            "nats latency: p50={:?} p99={:?} max={:?}",
            percentile(&latencies, 50.0),
            percentile(&latencies, 99.0),
            latencies.last().copied().unwrap_or_default()
        );

        // Concurrent: 8 tasks, one shared handle/connection.
        let workers = 8u32;
        let per_worker = n / workers;
        let t = Instant::now();
        let mut joins = Vec::new();
        for w in 0..workers {
            let nats = Arc::clone(&nats);
            let subject = subject.clone();
            let body = body.clone();
            joins.push(tokio::spawn(async move {
                for i in 0..per_worker {
                    let id = format!("bench-event-c{w}-{i:08}");
                    let headers = vec![
                        ("Nats-Msg-Id".to_string(), id.clone()),
                        ("pgx-event-id".to_string(), id),
                    ];
                    nats.publish(&subject, &headers, &body).await.unwrap();
                }
            }));
        }
        for join in joins {
            join.await.unwrap();
        }
        report(
            "nats confirmed 8-concurrent shared handle (real server)",
            per_worker * workers,
            t.elapsed(),
        );
    });
}
