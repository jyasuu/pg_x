//! Lightweight Prometheus metrics + health endpoint for `pgx replicate`.
//!
//! Hand-rolled on purpose: a handful of atomics and a minimal HTTP/1.1
//! responder over tokio's TcpListener, so the ops surface adds no new
//! dependency and no web framework to the binary (lightweight principle:
//! metrics/health use the lightest implementation). Opt-in via
//! `--metrics-addr`; when unset, nothing is bound and counters are not
//! even allocated.
//!
//! Endpoints:
//! - `GET /metrics` — Prometheus text exposition.
//! - `GET /healthz` — 200 while the process is up (liveness).
//! - `GET /readyz` — 200 only while a replication session is streaming
//!   (readiness); 503 during startup, snapshot copy, and reconnect waits.
//!
//! Slot gauges come from the slot-health monitor, so they appear only
//! when that monitor is enabled (`--slot-health-interval-secs` > 0, the
//! default) and has completed a poll. DLQ depth gauges appear when the
//! DLQ is enabled; the JSONL file is re-scanned only when its
//! (length, mtime) stamp changes, so steady-state scrapes are free.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};

use crate::dlq::{DlqDepth, DlqStore};
use crate::utils::error_class::ErrorClass;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

/// Ways a Postgres-sink event can fail to land without failing delivery.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ApplierDivergence {
    SkippedEvent,
    ZeroRowUpdate,
}

impl ApplierDivergence {
    pub(crate) const ALL: [Self; 2] = [Self::SkippedEvent, Self::ZeroRowUpdate];

    fn index(self) -> usize {
        match self {
            Self::SkippedEvent => 0,
            Self::ZeroRowUpdate => 1,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::SkippedEvent => "skipped_event",
            Self::ZeroRowUpdate => "zero_row_update",
        }
    }
}

/// Counters/gauges shared between the session, the slot monitor, and the
/// HTTP responder. All updates are relaxed atomics: metrics must never
/// add synchronization to the delivery path.
#[derive(Debug)]
pub(crate) struct Metrics {
    started: Instant,
    events_delivered: AtomicU64,
    delivery_failures: AtomicU64,
    /// Same failures split by operator error class (see
    /// `utils::error_class`): alert on `operator` immediately,
    /// `non_retryable` means a poison event, `retryable` only if it
    /// persists.
    delivery_failures_by_class: [AtomicU64; 3],
    dlq_written: AtomicU64,
    /// Postgres-applier divergences by kind (skipped_event /
    /// zero_row_update): the target silently missing a row is the one
    /// failure delivery counters cannot see, so it gets its own series
    /// to alert on instead of only a WARN line.
    applier_divergences: [AtomicU64; 2],
    sessions_started: AtomicU64,
    ready: AtomicBool,
    slot_seen: AtomicBool,
    slot_active: AtomicBool,
    /// -1 = unknown (not polled yet, or PG reported NULL).
    slot_lag_bytes: AtomicI64,
    slot_retained_wal_bytes: AtomicI64,
    /// DLQ store + last scanned depth, cached by file stamp so a
    /// Prometheus scrape does not re-read the JSONL file unless a
    /// record was appended/removed since the previous scrape.
    dlq_gauge: Mutex<Option<DlqGauge>>,
}

struct DlqGauge {
    store: Arc<DlqStore>,
    stamp: Option<(u64, Option<std::time::SystemTime>)>,
    depth: Option<DlqDepth>,
}

impl std::fmt::Debug for DlqGauge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DlqGauge")
            .field("path", &self.store.path())
            .field("depth", &self.depth)
            .finish()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub(crate) fn new() -> Self {
        Self {
            started: Instant::now(),
            events_delivered: AtomicU64::new(0),
            delivery_failures: AtomicU64::new(0),
            delivery_failures_by_class: [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
            dlq_written: AtomicU64::new(0),
            applier_divergences: [AtomicU64::new(0), AtomicU64::new(0)],
            sessions_started: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            slot_seen: AtomicBool::new(false),
            slot_active: AtomicBool::new(false),
            slot_lag_bytes: AtomicI64::new(-1),
            slot_retained_wal_bytes: AtomicI64::new(-1),
            dlq_gauge: Mutex::new(None),
        }
    }

    pub(crate) fn inc_delivered(&self) {
        self.events_delivered.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_delivery_failure(&self, class: ErrorClass) {
        self.delivery_failures.fetch_add(1, Ordering::Relaxed);
        self.delivery_failures_by_class[class.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_applier_divergence(&self, kind: ApplierDivergence) {
        self.applier_divergences[kind.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_dlq_written(&self) {
        self.dlq_written.fetch_add(1, Ordering::Relaxed);
    }

    /// Attach the DLQ store so `/metrics` can report live depth
    /// (`pgx_dlq_depth`), not just this process's write count. Called
    /// once after DLQ resolution; without it (DLQ disabled) the depth
    /// gauges are absent rather than misleadingly zero.
    pub(crate) fn set_dlq_store(&self, store: Arc<DlqStore>) {
        *self.dlq_gauge.lock().unwrap_or_else(|p| p.into_inner()) = Some(DlqGauge {
            store,
            stamp: None,
            depth: None,
        });
    }

    fn dlq_depth(&self) -> Option<DlqDepth> {
        let mut guard = self.dlq_gauge.lock().unwrap_or_else(|p| p.into_inner());
        let gauge = guard.as_mut()?;
        let stamp = match std::fs::metadata(gauge.store.path()) {
            Ok(meta) => (meta.len(), meta.modified().ok()),
            // No file yet = no dead letters yet.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (0, None),
            Err(_) => return None,
        };
        if gauge.stamp == Some(stamp) {
            return gauge.depth;
        }
        match gauge.store.depth() {
            Ok(depth) => {
                gauge.stamp = Some(stamp);
                gauge.depth = Some(depth);
                Some(depth)
            }
            Err(e) => {
                // Omit the gauges rather than report a stale depth as
                // current; the next scrape retries the scan.
                warn!(error = %e, "DLQ depth scan failed; omitting pgx_dlq_depth");
                gauge.stamp = None;
                gauge.depth = None;
                None
            }
        }
    }

    pub(crate) fn inc_sessions_started(&self) {
        self.sessions_started.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Relaxed);
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    pub(crate) fn observe_slot(
        &self,
        active: bool,
        lag_bytes: Option<i64>,
        retained_wal_bytes: Option<i64>,
    ) {
        self.slot_seen.store(true, Ordering::Relaxed);
        self.slot_active.store(active, Ordering::Relaxed);
        self.slot_lag_bytes
            .store(lag_bytes.unwrap_or(-1), Ordering::Relaxed);
        self.slot_retained_wal_bytes
            .store(retained_wal_bytes.unwrap_or(-1), Ordering::Relaxed);
    }

    /// Prometheus text exposition format.
    pub(crate) fn render(&self) -> String {
        let mut out = String::with_capacity(1024);
        let counter = |out: &mut String, name: &str, help: &str, value: u64| {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} counter");
            let _ = writeln!(out, "{name} {value}");
        };
        let gauge = |out: &mut String, name: &str, help: &str, value: i64| {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} gauge");
            let _ = writeln!(out, "{name} {value}");
        };

        counter(
            &mut out,
            "pgx_events_delivered_total",
            "Events successfully delivered to the downstream sink (snapshot rows included).",
            self.events_delivered.load(Ordering::Relaxed),
        );
        counter(
            &mut out,
            "pgx_delivery_failures_total",
            "Events whose delivery failed after all retries (stream stops without ack; event is redelivered).",
            self.delivery_failures.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP pgx_delivery_failures_by_class_total Delivery failures by operator error class (retryable/non_retryable/operator)."
        );
        let _ = writeln!(out, "# TYPE pgx_delivery_failures_by_class_total counter");
        for class in ErrorClass::ALL {
            let _ = writeln!(
                out,
                "pgx_delivery_failures_by_class_total{{class=\"{}\"}} {}",
                class.as_str(),
                self.delivery_failures_by_class[class.index()].load(Ordering::Relaxed)
            );
        }
        counter(
            &mut out,
            "pgx_dlq_written_total",
            "Dead-letter copies written for undelivered events.",
            self.dlq_written.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP pgx_applier_divergences_total Postgres sink events that did not land on the target (skipped_event: no usable WHERE; zero_row_update: addressed row missing on target). Target has diverged; re-sync or backfill."
        );
        let _ = writeln!(out, "# TYPE pgx_applier_divergences_total counter");
        for kind in ApplierDivergence::ALL {
            let _ = writeln!(
                out,
                "pgx_applier_divergences_total{{kind=\"{}\"}} {}",
                kind.as_str(),
                self.applier_divergences[kind.index()].load(Ordering::Relaxed)
            );
        }
        if let Some(depth) = self.dlq_depth() {
            gauge(
                &mut out,
                "pgx_dlq_depth",
                "Live dead-letter records waiting for replay (all writers, not just this process).",
                depth.live as i64,
            );
            gauge(
                &mut out,
                "pgx_dlq_corrupt_lines",
                "Unparseable lines in the DLQ file (e.g. a torn write after a crash).",
                depth.corrupt_lines as i64,
            );
            if let Some(oldest) = depth.oldest_created_at_epoch {
                gauge(
                    &mut out,
                    "pgx_dlq_oldest_age_seconds",
                    "Age of the oldest live dead-letter record.",
                    (chrono::Utc::now().timestamp() - oldest).max(0),
                );
            }
        }
        counter(
            &mut out,
            "pgx_sessions_started_total",
            "Replication sessions started (1 + reconnects).",
            self.sessions_started.load(Ordering::Relaxed),
        );
        gauge(
            &mut out,
            "pgx_ready",
            "1 while a replication session is streaming, 0 during startup/snapshot/reconnect.",
            i64::from(self.is_ready()),
        );
        gauge(
            &mut out,
            "pgx_uptime_seconds",
            "Seconds since the replicate process started serving metrics.",
            self.started.elapsed().as_secs() as i64,
        );
        if self.slot_seen.load(Ordering::Relaxed) {
            gauge(
                &mut out,
                "pgx_slot_active",
                "1 while the replication slot is active.",
                i64::from(self.slot_active.load(Ordering::Relaxed)),
            );
            let lag = self.slot_lag_bytes.load(Ordering::Relaxed);
            if lag >= 0 {
                gauge(
                    &mut out,
                    "pgx_slot_lag_bytes",
                    "Bytes between the slot confirmed_flush_lsn and current WAL.",
                    lag,
                );
            }
            let retained = self.slot_retained_wal_bytes.load(Ordering::Relaxed);
            if retained >= 0 {
                gauge(
                    &mut out,
                    "pgx_slot_retained_wal_bytes",
                    "WAL bytes retained by the slot (current WAL - restart_lsn).",
                    retained,
                );
            }
        }
        out
    }
}

/// Bind `addr` and serve metrics/health until the handle is aborted.
/// Binding happens synchronously so a bad address fails startup loudly
/// instead of silently running without an ops endpoint.
/// Hard cap on simultaneous metrics/health connections. Each accepted
/// connection costs a task and a socket for up to the 5s read timeout,
/// so without a cap a peer that opens connections and never sends
/// (slow-loris shape) could grow tasks/sockets without bound on an
/// endpoint operators may bind beyond loopback. Scrapers and probes
/// need a handful; excess connections get an immediate 503 instead of
/// a task.
const MAX_CONCURRENT_CONNS: usize = 32;

pub(crate) async fn spawn_server(
    addr: SocketAddr,
    metrics: Arc<Metrics>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    spawn_server_with_limit(addr, metrics, MAX_CONCURRENT_CONNS).await
}

async fn spawn_server_with_limit(
    addr: SocketAddr,
    metrics: Arc<Metrics>,
    max_conns: usize,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Failed to bind metrics endpoint on {addr}"))?;
    let bound = listener.local_addr().unwrap_or(addr);
    info!(addr = %bound, "Metrics/health endpoint listening (/metrics, /healthz, /readyz)");
    let permits = Arc::new(Semaphore::new(max_conns));
    Ok((
        bound,
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((mut stream, _peer)) => match permits.clone().try_acquire_owned() {
                        Ok(permit) => {
                            let metrics = metrics.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if let Err(e) = handle_conn(stream, &metrics).await {
                                    debug!(error = %e, "Metrics connection failed");
                                }
                            });
                        }
                        Err(_) => {
                            // At capacity: answer inline (the body is
                            // tiny and fits the socket buffer) rather
                            // than spawning the unbounded task this
                            // cap exists to prevent.
                            let body = "too many connections\n";
                            let response = format!(
                                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ =
                                tokio::time::timeout(std::time::Duration::from_secs(1), async {
                                    stream.write_all(response.as_bytes()).await?;
                                    stream.shutdown().await?;
                                    // Drain the unread request before
                                    // closing, or the close becomes a
                                    // RST that can eat the 503.
                                    let mut sink = [0u8; 1024];
                                    loop {
                                        match stream.read(&mut sink).await {
                                            Ok(0) | Err(_) => break,
                                            Ok(_) => {}
                                        }
                                    }
                                    std::io::Result::Ok(())
                                })
                                .await;
                        }
                    },
                    Err(e) => {
                        warn!(error = %e, "Metrics endpoint accept failed; retrying");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        }),
    ))
}

/// Answer one HTTP request and close. Only the request line is parsed;
/// headers/body are ignored (scrapers and probes send plain GETs).
async fn handle_conn(mut stream: TcpStream, metrics: &Metrics) -> std::io::Result<()> {
    let mut buf = [0u8; 4096];
    let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "metrics read timeout"))??;
    let request = String::from_utf8_lossy(&buf[..n]);
    let mut parts = request.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    // Strip any query string (Prometheus/probes do not need it here).
    let path = path.split('?').next().unwrap_or("");

    let (status, content_type, body) = match (method, path) {
        ("GET", "/metrics") => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            metrics.render(),
        ),
        ("GET", "/healthz") => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
        ("GET", "/readyz") => {
            if metrics.is_ready() {
                ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string())
            } else {
                (
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "not ready\n".to_string(),
                )
            }
        }
        ("GET", _) => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".to_string(),
        ),
        _ => (
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            "method not allowed\n".to_string(),
        ),
    };

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn get(addr: SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[test]
    fn render_includes_counters_and_omits_unseen_slot() {
        let m = Metrics::new();
        m.inc_delivered();
        m.inc_delivered();
        m.inc_delivery_failure(ErrorClass::Operator);
        m.inc_applier_divergence(ApplierDivergence::SkippedEvent);
        m.inc_applier_divergence(ApplierDivergence::ZeroRowUpdate);
        m.inc_applier_divergence(ApplierDivergence::ZeroRowUpdate);
        let text = m.render();
        assert!(text.contains("pgx_events_delivered_total 2"), "{text}");
        assert!(text.contains("pgx_delivery_failures_total 1"), "{text}");
        assert!(
            text.contains("pgx_applier_divergences_total{kind=\"skipped_event\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("pgx_applier_divergences_total{kind=\"zero_row_update\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("pgx_delivery_failures_by_class_total{class=\"operator\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("pgx_delivery_failures_by_class_total{class=\"retryable\"} 0"),
            "{text}"
        );
        assert!(text.contains("pgx_ready 0"), "{text}");
        assert!(!text.contains("pgx_slot_lag_bytes"), "{text}");
    }

    #[test]
    fn render_includes_slot_gauges_after_observe() {
        let m = Metrics::new();
        m.observe_slot(true, Some(4096), Some(8192));
        m.set_ready(true);
        let text = m.render();
        assert!(text.contains("pgx_slot_active 1"), "{text}");
        assert!(text.contains("pgx_slot_lag_bytes 4096"), "{text}");
        assert!(text.contains("pgx_slot_retained_wal_bytes 8192"), "{text}");
        assert!(text.contains("pgx_ready 1"), "{text}");
    }

    #[test]
    fn render_dlq_depth_gauge_tracks_live_records() {
        use crate::dlq::DlqRecord;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        let m = Metrics::new();
        // No store attached (DLQ disabled): gauges absent, not zero.
        assert!(!m.render().contains("pgx_dlq_depth"));
        m.set_dlq_store(store.clone());
        // Enabled but no file yet: honest zero.
        assert!(m.render().contains("pgx_dlq_depth 0"));

        let mut old = DlqRecord::new("replicate", "webhook", serde_json::json!(1), 4, "boom");
        old.created_at = "2020-01-01T00:00:00Z".to_string();
        let new = DlqRecord::new("replicate", "webhook", serde_json::json!(2), 4, "boom");
        store.append(&old).unwrap();
        store.append(&new).unwrap();
        let text = m.render();
        assert!(text.contains("pgx_dlq_depth 2"), "{text}");
        assert!(text.contains("pgx_dlq_corrupt_lines 0"), "{text}");
        assert!(text.contains("pgx_dlq_oldest_age_seconds"), "{text}");

        // Replay removal by another handle (separate pgx dlq process)
        // is reflected on the next scrape: stamp change invalidates
        // the cache.
        DlqStore::new(store.path().to_path_buf())
            .remove(&old.id)
            .unwrap();
        store.remove(&new.id).unwrap();
        let text = m.render();
        assert!(text.contains("pgx_dlq_depth 0"), "{text}");
        assert!(!text.contains("pgx_dlq_oldest_age_seconds"), "{text}");
    }

    #[test]
    fn shipped_dashboard_and_alerts_only_query_emitted_metrics() {
        // docs/grafana-dashboard.json and docs/prometheus-alerts.yml
        // are shipped for operators to import/load, but nothing tied
        // the metric names they query to what render() actually
        // emits: renaming a metric (or a label value) would leave
        // panels and alert rules silently querying series that never
        // exist — an alert that can never fire looks exactly like a
        // healthy system. Populate every conditional gauge (slot
        // observed, DLQ with a live record for oldest-age) and check
        // each pgx_* name — and each name{label="value"} selector —
        // referenced by the artifacts against the rendered output.
        use crate::dlq::DlqRecord;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        let mut record = DlqRecord::new("replicate", "webhook", serde_json::json!(1), 4, "boom");
        record.created_at = "2020-01-01T00:00:00Z".to_string();
        store.append(&record).unwrap();
        let m = Metrics::new();
        m.observe_slot(true, Some(4096), Some(8192));
        m.set_dlq_store(store);
        let rendered = m.render();
        let emitted: std::collections::BTreeSet<&str> = rendered
            .lines()
            .filter(|line| !line.starts_with('#'))
            .filter_map(|line| line.split(['{', ' ']).next())
            .collect();
        assert!(emitted.len() >= 10, "render emitted too little: {rendered}");

        for (name, artifact) in [
            (
                "docs/grafana-dashboard.json",
                include_str!("../../../docs/grafana-dashboard.json"),
            ),
            (
                "docs/prometheus-alerts.yml",
                include_str!("../../../docs/prometheus-alerts.yml"),
            ),
        ] {
            let mut referenced = 0;
            for (idx, _) in artifact.match_indices("pgx_") {
                let rest = &artifact[idx..];
                let end = rest
                    .find(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
                    .unwrap_or(rest.len());
                let metric = &rest[..end];
                referenced += 1;
                assert!(
                    emitted.contains(metric),
                    "{name} queries {metric}, which render() never emits; emitted: {emitted:?}"
                );
                // A label selector must match an emitted series
                // exactly, label value included.
                if rest[end..].starts_with('{') {
                    let close = rest[end..].find('}').expect("selector closes") + end;
                    let selector = &rest[..=close];
                    assert!(
                        rendered.contains(selector),
                        "{name} queries {selector}, which render() never emits"
                    );
                }
            }
            assert!(referenced > 0, "{name} references no pgx_* metrics");
        }
    }

    #[tokio::test]
    async fn http_endpoints_serve_metrics_health_and_readiness() {
        let metrics = Arc::new(Metrics::new());
        metrics.inc_delivered();
        let (addr, handle) = spawn_server("127.0.0.1:0".parse().unwrap(), metrics.clone())
            .await
            .unwrap();

        let resp = get(addr, "/metrics").await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        assert!(resp.contains("pgx_events_delivered_total 1"), "{resp}");

        let resp = get(addr, "/healthz").await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");

        // Not streaming yet: readiness must be 503 while liveness is 200.
        let resp = get(addr, "/readyz").await;
        assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
        metrics.set_ready(true);
        let resp = get(addr, "/readyz").await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");

        let resp = get(addr, "/nope").await;
        assert!(resp.starts_with("HTTP/1.1 404"), "{resp}");

        handle.abort();
    }

    #[tokio::test]
    async fn excess_connections_get_503_instead_of_a_task() {
        let metrics = Arc::new(Metrics::new());
        let (addr, handle) =
            spawn_server_with_limit("127.0.0.1:0".parse().unwrap(), metrics.clone(), 2)
                .await
                .unwrap();
        // Two idle connections hold both permits (handlers wait out
        // the read timeout); the third must be refused, not queued
        // as another task.
        let _idle1 = TcpStream::connect(addr).await.unwrap();
        let _idle2 = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let resp = get(addr, "/healthz").await;
        assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
        assert!(resp.contains("too many connections"), "{resp}");
        handle.abort();
    }
}
