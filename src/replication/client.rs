//! PostgreSQL logical replication client.
//!
//! Implements the full replication wire protocol: startup, auth (cleartext,
//! SCRAM-SHA-256), START_REPLICATION, CopyBoth streaming, and periodic
//! StandbyStatusUpdate keepalives.
//!
//! This is a self-contained implementation that does not depend on any external
//! replication crate.

use bytes::BytesMut;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{
    error::{ReplError, ReplResult},
    framing::{
        read_backend_message_into, write_copy_data, write_copy_done, write_password_message,
        write_query, write_startup_message, BackendMessage,
    },
    lsn::Lsn,
    messages::{parse_auth_request, parse_error_response, parse_sasl_mechanisms},
    proto::{
        current_pg_timestamp, encode_standby_status_update, parse_copy_data,
        parse_pgoutput_boundary, PgOutputBoundary, ReplicationCopyData,
    },
    scram::ScramClient,
};

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

/// Default capacity (events) of the bounded channel between the WAL
/// streaming worker and the delivery loop. When full, the worker blocks
/// on send, so backpressure propagates to PostgreSQL instead of dropping
/// events or growing memory without bound. This bounds event *count*,
/// not bytes; the byte side is bounded separately by
/// `DEFAULT_BUFFER_BYTES` (see `emit`).
pub const DEFAULT_BUFFER_EVENTS: usize = 8192;

/// Default byte budget for events queued between the WAL worker and
/// the delivery loop. The count bound alone lets 8192 large-TOAST
/// events queue without a memory ceiling; this budget makes the
/// worker block once 64 MiB of raw pgoutput payload is queued, so
/// backpressure reaches PostgreSQL as slot lag instead of RSS.
/// Overshoot is at most the event the worker is holding while it
/// waits for budget plus the one delivery is processing (each at
/// most the 64 MiB framing cap).
pub const DEFAULT_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// Semaphore granularity for the byte budget: one permit per KiB.
const BUFFER_BYTE_UNIT: usize = 1024;

#[derive(Clone)]
pub struct ReplicationConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub slot: String,
    pub publication: String,
    pub start_lsn: Lsn,
    pub temporary: bool,
    pub use_tls: bool,
    pub status_interval_secs: u64,
    pub idle_wakeup_secs: u64,
    /// Silence budget after a reply-requested status update: if the
    /// server sends nothing (not even the keepalive it owes in reply)
    /// for this long, the peer is declared dead and the session errors
    /// so the caller reconnects. Without this, a blackholed connection
    /// (partition, dead host, no FIN) wedges the stream forever: reads
    /// time out into the idle loop and status writes disappear into
    /// the kernel buffer while slot lag grows silently.
    pub dead_peer_timeout_secs: u64,
    /// Deadline for connection establishment: TCP connect, TLS
    /// negotiation, and the startup/auth/slot/START_REPLICATION
    /// handshake as a whole. Without it a blackholed source (SYN
    /// dropped, or accepts TCP and never speaks) wedges startup and
    /// every reconnect attempt forever — the streaming dead-peer
    /// detection never gets a chance to run.
    pub connect_timeout_secs: u64,
    pub buffer_events: usize,
    /// Byte budget for the queued-event channel (see
    /// `DEFAULT_BUFFER_BYTES`). Internal: not a CLI knob.
    pub buffer_bytes: usize,
}

impl std::fmt::Debug for ReplicationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicationConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .field("slot", &self.slot)
            .field("publication", &self.publication)
            .field("start_lsn", &self.start_lsn)
            .field("temporary", &self.temporary)
            .field("use_tls", &self.use_tls)
            .field("status_interval_secs", &self.status_interval_secs)
            .field("idle_wakeup_secs", &self.idle_wakeup_secs)
            .field("dead_peer_timeout_secs", &self.dead_peer_timeout_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("buffer_events", &self.buffer_events)
            .field("buffer_bytes", &self.buffer_bytes)
            .finish()
    }
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: String::new(),
            database: "postgres".into(),
            slot: "pgx_slot".into(),
            publication: "pgx_pub".into(),
            start_lsn: Lsn::ZERO,
            temporary: false,
            use_tls: false,
            status_interval_secs: 10,
            idle_wakeup_secs: 10,
            dead_peer_timeout_secs: 60,
            connect_timeout_secs: 30,
            buffer_events: DEFAULT_BUFFER_EVENTS,
            buffer_bytes: DEFAULT_BUFFER_BYTES,
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Events
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum ReplicationEvent {
    /// Server keepalive (already acknowledged internally).
    KeepAlive { wal_end: Lsn },
    /// Start of a transaction.
    Begin {
        final_lsn: Lsn,
        xid: u32,
        commit_time: i64,
    },
    /// Raw WAL data (pgoutput bytes for Insert/Update/Delete/Relation/etc.).
    XLogData {
        #[allow(dead_code)]
        wal_start: Lsn,
        wal_end: Lsn,
        data: bytes::Bytes,
    },
    /// End of a transaction.
    Commit {
        lsn: Lsn,
        end_lsn: Lsn,
        commit_time: i64,
    },
}

/// One queued event plus the byte-budget permit that accounts for
/// its payload. The permit is released when the delivery loop takes
/// the event out of the channel (or the channel is dropped).
pub struct QueuedReplicationEvent {
    pub event: ReplResult<ReplicationEvent>,
    _permit: Option<OwnedSemaphorePermit>,
}

pub type ReplicationEventReceiver = mpsc::Receiver<QueuedReplicationEvent>;
pub type ReplicationEventSender = mpsc::Sender<QueuedReplicationEvent>;

/// Permits (KiB units) charged for one event's payload, capped at
/// the whole budget so a single event larger than the budget can
/// still pass once the queue drains instead of deadlocking.
/// KeepAlive/Begin/Commit carry no payload and are charged nothing:
/// they must not queue behind a full byte budget (the count bound
/// still applies to them).
fn buffer_permits(event: &ReplResult<ReplicationEvent>, budget_bytes: usize) -> u32 {
    let payload = match event {
        Ok(ReplicationEvent::XLogData { data, .. }) => data.len(),
        _ => return 0,
    };
    let budget_units = (budget_bytes / BUFFER_BYTE_UNIT).max(1);
    payload.div_ceil(BUFFER_BYTE_UNIT).max(1).min(budget_units) as u32
}

// ─────────────────────────────────────────────────────────────────────────────
// Shared progress (atomic, cheap to update from user code)
// ─────────────────────────────────────────────────────────────────────────────

pub struct SharedProgress {
    applied: AtomicU64,
}

impl SharedProgress {
    fn new(start: Lsn) -> Self {
        Self {
            applied: AtomicU64::new(start.as_u64()),
        }
    }

    pub fn load_applied(&self) -> Lsn {
        Lsn::from_u64(self.applied.load(Ordering::Acquire))
    }

    /// Monotonic update — lower LSNs are silently ignored.
    pub fn update_applied(&self, lsn: Lsn) {
        let new = lsn.as_u64();
        let mut cur = self.applied.load(Ordering::Relaxed);
        while new > cur {
            match self
                .applied
                .compare_exchange_weak(cur, new, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(observed) => cur = observed,
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Public client handle
// ─────────────────────────────────────────────────────────────────────────────

pub struct ReplicationClient {
    rx: ReplicationEventReceiver,
    progress: Arc<SharedProgress>,
    stop_tx: watch::Sender<bool>,
    join: Option<JoinHandle<ReplResult<()>>>,
}

impl ReplicationClient {
    /// Connect and start the background streaming worker.
    pub async fn connect(cfg: ReplicationConfig) -> anyhow::Result<Self> {
        if cfg.buffer_bytes == 0 {
            anyhow::bail!("buffer_bytes must be at least 1 (got 0)");
        }
        if cfg.buffer_events == 0 {
            anyhow::bail!(
                "buffer_events must be at least 1 (got 0); a zero-capacity                  channel would panic and can never make progress"
            );
        }
        let (tx, rx) = mpsc::channel(cfg.buffer_events);
        let progress = Arc::new(SharedProgress::new(cfg.start_lsn));
        let (stop_tx, stop_rx) = watch::channel(false);

        let progress_w = Arc::clone(&progress);
        let cfg_w = cfg.clone();

        let join = tokio::spawn(async move {
            let mut worker = Worker::new(cfg_w, progress_w, stop_rx, tx);
            worker.run().await
        });

        Ok(Self {
            rx,
            progress,
            stop_tx,
            join: Some(join),
        })
    }

    /// Receive the next event.
    ///
    /// - `Ok(Some(ev))` — got an event
    /// - `Ok(None)` — stream closed cleanly
    /// - `Err(e)` — replication error
    pub async fn recv(&mut self) -> anyhow::Result<Option<ReplicationEvent>> {
        match self.rx.recv().await {
            Some(QueuedReplicationEvent { event: Ok(ev), .. }) => Ok(Some(ev)),
            Some(QueuedReplicationEvent { event: Err(e), .. }) => Err(anyhow::anyhow!("{e}")),
            None => self.collect_worker_result().await,
        }
    }

    /// Report the last LSN the caller has durably handled.
    ///
    /// The worker will include this in periodic StandbyStatusUpdate messages
    /// so PostgreSQL can reclaim WAL segments.
    #[inline]
    pub fn update_applied_lsn(&self, lsn: Lsn) {
        self.progress.update_applied(lsn);
    }

    /// Return the last LSN that has been durably confirmed by the caller.
    ///
    /// Used to seed `start_lsn` when reconnecting after a drop so the slot
    /// resumes from the last acknowledged position rather than from the
    /// originally requested start LSN.
    #[inline]
    pub fn last_applied_lsn(&self) -> Lsn {
        self.progress.load_applied()
    }

    /// Request graceful shutdown.
    pub fn stop(&self) {
        let _ = self.stop_tx.send(true);
    }

    async fn collect_worker_result(&mut self) -> anyhow::Result<Option<ReplicationEvent>> {
        let join = match self.join.take() {
            Some(j) => j,
            None => return Ok(None),
        };
        match join.await {
            Ok(Ok(())) => Ok(None),
            Ok(Err(e)) => Err(anyhow::anyhow!("replication worker: {e}")),
            Err(e) => Err(anyhow::anyhow!("replication worker panicked: {e}")),
        }
    }
}

impl Drop for ReplicationClient {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(join) = self.join.take() {
            if tokio::runtime::Handle::try_current().is_err() {
                // No runtime active — abort the worker task.
                join.abort();
            }
            // With a runtime active, the worker task runs until it notices the
            // stop signal and terminates cleanly. We cannot block here in an
            // async context, so we detach. The recv() caller will pick up the
            // result via collect_worker_result().
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Replication protocol — the wire protocol over any AsyncRead + AsyncWrite
// stream, decoupled from TCP/TLS connection management so it can be driven
// against a scripted in-memory peer in tests.
// ─────────────────────────────────────────────────────────────────────────────

/// The PostgreSQL replication wire protocol over an arbitrary
/// `AsyncRead + AsyncWrite` stream (`TcpStream`, or a TLS stream under the
/// `tls` feature).
///
/// Owns all wire-level work: startup, authentication (cleartext +
/// SCRAM-SHA-256), temporary slot creation, START_REPLICATION, and the
/// CopyBoth streaming loop with periodic StandbyStatusUpdate feedback.
pub struct ReplicationProtocol<S> {
    stream: BufReader<S>,
    read_buf: BytesMut,
    cfg: ReplicationConfig,
    progress: Arc<SharedProgress>,
    stop_rx: watch::Receiver<bool>,
    out: ReplicationEventSender,
    /// Byte budget for queued XLogData payloads; permits travel with
    /// the queued event and are released on receive.
    buffer_budget: Arc<Semaphore>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> ReplicationProtocol<S> {
    pub fn new(
        stream: S,
        cfg: ReplicationConfig,
        progress: Arc<SharedProgress>,
        stop_rx: watch::Receiver<bool>,
        out: ReplicationEventSender,
    ) -> Self {
        let budget_units = (cfg.buffer_bytes / BUFFER_BYTE_UNIT).max(1);
        Self {
            stream: BufReader::with_capacity(128 * 1024, stream),
            read_buf: BytesMut::with_capacity(4096),
            cfg,
            progress,
            stop_rx,
            out,
            buffer_budget: Arc::new(Semaphore::new(budget_units)),
        }
    }

    /// Run the full session: startup, auth, optional temporary slot,
    /// START_REPLICATION, then the streaming loop until shutdown or error.
    pub async fn run(&mut self) -> ReplResult<()> {
        self.establish().await?;
        self.stream_loop().await
    }

    /// Startup + auth + optional temporary slot + START_REPLICATION,
    /// under one establishment deadline (see `connect_timeout_secs`).
    async fn establish(&mut self) -> ReplResult<()> {
        let bound = std::time::Duration::from_secs(self.cfg.connect_timeout_secs.max(1));
        tokio::time::timeout(bound, async {
            self.startup().await?;
            self.authenticate().await?;
            if self.cfg.temporary {
                self.create_temp_slot().await?;
            }
            self.start_replication().await
        })
        .await
        .map_err(|_| handshake_timeout(bound))?
    }

    /// Startup + auth + CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT
    /// under the same establishment deadline.
    pub async fn establish_snapshot(&mut self) -> ReplResult<(String, Lsn)> {
        let bound = std::time::Duration::from_secs(self.cfg.connect_timeout_secs.max(1));
        tokio::time::timeout(bound, async {
            self.startup().await?;
            self.authenticate().await?;
            self.create_slot_export_snapshot().await
        })
        .await
        .map_err(|_| handshake_timeout(bound))?
    }

    // ── Startup ───────────────────────────────────────────────────────────────

    async fn startup(&mut self) -> ReplResult<()> {
        // Pin value-output settings (see CANONICAL_VALUE_SETTINGS):
        // pgoutput renders dates/intervals/bytea/floats with the
        // walsender session's settings, which otherwise inherit the
        // source database/role defaults and can silently change meaning
        // when parsed on the target.
        let mut params: Vec<(&str, &str)> = vec![
            ("user", self.cfg.user.as_str()),
            ("database", self.cfg.database.as_str()),
            ("replication", "database"),
            ("client_encoding", "UTF8"),
            ("application_name", "pgx-replicate"),
        ];
        params.extend_from_slice(super::CANONICAL_VALUE_SETTINGS);
        write_startup_message(&mut self.stream, 196608, &params).await
    }

    // ── Authentication ────────────────────────────────────────────────────────

    async fn authenticate(&mut self) -> ReplResult<()> {
        loop {
            let msg = self.read_message().await?;
            match msg.tag {
                b'R' => {
                    let (code, rest) = parse_auth_request(&msg.payload)?;
                    self.handle_auth(code, rest).await?;
                }
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                b'S' | b'K' => {}      // ParameterStatus, BackendKeyData — ignore
                b'Z' => return Ok(()), // ReadyForQuery — done
                _ => {}
            }
        }
    }

    async fn handle_auth(&mut self, code: i32, data: &[u8]) -> ReplResult<()> {
        match code {
            0 => Ok(()), // AuthenticationOk
            3 => {
                tracing::warn!(
                    "Server requested cleartext password — password will be sent in plain text. Use --tls to protect credentials"
                );
                let mut payload = self.cfg.password.as_bytes().to_vec();
                payload.push(0);
                write_password_message(&mut self.stream, &payload).await
            }
            10 => {
                // SASL — try SCRAM-SHA-256
                let mechanisms = parse_sasl_mechanisms(data);
                if !mechanisms.iter().any(|m| m == "SCRAM-SHA-256") {
                    return Err(ReplError::Auth(format!(
                        "server offers {mechanisms:?} but SCRAM-SHA-256 is required"
                    )));
                }
                self.auth_scram().await
            }
            _ => Err(ReplError::Auth(format!("unsupported auth method: {code}"))),
        }
    }

    async fn auth_scram(&mut self) -> ReplResult<()> {
        let scram = ScramClient::new(&self.cfg.user);

        // SASLInitialResponse: mechanism name + client-first
        let mut init = Vec::new();
        init.extend_from_slice(b"SCRAM-SHA-256\0");
        init.extend_from_slice(&(scram.client_first.len() as i32).to_be_bytes());
        init.extend_from_slice(scram.client_first.as_bytes());
        write_password_message(&mut self.stream, &init).await?;

        // AuthenticationSASLContinue (code 11)
        let server_first = self.read_auth_data(11).await?;
        let server_first_str = String::from_utf8_lossy(&server_first);

        // Compute and send client-final
        let (client_final, auth_message, salted_password) =
            scram.client_final(&self.cfg.password, &server_first_str)?;
        write_password_message(&mut self.stream, client_final.as_bytes()).await?;

        // AuthenticationSASLFinal (code 12) — verify server signature
        let server_final = self.read_auth_data(12).await?;
        let server_final_str = String::from_utf8_lossy(&server_final);
        ScramClient::verify_server_final(&server_final_str, &salted_password, &auth_message)?;

        Ok(())
    }

    async fn read_auth_data(&mut self, expected_code: i32) -> ReplResult<Vec<u8>> {
        loop {
            let msg = self.read_message().await?;
            match msg.tag {
                b'R' => {
                    let (code, data) = parse_auth_request(&msg.payload)?;
                    if code == expected_code {
                        return Ok(data.to_vec());
                    }
                    return Err(ReplError::Auth(format!(
                        "unexpected auth code {code}, expected {expected_code}"
                    )));
                }
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                _ => {}
            }
        }
    }

    // ── Start replication ─────────────────────────────────────────────────────

    async fn start_replication(&mut self) -> ReplResult<()> {
        let slot_escaped = self.cfg.slot.replace('"', "\"\"");
        let pub_escaped = self.cfg.publication.replace('\'', "''");
        let sql = format!(
            "START_REPLICATION SLOT \"{slot_escaped}\" LOGICAL {} \
             (proto_version '1', publication_names '{pub_escaped}', messages 'true')",
            self.cfg.start_lsn
        );
        write_query(&mut self.stream, &sql).await?;

        // Wait for CopyBothResponse ('W')
        loop {
            let msg = self.read_message().await?;
            match msg.tag {
                b'W' => return Ok(()), // CopyBothResponse — streaming begins
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                b'N' | b'S' | b'K' => {} // Notice, ParameterStatus, BackendKeyData
                _ => {}
            }
        }
    }

    // ── Temporary slot creation ───────────────────────────────────────────────

    async fn create_temp_slot(&mut self) -> ReplResult<()> {
        let escaped = self.cfg.slot.replace('"', "\"\"");
        let sql = format!(
            "CREATE_REPLICATION_SLOT \"{escaped}\" TEMPORARY LOGICAL pgoutput NOEXPORT_SNAPSHOT"
        );
        write_query(&mut self.stream, &sql).await?;
        loop {
            let msg = self.read_message().await?;
            match msg.tag {
                b'Z' => return Ok(()),
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                _ => {}
            }
        }
    }

    /// Create the (permanent) slot with `EXPORT_SNAPSHOT`, returning the
    /// exported snapshot name and the slot's consistent-point LSN.
    ///
    /// The caller must keep this connection open while another connection
    /// imports the snapshot (`SET TRANSACTION SNAPSHOT`): an exported
    /// snapshot is only importable while the exporting session is alive.
    /// Streaming can then start from the consistent point on a fresh
    /// connection, which is what makes snapshot + stream gap- and
    /// duplicate-free.
    pub async fn create_slot_export_snapshot(&mut self) -> ReplResult<(String, Lsn)> {
        let escaped = self.cfg.slot.replace('"', "\"\"");
        let sql = format!("CREATE_REPLICATION_SLOT \"{escaped}\" LOGICAL pgoutput EXPORT_SNAPSHOT");
        write_query(&mut self.stream, &sql).await?;

        // Result row: (slot_name, consistent_point, snapshot_name, output_plugin)
        let mut row: Option<Vec<Option<String>>> = None;
        loop {
            let msg = self.read_message().await?;
            match msg.tag {
                b'D' => row = Some(parse_data_row(&msg.payload)?),
                b'Z' => break,
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                _ => {} // RowDescription, CommandComplete, notices, …
            }
        }
        let row = row.ok_or_else(|| {
            ReplError::Protocol("CREATE_REPLICATION_SLOT returned no result row".into())
        })?;
        let consistent_point =
            row.get(1).cloned().flatten().ok_or_else(|| {
                ReplError::Protocol("slot result missing consistent_point".into())
            })?;
        let snapshot_name = row
            .get(2)
            .cloned()
            .flatten()
            .ok_or_else(|| ReplError::Protocol("slot result missing snapshot_name".into()))?;
        let consistent_point = Lsn::parse(&consistent_point)
            .map_err(|e| ReplError::Protocol(format!("invalid consistent_point: {e}")))?;
        Ok((snapshot_name, consistent_point))
    }

    // ── Main stream loop ──────────────────────────────────────────────────────

    async fn stream_loop(&mut self) -> ReplResult<()> {
        let status_interval = std::time::Duration::from_secs(self.cfg.status_interval_secs);
        let idle_wakeup = std::time::Duration::from_secs(self.cfg.idle_wakeup_secs);
        let dead_peer_timeout =
            std::time::Duration::from_secs(self.cfg.dead_peer_timeout_secs.max(1));

        let mut last_status = Instant::now() - status_interval;
        // Set when an idle status update requested a reply and nothing
        // has arrived since; cleared by any inbound message. Only this
        // clock declares the peer dead, so a long downstream-backpressure
        // stall (loop not reading, peer alive but idle) cannot false-fire:
        // the clock starts only once the loop is idle and has asked.
        let mut awaiting_reply_since: Option<Instant> = None;
        let mut last_applied = self.progress.load_applied();

        const DRAIN_BATCH: usize = 256;

        loop {
            // Sync applied LSN from client
            let current_applied = self.progress.load_applied();
            if current_applied != last_applied {
                last_applied = current_applied;
            }

            // Periodic status feedback
            if last_status.elapsed() >= status_interval {
                self.send_feedback(last_applied, false).await?;
                last_status = Instant::now();
            }

            // ── Drain phase: tight loop while BufReader has buffered data ─────
            let mut drained = 0;
            while self.stream.buffer().len() >= 5 && drained < DRAIN_BATCH {
                // A partial message followed by silence must not hang the
                // loop (it also ignores the stop signal): bound the wait
                // for the rest of the message by the dead-peer budget.
                let msg = match tokio::time::timeout(dead_peer_timeout, self.read_message()).await {
                    Ok(inner) => inner?,
                    Err(_) => {
                        return Err(ReplError::Io(std::sync::Arc::new(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!(
                                "no complete message from PostgreSQL for {}s                                  (dead peer?); reconnecting",
                                dead_peer_timeout.as_secs()
                            ),
                        ))));
                    }
                };
                awaiting_reply_since = None;
                drained += 1;
                match msg.tag {
                    b'd' => {
                        if self
                            .handle_copy_data(msg.payload, &mut last_applied, &mut last_status)
                            .await?
                        {
                            return Ok(());
                        }
                    }
                    b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                    _ => {}
                }
            }

            if drained > 0 {
                if self.stop_rx.has_changed().unwrap_or(false) && *self.stop_rx.borrow() {
                    let _ = self.send_copy_done().await;
                    return Ok(());
                }
                continue;
            }

            // ── Wait phase: select on socket vs stop signal vs idle timeout ───
            let msg = tokio::select! {
                biased;

                _ = self.stop_rx.changed() => {
                    if *self.stop_rx.borrow() {
                        let _ = self.send_copy_done().await;
                        return Ok(());
                    }
                    continue;
                }

                res = tokio::time::timeout(
                    idle_wakeup,
                    read_backend_message_into(&mut self.stream, &mut self.read_buf),
                ) => {
                    match res {
                        Ok(inner) => inner?,
                        Err(_) => {
                            // Idle timeout. Request a reply: a live
                            // walsender answers with a keepalive even
                            // when wal_sender_timeout=0, so continued
                            // silence means a blackholed connection,
                            // not an idle database. Declare it dead
                            // after the budget so the session reconnects
                            // instead of holding the slot forever.
                            if let Some(since) = awaiting_reply_since {
                                if since.elapsed() >= dead_peer_timeout {
                                    return Err(ReplError::Io(std::sync::Arc::new(
                                        std::io::Error::new(
                                            std::io::ErrorKind::TimedOut,
                                            format!(
                                                "no message from PostgreSQL for {}s                                                  despite reply-requested status updates                                                  (dead peer?); reconnecting",
                                                dead_peer_timeout.as_secs()
                                            ),
                                        ),
                                    )));
                                }
                            } else {
                                awaiting_reply_since = Some(Instant::now());
                            }
                            let applied = self.progress.load_applied();
                            last_applied = applied;
                            self.send_feedback(applied, true).await?;
                            last_status = Instant::now();
                            continue;
                        }
                    }
                }
            };

            awaiting_reply_since = None;
            match msg.tag {
                b'd' => {
                    if self
                        .handle_copy_data(msg.payload, &mut last_applied, &mut last_status)
                        .await?
                    {
                        return Ok(());
                    }
                }
                b'E' => return Err(ReplError::Server(parse_error_response(&msg.payload))),
                _ => {}
            }
        }
    }

    /// Handle one CopyData message. Returns `true` if the stream should stop.
    async fn handle_copy_data(
        &mut self,
        payload: bytes::Bytes,
        last_applied: &mut Lsn,
        last_status: &mut Instant,
    ) -> ReplResult<bool> {
        let cd = parse_copy_data(payload)?;
        match cd {
            ReplicationCopyData::KeepAlive {
                wal_end,
                reply_requested,
                ..
            } => {
                if reply_requested {
                    let applied = self.progress.load_applied();
                    *last_applied = applied;
                    self.send_feedback(applied, true).await?;
                    *last_status = Instant::now();
                }
                self.emit(Ok(ReplicationEvent::KeepAlive { wal_end })).await;
                Ok(false)
            }

            ReplicationCopyData::XLogData {
                wal_start,
                wal_end,
                data,
                ..
            } => {
                // Check if this is a Begin or Commit boundary message —
                // the worker surfaces those as typed events for convenience.
                if let Some(boundary) = parse_pgoutput_boundary(&data)? {
                    match boundary {
                        PgOutputBoundary::Begin {
                            final_lsn,
                            xid,
                            commit_time,
                        } => {
                            self.emit(Ok(ReplicationEvent::Begin {
                                final_lsn,
                                xid,
                                commit_time,
                            }))
                            .await;
                        }
                        PgOutputBoundary::Commit {
                            lsn,
                            end_lsn,
                            commit_time,
                        } => {
                            self.emit(Ok(ReplicationEvent::Commit {
                                lsn,
                                end_lsn,
                                commit_time,
                            }))
                            .await;
                        }
                    }
                    return Ok(false);
                }

                // All other XLogData (Insert, Update, Delete, Relation, etc.)
                // are forwarded as raw bytes for the pgoutput decoder in replicate.rs.
                self.emit(Ok(ReplicationEvent::XLogData {
                    wal_start,
                    wal_end,
                    data,
                }))
                .await;
                Ok(false)
            }
        }
    }

    async fn read_message(&mut self) -> ReplResult<BackendMessage> {
        read_backend_message_into(&mut self.stream, &mut self.read_buf).await
    }

    async fn emit(&self, ev: ReplResult<ReplicationEvent>) {
        // Charge the byte budget before queueing: when 64 MiB of raw
        // payload is already queued, the worker blocks here (and so
        // stops reading the socket) until delivery drains, instead
        // of queueing up to `buffer_events` large-TOAST events.
        let permits = buffer_permits(&ev, self.cfg.buffer_bytes);
        let permit = if permits > 0 {
            self.buffer_budget
                .clone()
                .acquire_many_owned(permits)
                .await
                .ok()
        } else {
            None
        };
        let queued = QueuedReplicationEvent {
            event: ev,
            _permit: permit,
        };
        if self.out.send(queued).await.is_err() {
            // Channel closed — client disconnected
        }
    }

    async fn send_copy_done(&mut self) -> ReplResult<()> {
        write_copy_done(&mut self.stream).await
    }

    async fn send_feedback(&mut self, applied: Lsn, reply_requested: bool) -> ReplResult<()> {
        let ts = current_pg_timestamp();
        let payload = encode_standby_status_update(applied, ts, reply_requested);
        write_copy_data(&mut self.stream, &payload).await
    }
}

/// Parse a DataRow ('D') payload into text columns (`None` for NULL).
fn parse_data_row(payload: &[u8]) -> ReplResult<Vec<Option<String>>> {
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> ReplResult<&[u8]> {
        if *pos + n > payload.len() {
            return Err(ReplError::Protocol("truncated DataRow".into()));
        }
        let slice = &payload[*pos..*pos + n];
        *pos += n;
        Ok(slice)
    };
    let nfields_raw = i16::from_be_bytes(take(&mut pos, 2)?.try_into().unwrap());
    // Negative counts cast to usize would drive a giant with_capacity;
    // each field also needs at least its 4-byte length on the wire.
    if nfields_raw < 0 || nfields_raw as usize > (payload.len() - pos) / 4 {
        return Err(ReplError::Protocol(format!(
            "invalid DataRow field count: {nfields_raw}"
        )));
    }
    let nfields = nfields_raw as usize;
    let mut fields = Vec::with_capacity(nfields);
    for _ in 0..nfields {
        let len = i32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap());
        if len == -1 {
            fields.push(None);
        } else if len < 0 {
            return Err(ReplError::Protocol(format!(
                "invalid DataRow column length: {len}"
            )));
        } else {
            let bytes = take(&mut pos, len as usize)?;
            fields.push(Some(String::from_utf8_lossy(bytes).into_owned()));
        }
    }
    Ok(fields)
}

/// Perform the PostgreSQL TLS handshake on an already-connected TCP stream:
/// 1. Send SSLRequest (Int32 8, Int32 80877103)
/// 2. Read the server's one-byte response ('S' = proceed, 'N' = reject)
/// 3. Wrap the TCP stream in a rustls TLS session
fn handshake_timeout(bound: std::time::Duration) -> ReplError {
    ReplError::Protocol(format!(
        "replication handshake timed out after {}s (source accepted \
         the connection but never completed startup/auth)",
        bound.as_secs()
    ))
}

/// TCP connect under the establishment deadline: a dropped SYN
/// otherwise waits out the OS retransmit budget (minutes) per
/// reconnect attempt.
async fn connect_tcp(cfg: &ReplicationConfig) -> ReplResult<TcpStream> {
    let bound = std::time::Duration::from_secs(cfg.connect_timeout_secs.max(1));
    tokio::time::timeout(bound, TcpStream::connect((cfg.host.as_str(), cfg.port)))
        .await
        .map_err(|_| {
            ReplError::Protocol(format!(
                "TCP connect to {}:{} timed out after {}s",
                cfg.host,
                cfg.port,
                bound.as_secs()
            ))
        })?
        .map_err(ReplError::from)
}

#[cfg(feature = "tls")]
async fn negotiate_tls(
    cfg: &ReplicationConfig,
    tcp: TcpStream,
) -> ReplResult<tokio_rustls::client::TlsStream<TcpStream>> {
    let bound = std::time::Duration::from_secs(cfg.connect_timeout_secs.max(1));
    tokio::time::timeout(bound, negotiate_tls_inner(cfg, tcp))
        .await
        .map_err(|_| handshake_timeout(bound))?
}

#[cfg(feature = "tls")]
async fn negotiate_tls_inner(
    cfg: &ReplicationConfig,
    tcp: TcpStream,
) -> ReplResult<tokio_rustls::client::TlsStream<TcpStream>> {
    let config = crate::utils::tls::client_config()
        .map_err(|e| ReplError::Protocol(format!("TLS client config: {e}")))?;
    negotiate_tls_with_config(cfg, tcp, config).await
}

/// TLS upgrade with an explicit client config (split out so tests can
/// pin the trust roots without mutating process environment). The
/// server name verified against the certificate is `cfg.host` — the
/// name the operator dialed, never a hardcoded or IP-substituted one:
/// a certificate valid for some other name must fail the handshake
/// (the jackc/pgx CVE-2026-160082 class of bug is a client that
/// verifies the chain but not the name).
#[cfg(feature = "tls")]
async fn negotiate_tls_with_config(
    cfg: &ReplicationConfig,
    mut tcp: TcpStream,
    config: rustls::ClientConfig,
) -> ReplResult<tokio_rustls::client::TlsStream<TcpStream>> {
    use std::sync::Arc;

    use tokio::io::AsyncReadExt;
    use tokio_rustls::TlsConnector as RustlsTlsConnector;

    use super::framing::write_ssl_request;

    write_ssl_request(&mut tcp).await?;

    let mut resp = [0u8; 1];
    tcp.read_exact(&mut resp).await?;

    match resp[0] {
        b'S' => {} // server accepted TLS
        b'N' => {
            return Err(ReplError::Protocol(
                "PostgreSQL server does not support TLS".into(),
            ))
        }
        other => {
            return Err(ReplError::Protocol(format!(
                "unexpected SSLRequest response byte: 0x{other:02x}"
            )))
        }
    }

    let connector = RustlsTlsConnector::from(Arc::new(config));
    let domain = rustls::pki_types::ServerName::try_from(cfg.host.clone())
        .map_err(|e| ReplError::Protocol(format!("invalid TLS server name: {e}")))?;

    connector
        .connect(domain, tcp)
        .await
        .map_err(|e| ReplError::Protocol(format!("TLS handshake failed: {e}")))
}

// ─────────────────────────────────────────────────────────────────────────────
// Snapshot slot — create a slot with EXPORT_SNAPSHOT and hold the exporting
// connection open while the caller copies the snapshot on another connection.
// ─────────────────────────────────────────────────────────────────────────────

/// A slot created with `EXPORT_SNAPSHOT`, plus the still-open replication
/// connection that exported the snapshot. Dropping this closes that
/// connection; do so only after the snapshot copy transaction has committed.
pub struct SnapshotSlot {
    pub snapshot_name: String,
    pub consistent_point: Lsn,
    _conn: SnapshotConn,
    _stop_tx: watch::Sender<bool>,
}

// Held only to keep the exporting connection alive; never read.
// Boxed: the TLS variant is ~856 bytes inline (clippy::large_enum_variant
// under --all-features), and this is only ever held, never matched on.
#[allow(dead_code)]
enum SnapshotConn {
    Plain(Box<ReplicationProtocol<TcpStream>>),
    #[cfg(feature = "tls")]
    Tls(Box<ReplicationProtocol<tokio_rustls::client::TlsStream<TcpStream>>>),
}

impl SnapshotSlot {
    /// Connect (replication mode), authenticate, and create `cfg.slot` with
    /// `EXPORT_SNAPSHOT`. Fails if the slot already exists.
    pub async fn create(cfg: &ReplicationConfig) -> anyhow::Result<Self> {
        let tcp = connect_tcp(cfg).await?;
        tcp.set_nodelay(true)?;

        let (tx, _rx) = mpsc::channel(1);
        let (stop_tx, stop_rx) = watch::channel(false);
        let progress = Arc::new(SharedProgress::new(Lsn::ZERO));

        #[cfg(feature = "tls")]
        if cfg.use_tls {
            let tls_stream = negotiate_tls(cfg, tcp).await?;
            let mut proto =
                ReplicationProtocol::new(tls_stream, cfg.clone(), progress, stop_rx, tx);
            let (snapshot_name, consistent_point) = proto.establish_snapshot().await?;
            return Ok(Self {
                snapshot_name,
                consistent_point,
                _conn: SnapshotConn::Tls(Box::new(proto)),
                _stop_tx: stop_tx,
            });
        }

        #[cfg(not(feature = "tls"))]
        if cfg.use_tls {
            return Err(anyhow::anyhow!(
                "TLS support not enabled. Rebuild with --features tls"
            ));
        }

        let mut proto = ReplicationProtocol::new(tcp, cfg.clone(), progress, stop_rx, tx);
        let (snapshot_name, consistent_point) = proto.establish_snapshot().await?;
        Ok(Self {
            snapshot_name,
            consistent_point,
            _conn: SnapshotConn::Plain(Box::new(proto)),
            _stop_tx: stop_tx,
        })
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Background worker — owns the connection (TCP/TLS) and drives the protocol
// ─────────────────────────────────────────────────────────────────────────────

struct Worker {
    cfg: ReplicationConfig,
    progress: Arc<SharedProgress>,
    stop_rx: watch::Receiver<bool>,
    out: ReplicationEventSender,
}

impl Worker {
    fn new(
        cfg: ReplicationConfig,
        progress: Arc<SharedProgress>,
        stop_rx: watch::Receiver<bool>,
        out: ReplicationEventSender,
    ) -> Self {
        Self {
            cfg,
            progress,
            stop_rx,
            out,
        }
    }

    async fn run(&mut self) -> ReplResult<()> {
        let tcp = connect_tcp(&self.cfg).await?;
        tcp.set_nodelay(true)?;

        #[cfg(feature = "tls")]
        if self.cfg.use_tls {
            let tls_stream = negotiate_tls(&self.cfg, tcp).await?;
            return self.run_protocol(tls_stream).await;
        }

        #[cfg(not(feature = "tls"))]
        if self.cfg.use_tls {
            return Err(ReplError::Protocol(
                "TLS support not enabled. Rebuild with --features tls".into(),
            ));
        }

        self.run_protocol(tcp).await
    }

    async fn run_protocol<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        stream: S,
    ) -> ReplResult<()> {
        let mut proto = ReplicationProtocol::new(
            stream,
            self.cfg.clone(),
            Arc::clone(&self.progress),
            self.stop_rx.clone(),
            self.out.clone(),
        );
        proto.run().await
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tests — scripted in-memory server peers drive the protocol over a duplex
// stream, exercising the full wire sequence without a real PostgreSQL server.
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    type TestHmac = Hmac<Sha256>;

    #[tokio::test]
    async fn connect_rejects_zero_buffer_events() {
        // mpsc::channel(0) panics; a configured 0 must fail fast with a
        // diagnosable error instead (before any network attempt).
        let cfg = ReplicationConfig {
            buffer_events: 0,
            ..ReplicationConfig::default()
        };
        let err = ReplicationClient::connect(cfg).await.err().unwrap();
        assert!(err.to_string().contains("buffer_events"), "{err}");
    }

    #[test]
    fn default_buffer_events_is_bounded() {
        assert_eq!(
            ReplicationConfig::default().buffer_events,
            DEFAULT_BUFFER_EVENTS
        );
        assert_eq!(DEFAULT_BUFFER_EVENTS, 8192);
    }

    #[test]
    fn buffer_permits_charge_payload_capped_at_budget() {
        let xlog = |n: usize| {
            Ok(ReplicationEvent::XLogData {
                wal_start: Lsn::ZERO,
                wal_end: Lsn::ZERO,
                data: bytes::Bytes::from(vec![0u8; n]),
            })
        };
        // KiB units, rounded up, at least one.
        assert_eq!(buffer_permits(&xlog(1), 64 * 1024), 1);
        assert_eq!(buffer_permits(&xlog(1024), 64 * 1024), 1);
        assert_eq!(buffer_permits(&xlog(1025), 64 * 1024), 2);
        // A single event larger than the budget is capped at the
        // whole budget so it can pass once the queue drains.
        assert_eq!(buffer_permits(&xlog(1 << 20), 4096), 4);
        // Payload-free events are never charged.
        assert_eq!(
            buffer_permits(
                &Ok(ReplicationEvent::KeepAlive { wal_end: Lsn::ZERO }),
                4096
            ),
            0
        );
    }

    #[tokio::test]
    async fn emit_blocks_on_byte_budget_until_delivery_drains() {
        // 4 KiB budget: two 3 KiB events cannot both be queued; the
        // second emit blocks until the first is received (permit
        // released), even though the count channel has room.
        let (client, _server) = duplex();
        let (tx, mut rx) = mpsc::channel(16);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let progress = Arc::new(SharedProgress::new(Lsn::ZERO));
        let cfg = ReplicationConfig {
            buffer_bytes: 4096,
            ..ReplicationConfig::default()
        };
        let proto = Arc::new(ReplicationProtocol::new(client, cfg, progress, stop_rx, tx));
        let xlog = |n: usize| {
            Ok(ReplicationEvent::XLogData {
                wal_start: Lsn::ZERO,
                wal_end: Lsn::ZERO,
                data: bytes::Bytes::from(vec![0u8; n]),
            })
        };
        proto.emit(xlog(3072)).await;
        let p2 = Arc::clone(&proto);
        let second = tokio::spawn(async move { p2.emit(xlog(3072)).await });
        // Give the second emit a chance to (incorrectly) complete.
        tokio::task::yield_now().await;
        assert!(!second.is_finished(), "second emit must wait for budget");
        // A keepalive is not charged and passes the full budget.
        proto
            .emit(Ok(ReplicationEvent::KeepAlive { wal_end: Lsn::ZERO }))
            .await;
        // Drain: first XLogData, then the keepalive; receiving the
        // first releases its permit and unblocks the second emit.
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::XLogData { .. }))
        ));
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::KeepAlive { .. }))
        ));
        second.await.unwrap();
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::XLogData { .. }))
        ));
    }

    fn duplex() -> (DuplexStream, DuplexStream) {
        tokio::io::duplex(64 * 1024)
    }

    fn test_proto(
        stream: DuplexStream,
        password: &str,
    ) -> (
        ReplicationProtocol<DuplexStream>,
        ReplicationEventReceiver,
        watch::Sender<bool>,
    ) {
        let (tx, rx) = mpsc::channel(16);
        let (stop_tx, stop_rx) = watch::channel(false);
        let progress = Arc::new(SharedProgress::new(Lsn::ZERO));
        let cfg = ReplicationConfig {
            user: "alice".into(),
            password: password.into(),
            ..ReplicationConfig::default()
        };
        let proto = ReplicationProtocol::new(stream, cfg, progress, stop_rx, tx);
        (proto, rx, stop_tx)
    }

    async fn read_exact(rd: &mut DuplexStream, n: usize) -> Vec<u8> {
        let mut buf = vec![0u8; n];
        rd.read_exact(&mut buf).await.unwrap();
        buf
    }

    /// Read one tagged message of the form tag(1) + len(4) + payload.
    async fn read_msg(rd: &mut DuplexStream) -> (u8, Vec<u8>) {
        let hdr = read_exact(rd, 5).await;
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let payload = read_exact(rd, len - 4).await;
        (hdr[0], payload)
    }

    async fn write_backend_msg(wr: &mut DuplexStream, tag: u8, payload: &[u8]) {
        let mut buf = Vec::with_capacity(5 + payload.len());
        buf.push(tag);
        buf.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        buf.extend_from_slice(payload);
        wr.write_all(&buf).await.unwrap();
        wr.flush().await.unwrap();
    }

    fn auth_request(code: i32) -> Vec<u8> {
        let mut b = Vec::with_capacity(4);
        b.extend_from_slice(&code.to_be_bytes());
        b
    }

    // ── Startup ───────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn startup_writes_protocol_version_and_params() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");

        let handle = tokio::spawn(async move { proto.startup().await });

        let len = i32::from_be_bytes(read_exact(&mut server, 4).await.try_into().unwrap()) as usize;
        let body = read_exact(&mut server, len - 4).await;
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 196608);
        let s = String::from_utf8_lossy(&body[4..]);
        assert!(s.contains("user\0alice\0"));
        assert!(s.contains("database\0postgres\0"));
        assert!(s.contains("replication\0database\0"));
        assert!(s.contains("datestyle\0ISO, YMD\0"), "{s:?}");
        assert!(s.contains("intervalstyle\0postgres\0"), "{s:?}");

        assert!(handle.await.unwrap().is_ok());
    }

    // ── Authentication ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn cleartext_auth_sends_password_and_finishes() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "s3cret");

        let handle = tokio::spawn(async move { proto.authenticate().await });

        write_backend_msg(&mut server, b'R', &auth_request(3)).await;

        let (tag, body) = read_msg(&mut server).await;
        assert_eq!(tag, b'p');
        assert_eq!(String::from_utf8_lossy(&body), "s3cret\0");

        write_backend_msg(&mut server, b'R', &auth_request(0)).await;
        write_backend_msg(&mut server, b'Z', b"I".as_ref()).await;

        assert!(handle.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn cleartext_auth_rejects_server_error() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "s3cret");

        let handle = tokio::spawn(async move { proto.authenticate().await });

        let mut err = Vec::new();
        err.push(b'M');
        err.extend_from_slice(b"password authentication failed\0");
        err.push(b'C');
        err.extend_from_slice(b"28P01\0");
        err.push(0);
        write_backend_msg(&mut server, b'E', &err).await;

        let res = handle.await.unwrap();
        assert!(matches!(res, Err(ReplError::Server(m)) if m.contains("28P01")));
    }

    #[tokio::test]
    async fn scram_auth_full_exchange() {
        let (client, mut server) = duplex();
        let password = "correct horse battery staple";
        let (mut proto, _rx, _stop) = test_proto(client, password);

        let handle = tokio::spawn(async move { proto.authenticate().await });

        // 1. SASL request offering SCRAM-SHA-256
        let mut sasl = auth_request(10);
        sasl.extend_from_slice(b"SCRAM-SHA-256\0");
        write_backend_msg(&mut server, b'R', &sasl).await;

        // 2. SASLInitialResponse: mechanism + length + client-first
        let (tag, body) = read_msg(&mut server).await;
        assert_eq!(tag, b'p');
        let nul = body.iter().position(|&b| b == 0).unwrap();
        assert_eq!(String::from_utf8_lossy(&body[..nul]), "SCRAM-SHA-256");
        let rest = &body[nul + 1..];
        let clen = i32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
        let client_first = String::from_utf8_lossy(&rest[4..4 + clen]).to_string();
        let client_first_bare = client_first
            .strip_prefix("n,,")
            .expect("client-first starts with gs2 header");
        assert!(client_first_bare.starts_with("n=alice,"));
        let nonce = client_first_bare
            .split(',')
            .find_map(|p| p.strip_prefix("r="))
            .expect("client-first has nonce");

        // 3. server-first reuses the client nonce
        let salt = b"\x01\x02\x03\x04\x05\x06\x07\x08";
        let iters = 4096;
        let server_first = format!("r={nonce},s={},i={iters}", B64.encode(salt));
        let mut sasl_cont = auth_request(11);
        sasl_cont.extend_from_slice(server_first.as_bytes());
        write_backend_msg(&mut server, b'R', &sasl_cont).await;

        // 4. client-final
        let (tag, body) = read_msg(&mut server).await;
        assert_eq!(tag, b'p');
        let client_final = String::from_utf8_lossy(&body).to_string();
        let (proof_part, _) = client_final
            .rsplit_once(",p=")
            .expect("client-final has proof");
        assert!(proof_part.starts_with("c=biws,"));
        assert!(proof_part.contains(&format!(",r={nonce}")));
        let client_final_wo_proof = proof_part;

        // 5. server-final with a genuine signature over the auth message
        let auth_message = format!("{client_first_bare},{server_first},{client_final_wo_proof}");
        let salted = hi_sha256(password.as_bytes(), salt, iters);
        let server_key = hmac_sha256(&salted, b"Server Key");
        let sig = hmac_sha256(&server_key, auth_message.as_bytes());
        let server_final = format!("v={}", B64.encode(sig));
        let mut sasl_final = auth_request(12);
        sasl_final.extend_from_slice(server_final.as_bytes());
        write_backend_msg(&mut server, b'R', &sasl_final).await;

        // 6. ReadyForQuery — auth done
        write_backend_msg(&mut server, b'Z', b"I".as_ref()).await;

        assert!(handle.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn scram_rejects_bad_server_signature() {
        let (client, mut server) = duplex();
        let password = "correct horse battery staple";
        let (mut proto, _rx, _stop) = test_proto(client, password);

        let handle = tokio::spawn(async move { proto.authenticate().await });

        let mut sasl = auth_request(10);
        sasl.extend_from_slice(b"SCRAM-SHA-256\0");
        write_backend_msg(&mut server, b'R', &sasl).await;

        let (tag, body) = read_msg(&mut server).await;
        assert_eq!(tag, b'p');
        let nul = body.iter().position(|&b| b == 0).unwrap();
        let rest = &body[nul + 1..];
        let clen = i32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
        let client_first = String::from_utf8_lossy(&rest[4..4 + clen]).to_string();
        let nonce = client_first
            .split(',')
            .find_map(|p| p.strip_prefix("r="))
            .expect("client-first has nonce");
        let salt = b"abcdefgh";
        let server_first = format!("r={nonce},s={},i=4096", B64.encode(salt));
        let mut sasl_cont = auth_request(11);
        sasl_cont.extend_from_slice(server_first.as_bytes());
        write_backend_msg(&mut server, b'R', &sasl_cont).await;

        let (_tag, _body) = read_msg(&mut server).await;

        let mut sasl_final = auth_request(12);
        sasl_final.extend_from_slice(b"v=QUJDREVGR0g=");
        write_backend_msg(&mut server, b'R', &sasl_final).await;

        let res = handle.await.unwrap();
        assert!(matches!(res, Err(ReplError::Auth(_))));
    }

    // ── Start replication ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn start_replication_sends_query_and_waits_for_copyboth() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");

        let handle = tokio::spawn(async move { proto.start_replication().await });

        let (tag, body) = read_msg(&mut server).await;
        assert_eq!(tag, b'Q');
        let sql = String::from_utf8_lossy(&body).to_string();
        assert!(sql.starts_with("START_REPLICATION SLOT \"pgx_slot\" LOGICAL 0/0"));
        assert!(sql.contains("(proto_version '1', publication_names 'pgx_pub', messages 'true')"));

        write_backend_msg(&mut server, b'W', &[0u8; 0]).await;
        assert!(handle.await.unwrap().is_ok());
    }

    // ── Streaming loop ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn stream_loop_emits_events_and_sends_feedback() {
        let (client, mut server) = duplex();
        let (mut proto, mut rx, stop_tx) = test_proto(client, "");

        let handle = tokio::spawn(async move { proto.stream_loop().await });

        // keepalive with reply_requested
        let mut k = Vec::new();
        k.push(b'k');
        k.extend_from_slice(&0xDEADu64.to_be_bytes());
        k.extend_from_slice(&0i64.to_be_bytes());
        k.push(1u8);
        write_backend_msg(&mut server, b'd', &k).await;

        // xlogdata carrying a Begin boundary
        let mut begin = Vec::new();
        begin.push(b'w');
        begin.extend_from_slice(&1u64.to_be_bytes());
        begin.extend_from_slice(&2u64.to_be_bytes());
        begin.extend_from_slice(&0i64.to_be_bytes());
        begin.push(b'B');
        begin.extend_from_slice(&10u64.to_be_bytes());
        begin.extend_from_slice(&123i64.to_be_bytes());
        begin.extend_from_slice(&42i32.to_be_bytes());
        write_backend_msg(&mut server, b'd', &begin).await;

        // xlogdata carrying raw pgoutput bytes (Insert-like)
        let mut raw = Vec::new();
        raw.push(b'w');
        raw.extend_from_slice(&3u64.to_be_bytes());
        raw.extend_from_slice(&4u64.to_be_bytes());
        raw.extend_from_slice(&0i64.to_be_bytes());
        raw.extend_from_slice(b"\x1a\x00\x00\x00");
        write_backend_msg(&mut server, b'd', &raw).await;

        // KeepAlive event emitted; reply feedback already sent
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::KeepAlive { wal_end })) if wal_end == Lsn(0xDEAD)
        ));

        // Two StandbyStatusUpdates: the initial one at loop start (reply=false)
        // and the reply to the keepalive (reply=true). Both are 'd'/'r' messages.
        let (tag1, body1) = read_msg(&mut server).await;
        let (tag2, body2) = read_msg(&mut server).await;
        assert_eq!(tag1, b'd');
        assert_eq!(tag2, b'd');
        assert_eq!(body1[0], b'r');
        assert_eq!(body2[0], b'r');
        assert_eq!(body1.len(), 34);
        assert_eq!(body2.len(), 34);
        let flags = [body1.last().unwrap(), body2.last().unwrap()];
        assert!(flags.contains(&&0u8)); // periodic status doesn't request a reply
        assert!(flags.contains(&&1u8)); // keepalive reply does
        let applied = u64::from_be_bytes(body2[1..9].try_into().unwrap());
        assert_eq!(applied, 0);

        // Begin boundary surfaced as a typed event
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::Begin { xid, commit_time, .. }))
                if xid == 42 && commit_time == 123
        ));

        // Raw pgoutput forwarded verbatim
        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::XLogData { data, .. }))
                if data.as_ref() == b"\x1a\x00\x00\x00"
        ));

        // Graceful shutdown via stop signal
        stop_tx.send(true).unwrap();
        assert!(handle.await.unwrap().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn establish_times_out_on_silent_peer() {
        // Blackhole at establishment: TCP accepted, startup sent, then
        // silence. Without the deadline this wedges startup/reconnect
        // forever and dead-peer detection never runs.
        let (client, _server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");
        proto.cfg.connect_timeout_secs = 2;

        let res = tokio::time::timeout(std::time::Duration::from_secs(60), proto.establish())
            .await
            .expect("establish must not hang on a silent peer");
        let err = res.expect_err("silent peer must time out");
        assert!(
            err.to_string().contains("handshake timed out"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stream_loop_declares_silent_peer_dead() {
        // Blackhole shape: the peer accepts status updates but never
        // sends anything back — not even the keepalive owed in reply to
        // a reply-requested update. The loop must error (so the session
        // reconnects) instead of idling forever holding the slot.
        let (client, _server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");
        proto.cfg.idle_wakeup_secs = 1;
        proto.cfg.dead_peer_timeout_secs = 3;

        let res = tokio::time::timeout(std::time::Duration::from_secs(60), proto.stream_loop())
            .await
            .expect("stream_loop must not hang on a silent peer");
        let err = res.expect_err("silent peer must be declared dead");
        assert!(
            err.to_string().contains("dead peer"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stream_loop_bounds_partial_message_silence() {
        // Header promises a payload that never fully arrives: the drain
        // phase must not wait forever (it would also ignore stop).
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");
        proto.cfg.dead_peer_timeout_secs = 3;

        let handle = tokio::spawn(async move { proto.stream_loop().await });
        // 'd' + length 104 (100 payload bytes), then only 10 bytes.
        let mut partial = vec![b'd'];
        partial.extend_from_slice(&104i32.to_be_bytes());
        partial.extend_from_slice(&[0u8; 10]);
        use tokio::io::AsyncWriteExt;
        server.write_all(&partial).await.unwrap();
        server.flush().await.unwrap();

        let res = tokio::time::timeout(std::time::Duration::from_secs(60), handle)
            .await
            .expect("stream_loop must not hang on a partial message")
            .unwrap();
        let err = res.expect_err("partial message silence must error");
        assert!(
            err.to_string().contains("dead peer"),
            "unexpected error: {err}"
        );
    }

    // ── Full session ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn full_session_cleartext_streams_and_stops() {
        let (client, mut server) = duplex();
        let (mut proto, mut rx, stop_tx) = test_proto(client, "s3cret");

        let handle = tokio::spawn(async move { proto.run().await });

        // 1. startup
        let len = i32::from_be_bytes(read_exact(&mut server, 4).await.try_into().unwrap()) as usize;
        let body = read_exact(&mut server, len - 4).await;
        assert!(String::from_utf8_lossy(&body).contains("replication\0database\0"));

        // 2. cleartext auth
        write_backend_msg(&mut server, b'R', &auth_request(3)).await;
        let (tag, pbody) = read_msg(&mut server).await;
        assert_eq!(tag, b'p');
        assert_eq!(String::from_utf8_lossy(&pbody), "s3cret\0");
        write_backend_msg(&mut server, b'R', &auth_request(0)).await;
        write_backend_msg(&mut server, b'Z', b"I".as_ref()).await;

        // 3. START_REPLICATION
        let (tag, qbody) = read_msg(&mut server).await;
        assert_eq!(tag, b'Q');
        assert!(String::from_utf8_lossy(&qbody).starts_with("START_REPLICATION"));
        write_backend_msg(&mut server, b'W', &[0u8; 0]).await;

        // 4. stream a keepalive requiring an immediate reply
        let mut k = Vec::new();
        k.push(b'k');
        k.extend_from_slice(&0u64.to_be_bytes());
        k.extend_from_slice(&0i64.to_be_bytes());
        k.push(1u8);
        write_backend_msg(&mut server, b'd', &k).await;

        assert!(matches!(
            rx.recv().await.map(|q| q.event),
            Some(Ok(ReplicationEvent::KeepAlive { .. }))
        ));
        let (tag, fbody) = read_msg(&mut server).await;
        assert_eq!(tag, b'd');
        assert_eq!(fbody[0], b'r');

        // 5. stop
        stop_tx.send(true).unwrap();
        assert!(handle.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn create_slot_export_snapshot_parses_result_row() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");

        let handle = tokio::spawn(async move { proto.create_slot_export_snapshot().await });

        // Client sends CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT
        let (tag, qbody) = read_msg(&mut server).await;
        assert_eq!(tag, b'Q');
        let sql = String::from_utf8_lossy(&qbody);
        assert!(sql.contains("CREATE_REPLICATION_SLOT"), "{sql}");
        assert!(sql.contains("EXPORT_SNAPSHOT"), "{sql}");
        assert!(!sql.contains("TEMPORARY"), "{sql}");

        // Server replies RowDescription (ignored), DataRow, CommandComplete, ReadyForQuery.
        write_backend_msg(&mut server, b'T', &[0, 4]).await;
        let mut row = Vec::new();
        row.extend_from_slice(&4i16.to_be_bytes());
        for field in ["pgx_slot", "0/1A2B3C", "00000003-0000001A-1", "pgoutput"] {
            row.extend_from_slice(&(field.len() as i32).to_be_bytes());
            row.extend_from_slice(field.as_bytes());
        }
        write_backend_msg(&mut server, b'D', &row).await;
        write_backend_msg(&mut server, b'C', b"CREATE_REPLICATION_SLOT\0").await;
        write_backend_msg(&mut server, b'Z', b"I").await;

        let (snapshot, lsn) = handle.await.unwrap().unwrap();
        assert_eq!(snapshot, "00000003-0000001A-1");
        assert_eq!(lsn.to_string(), "0/1A2B3C");
    }

    #[tokio::test]
    async fn create_slot_export_snapshot_surfaces_server_error() {
        let (client, mut server) = duplex();
        let (mut proto, _rx, _stop) = test_proto(client, "");
        let handle = tokio::spawn(async move { proto.create_slot_export_snapshot().await });
        let _ = read_msg(&mut server).await;
        let mut err = Vec::new();
        err.push(b'M');
        err.extend_from_slice(b"replication slot \"pgx_slot\" already exists\0");
        err.push(0);
        write_backend_msg(&mut server, b'E', &err).await;
        let res = handle.await.unwrap();
        assert!(matches!(res, Err(ReplError::Server(m)) if m.contains("already exists")));
    }

    // ── Test-side SCRAM helpers (independent peer implementation) ─────────────

    fn hi_sha256(password: &[u8], salt: &[u8], iters: u32) -> Vec<u8> {
        let mut s1 = Vec::with_capacity(salt.len() + 4);
        s1.extend_from_slice(salt);
        s1.extend_from_slice(&1u32.to_be_bytes());
        let mut u = hmac_sha256(password, &s1);
        let mut out = u.clone();
        for _ in 1..iters {
            u = hmac_sha256(password, &u);
            for (o, ui) in out.iter_mut().zip(u.iter()) {
                *o ^= *ui;
            }
        }
        out
    }

    fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
        let mut mac = TestHmac::new_from_slice(key).expect("HMAC accepts any key length");
        mac.update(msg);
        mac.finalize().into_bytes().to_vec()
    }

    #[test]
    fn parse_data_row_rejects_hostile_counts() {
        // Negative field count used to cast to a huge usize capacity.
        assert!(parse_data_row(&(-1i16).to_be_bytes()).is_err());
        // Count larger than the payload can hold (4 bytes per field min).
        let mut b = 100i16.to_be_bytes().to_vec();
        b.extend(0i32.to_be_bytes());
        assert!(parse_data_row(&b).is_err());
        // Column length below -1 is malformed, not NULL.
        let mut b = 1i16.to_be_bytes().to_vec();
        b.extend((-2i32).to_be_bytes());
        assert!(parse_data_row(&b).is_err());
        // Well-formed row still parses (NULL + text).
        let mut b = 2i16.to_be_bytes().to_vec();
        b.extend((-1i32).to_be_bytes());
        b.extend(2i32.to_be_bytes());
        b.extend(b"hi");
        assert_eq!(
            parse_data_row(&b).unwrap(),
            vec![None, Some("hi".to_string())]
        );
        // Every truncation of a valid row: Ok/Err, never panic.
        for cut in 0..b.len() {
            let _ = parse_data_row(&b[..cut]);
        }
    }

    // Fixture CA + leaf (SAN DNS:localhost only, EC P-256), generated
    // for this test; the leaf key is below.
    #[cfg(feature = "tls")]
    const TLS_FIXTURE_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBqjCCAVCgAwIBAgIUd1qqeIJCwACfXkj1UYPJnnSQugAwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOcGd4LWZpeHR1cmUtY2EwHhcNMjYxMjI3MTExNzI4WhcNMzYx
MjI0MTExNzI4WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggq
hkjOPQMBBwNCAAT9H9neaWRdRikNjwPFfqbwcE83ZO1/12PFJAKzz/a580y15TdX
uJaJeQNZ4P3T6e3m8ul/y2UqSyxVlP36UKhNo3sweTAUBgNVHREEDTALgglsb2Nh
bGhvc3QwDAYDVR0TAQH/BAIwADATBgNVHSUEDDAKBggrBgEFBQcDATAdBgNVHQ4E
FgQUbxRwgIryIfUzCzFKPI/Miz+MKvUwHwYDVR0jBBgwFoAUxk13PigTLFE+jRpO
10mJymlpE+UwCgYIKoZIzj0EAwIDSAAwRQIgXuSo5NDhpcBUv4Ho8Y7gwZQIfb8A
cgut+wUlWvJR+3gCIQC4AvF2hQmNWGEGX7LYmymBKA1G7Hot4OaxBL1jCjVRRg==
-----END CERTIFICATE-----
";
    #[cfg(feature = "tls")]
    const TLS_FIXTURE_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBljCCAT2gAwIBAgIUPoWNxf0F0WHbHjekxBT+3/Qi93AwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOcGd4LWZpeHR1cmUtY2EwHhcNMjYxMjI3MTExNzI4WhcNMzYx\nMjI0MTExNzI4WjAZMRcwFQYDVQQDDA5wZ3gtZml4dHVyZS1jYTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABK/+kEOfHSh+Md0Q5Y1Z2vRv7Rp/vIU2GqXdlzvaflJm\nKD9ouyz9LrXHTtcCZDk99c1Iqat5ViY93HfDsCLx4qejYzBhMB0GA1UdDgQWBBTG\nTXc+KBMsUT6NGk7XSYnKaWkT5TAfBgNVHSMEGDAWgBTGTXc+KBMsUT6NGk7XSYnK\naWkT5TAPBgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwICBDAKBggqhkjOPQQD\nAgNHADBEAiA5NI4UGRAEecnvCeDP8dnze+6bdSuHWMVSVEAiiRbZSAIgOhhpxHsi\nnm3K9sykE6fVN8nfUHQc++R2+d2fvq9mPec=\n-----END CERTIFICATE-----\n";
    #[cfg(feature = "tls")]
    const TLS_FIXTURE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg3H61PEWQt9/DrBSS
hD5da+yOJhleOODF8RDi6pHkQMKhRANCAAT9H9neaWRdRikNjwPFfqbwcE83ZO1/
12PFJAKzz/a580y15TdXuJaJeQNZ4P3T6e3m8ul/y2UqSyxVlP36UKhN
-----END PRIVATE KEY-----
";

    /// One scripted TLS peer: answers the SSLRequest with 'S', then
    /// serves the fixture certificate. Returns the bound address.
    #[cfg(feature = "tls")]
    async fn spawn_tls_fixture_peer() -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut ssl_request = [0u8; 8];
            sock.read_exact(&mut ssl_request).await.unwrap();
            sock.write_all(b"S").await.unwrap();
            let chain: Vec<_> = crate::utils::tls::parse_pem_certs(TLS_FIXTURE_CERT_PEM, "f.pem")
                .unwrap()
                .into_iter()
                .map(rustls::pki_types::CertificateDer::from)
                .collect();
            let key =
                crate::utils::tls::parse_private_key_pem(TLS_FIXTURE_KEY_PEM, "f.key").unwrap();
            #[allow(deprecated)]
            let server_config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server_config));
            // Handshake outcome is the client's assertion; a rejected
            // name surfaces here as an accept error and is expected.
            let _ = acceptor.accept(sock).await;
        });
        addr
    }

    #[cfg(feature = "tls")]
    fn tls_fixture_client_config() -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        for cert in crate::utils::tls::parse_pem_certs(TLS_FIXTURE_CA_PEM, "ca.pem").unwrap() {
            roots
                .add(rustls::pki_types::CertificateDer::from(cert))
                .unwrap();
        }
        #[allow(deprecated)]
        rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
    }

    /// Hostname verification on the raw replication TLS upgrade: the
    /// fixture certificate is valid for `localhost` only, so dialing
    /// it as `127.0.0.1` must fail even though the chain verifies
    /// (verify-ca without verify-full is the CVE-2026-160082 class),
    /// and dialing `localhost` must succeed.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_upgrade_verifies_hostname_against_dialed_host() {
        for (host, expect_ok) in [("127.0.0.1", false), ("localhost", true)] {
            let addr = spawn_tls_fixture_peer().await;
            let tcp = TcpStream::connect(addr).await.unwrap();
            let cfg = ReplicationConfig {
                host: host.into(),
                port: addr.port(),
                use_tls: true,
                ..ReplicationConfig::default()
            };
            let result = negotiate_tls_with_config(&cfg, tcp, tls_fixture_client_config()).await;
            if expect_ok {
                assert!(result.is_ok(), "host {host}: {:?}", result.err());
            } else {
                let err = result.err().unwrap().to_string();
                assert!(
                    err.contains("not valid for name"),
                    "host {host} must fail name verification: {err}"
                );
            }
        }
    }
}
