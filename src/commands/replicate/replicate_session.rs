//! The replicate session: owns the decode → filter → transform → deliver run,
//! the LSN-advance policy, and the exit outcome behind one `new` + `run` seam.
//! The source and the applier sit behind narrow traits so the whole loop is
//! testable without a live Postgres, mirroring the consume session.

use anyhow::{bail, Result};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::dlq::{deliver_with_retry, DeliveryOutcome, DlqRecord, DlqStore, RetryPolicy};
use crate::replication::client::{ReplicationClient, ReplicationEvent};
use crate::replication::decoder::{decode_pgoutput, RelationCache};
use crate::replication::event::{derive_event_id, qualified_name, WalEvent};
use crate::replication::lsn::Lsn;
use crate::utils::error_class::classify;
use crate::utils::session_loop::{SessionExit, Shutdown};

use super::applier::PostgresApplier;
use super::filter::RowFilter;
use super::metrics::Metrics;
use super::sinks::WalSink;
use super::transforms::ColumnTransforms;
use super::OpFilter;

// ─────────────────────────────────────────────────────────────────────────────
// Seams
// ─────────────────────────────────────────────────────────────────────────────

/// The replication source: everything the session needs from the wire client.
#[async_trait]
pub(crate) trait EventSource: Send {
    async fn recv(&mut self) -> Result<Option<ReplicationEvent>>;
    fn update_applied_lsn(&self, lsn: Lsn);
    fn last_applied_lsn(&self) -> Lsn;
    fn stop(&self);
}

#[async_trait]
impl EventSource for ReplicationClient {
    async fn recv(&mut self) -> Result<Option<ReplicationEvent>> {
        ReplicationClient::recv(self).await
    }
    fn update_applied_lsn(&self, lsn: Lsn) {
        ReplicationClient::update_applied_lsn(self, lsn);
    }
    fn last_applied_lsn(&self) -> Lsn {
        ReplicationClient::last_applied_lsn(self)
    }
    fn stop(&self) {
        ReplicationClient::stop(self);
    }
}

/// The WAL applier (Postgres target). Gated by the same filter decision as the
/// fan-out sinks.
#[async_trait]
pub(crate) trait Applier: Send {
    fn handle_begin(&mut self);
    async fn handle_event(&mut self, event: &WalEvent) -> Result<()>;
    async fn handle_commit(&mut self) -> Result<()>;
}

#[async_trait]
impl Applier for PostgresApplier {
    fn handle_begin(&mut self) {
        PostgresApplier::handle_begin(self);
    }
    async fn handle_event(&mut self, event: &WalEvent) -> Result<()> {
        PostgresApplier::handle_event(self, event).await
    }
    async fn handle_commit(&mut self) -> Result<()> {
        PostgresApplier::handle_commit(self).await
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Session config (the slice of ReplicateArgs the loop needs)
// ─────────────────────────────────────────────────────────────────────────────

/// What the session needs from the CLI args to make its filtering and
/// boundary-emission decisions.
#[derive(Debug, Clone, Default)]
pub(crate) struct ReplicateSessionConfig {
    pub emit_txn_boundaries: bool,
    pub emit_schema: bool,
    pub tables: Vec<String>,
    pub ops: Vec<OpFilter>,
}

// ─────────────────────────────────────────────────────────────────────────────
// The session
// ─────────────────────────────────────────────────────────────────────────────

const RECV_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) struct ReplicateSession {
    config: ReplicateSessionConfig,
    row_filter: RowFilter,
    transforms: ColumnTransforms,
    sink: Arc<dyn WalSink>,
    applier: Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>>,
    resume_lsn: Arc<tokio::sync::Mutex<Lsn>>,
    rel_cache: RelationCache,
    /// Last WAL position that carried a DML/TRUNCATE change, and how many
    /// such changes have been seen at that position. Together they derive
    /// each change's stable `event_id` (see `derive_event_id`). Kept across
    /// sessions/reconnects so a replayed transaction re-derives the same
    /// ids; relation/boundary messages do not touch this state, since
    /// whether they are re-sent depends on cache state.
    last_change_lsn: Option<Lsn>,
    change_seq: u64,
    dlq: Option<Arc<DlqStore>>,
    retry: RetryPolicy,
    metrics: Option<Arc<Metrics>>,
}

/// Deliver one event (streamed WAL change or snapshot row) to the sink
/// with retry/backoff. On final failure the event is dead-lettered,
/// deduplicated by event_id+sink (falling back to LSN+sink for
/// boundary/relation events, which carry no event_id). Once the DLQ
/// copy is durably written the event counts as handled (`Ok`), so one
/// poison event cannot wedge the stream and grow slot lag forever;
/// recovery is `dlq replay` under the same event_id (out of order with
/// the live stream). `Err(())` — stop without acknowledging — is
/// reserved for when there is no DLQ or the DLQ write itself fails:
/// nothing is acked unpersisted.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver_to_sink(
    sink: &Arc<dyn WalSink>,
    dlq: &Option<Arc<DlqStore>>,
    retry: &RetryPolicy,
    metrics: &Option<Arc<Metrics>>,
    event_json: &str,
    env: &HashMap<String, String>,
    lsn: &str,
    what: &str,
) -> std::result::Result<(), ()> {
    let outcome = deliver_with_retry(retry, sink.name(), || sink.send_wal(event_json, env)).await;
    let DeliveryOutcome::Failed { attempts, error } = outcome else {
        if let Some(m) = metrics {
            m.inc_delivered();
        }
        return Ok(());
    };
    let error_class = classify(&error);
    if let Some(m) = metrics {
        m.inc_delivery_failure(error_class);
    }
    error!(
        sink = sink.name(), attempts, error = %error,
        error_class = error_class.as_str(),
        "Downstream send failed ({what})"
    );
    if let Some(store) = dlq {
        let payload = serde_json::from_str::<serde_json::Value>(event_json)
            .unwrap_or_else(|_| serde_json::Value::String(event_json.to_string()));
        let mut record = DlqRecord::new(
            "replicate",
            sink.name(),
            payload,
            attempts,
            &format!("{error:#}"),
        )
        // Dedupe on the stable per-change event_id when there is one:
        // `lsn` here is the server's WAL end at delivery time, which is
        // neither stable across redelivery nor unique per change, so it
        // would both duplicate DLQ copies and suppress distinct ones.
        .with_idempotency_key(Some(format!(
            "replicate:{}:{}",
            env.get(PGX_EVENT_ID).map_or(lsn, String::as_str),
            sink.name()
        )))
        .with_metadata("lsn", lsn)
        .with_metadata("error_class", error_class.as_str());
        for (env_key, meta_key) in [
            (PGX_OP, "op"),
            (PGX_SCHEMA, "schema"),
            (PGX_TABLE, "table"),
            (PGX_EVENT_ID, "event_id"),
            (PGX_SOURCE, "source"),
        ] {
            if let Some(v) = env.get(env_key) {
                record = record.with_metadata(meta_key, v.clone());
            }
        }
        match store.append_if_absent_key_async(record).await {
            Ok(true) => {
                if let Some(m) = metrics {
                    m.inc_dlq_written();
                }
                warn!(
                    lsn, dlq_path = %store.path().display(),
                    "Dead-lettered the undelivered event; stream advances, recover with dlq replay"
                );
                return Ok(());
            }
            Ok(false) => {
                debug!(lsn, "DLQ already holds this event; not duplicating");
                return Ok(());
            }
            Err(e) => error!(lsn, dlq_error = %e, "DLQ write failed for event"),
        }
    }
    Err(())
}

impl ReplicateSession {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: ReplicateSessionConfig,
        row_filter: RowFilter,
        transforms: ColumnTransforms,
        sink: Arc<dyn WalSink>,
        applier: Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>>,
        resume_lsn: Arc<tokio::sync::Mutex<Lsn>>,
        dlq: Option<Arc<DlqStore>>,
        retry: RetryPolicy,
        metrics: Option<Arc<Metrics>>,
    ) -> Self {
        Self {
            config,
            row_filter,
            transforms,
            sink,
            applier,
            resume_lsn,
            rel_cache: RelationCache::new(),
            last_change_lsn: None,
            change_seq: 0,
            dlq,
            retry,
            metrics,
        }
    }

    /// Deliver one WAL event with retry/backoff. On final failure a copy is
    /// dead-lettered (deduplicated by event_id+sink — falling back to
    /// LSN+sink for boundary/relation events, which carry no event_id —
    /// since the same event is redelivered after every reconnect) and
    /// `Err(())` tells the caller to
    /// end the session *without* advancing the LSN: the WAL slot remains the
    /// source of truth for redelivery and ordering, the DLQ copy is for
    /// inspection/replay. A poison event therefore still blocks the stream
    /// until the sink is fixed — deliberately, since skipping it would break
    /// ordering and the applier's transaction semantics.
    async fn deliver(
        &self,
        event_json: &str,
        env: &HashMap<String, String>,
        lsn: &str,
        what: &str,
    ) -> std::result::Result<(), ()> {
        deliver_to_sink(
            &self.sink,
            &self.dlq,
            &self.retry,
            &self.metrics,
            event_json,
            env,
            lsn,
            what,
        )
        .await
    }

    /// Acknowledge progress up to `lsn`, capped at the sink's durable
    /// watermark. A buffering sink (parquet/iceberg) returns Ok from
    /// `send_wal` while the event is still only in memory; acking the
    /// slot then would lose it on crash. The cap lifts when a flush
    /// empties the buffers (`durable_lsn` returns None again).
    fn ack(&self, source: &(impl EventSource + ?Sized), lsn: Lsn) {
        let capped = match self.sink.durable_lsn() {
            Some(durable) => lsn.min(durable),
            None => lsn,
        };
        source.update_applied_lsn(capped);
    }

    /// Run one session against a freshly connected source. Returns the existing
    /// `SessionExit` outcomes so the session-loop factory is unchanged. Owns
    /// the resume-LSN: on exit, progress is persisted before the outcome is
    /// returned.
    pub(crate) async fn run(
        &mut self,
        source: &mut (impl EventSource + ?Sized),
        shutdown: &mut Shutdown,
    ) -> SessionExit {
        if let Some(m) = &self.metrics {
            m.inc_sessions_started();
            m.set_ready(true);
        }
        let start_lsn = *self.resume_lsn.lock().await;
        // Furthest WAL position seen this session, so a timer flush can
        // ack up to it once the sink's buffers are durable.
        let mut last_seen_lsn = start_lsn;
        let flush_tick = self
            .sink
            .flush_check_interval()
            .unwrap_or(Duration::from_secs(3600));

        let mut clean_exit = false;
        let mut applier_guard = self.applier.lock().await;
        let mut applier = applier_guard.as_mut();

        loop {
            let ev = tokio::select! {
                biased;

                _ = shutdown.wait() => {
                    info!("Signal received, stopping replication");
                    source.stop();
                    clean_exit = true;
                    break;
                }

                _ = tokio::time::sleep(RECV_TIMEOUT) => {
                    warn!("Replication stream idle for 60s, reconnecting");
                    source.stop();
                    break;
                }

                _ = tokio::time::sleep(flush_tick) => {
                    // Buffering sinks flush on their interval even when
                    // the stream is idle; only then may the ack advance
                    // past the buffered events. A failed flush keeps the
                    // buffers (and the ack cap) and retries next tick.
                    match self.sink.flush_if_due().await {
                        Ok(()) => self.ack(source, last_seen_lsn),
                        Err(e) => warn!(error = %e, sink = self.sink.name(), "Sink interval flush failed; ack held, will retry"),
                    }
                    continue;
                }

                result = source.recv() => match result {
                    Ok(None) => {
                        clean_exit = true;
                        break;
                    }
                    Err(e) => {
                        error!(error = %e, error_class = classify(&e).as_str(), "Replication error");
                        break;
                    }
                    Ok(Some(ev)) => ev,
                },
            };

            match ev {
                ReplicationEvent::KeepAlive { wal_end } => {
                    last_seen_lsn = last_seen_lsn.max(wal_end);
                    self.ack(source, wal_end);
                }

                ReplicationEvent::Begin {
                    final_lsn,
                    xid,
                    commit_time,
                } => {
                    // A (re)played transaction always starts with Begin, so
                    // resetting the event_id sequence here makes redelivery
                    // re-derive the same ids — including a single-change
                    // transaction whose LSN equals the last one seen.
                    self.last_change_lsn = None;
                    self.change_seq = 0;

                    if let Some(applier) = applier.as_deref_mut() {
                        applier.handle_begin();
                    }

                    if self.config.emit_txn_boundaries {
                        let event = WalEvent::Begin {
                            lsn: final_lsn.to_string(),
                            commit_time,
                            xid,
                        };
                        log_event(&event, &final_lsn.to_string());
                        let env = event_env(&event, &final_lsn.to_string());
                        // Stop here so the reconnect resumes from the last
                        // acknowledged LSN. Continuing would let a later
                        // event advance the monotonic LSN past this one,
                        // silently dropping it.
                        if self
                            .deliver(&event.to_json(), &env, &final_lsn.to_string(), "Begin")
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    // No acknowledgment here: `final_lsn` is the transaction's
                    // commit LSN, and acknowledging it before the rows are
                    // delivered would claim progress that has not happened.
                    // Progress advances per row (no applier) or at Commit.
                }

                ReplicationEvent::Commit {
                    lsn,
                    end_lsn,
                    commit_time,
                } => {
                    self.last_change_lsn = None;
                    self.change_seq = 0;

                    if let Some(applier) = applier.as_deref_mut() {
                        if let Err(e) = applier.handle_commit().await {
                            error!(error = %e, "PG applier commit failed");
                            break;
                        }
                    }

                    if self.config.emit_txn_boundaries {
                        let event = WalEvent::Commit {
                            lsn: lsn.to_string(),
                            end_lsn: end_lsn.to_string(),
                            commit_time,
                        };
                        log_event(&event, &end_lsn.to_string());
                        let env = event_env(&event, &end_lsn.to_string());
                        // Stop here so the reconnect resumes from the last
                        // acknowledged LSN. Continuing would let a later
                        // event advance the monotonic LSN past this one,
                        // silently dropping it.
                        if self
                            .deliver(&event.to_json(), &env, &end_lsn.to_string(), "Commit")
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    last_seen_lsn = last_seen_lsn.max(end_lsn);
                    self.ack(source, end_lsn);
                }

                ReplicationEvent::XLogData {
                    data,
                    wal_start,
                    wal_end,
                } => {
                    let lsn_str = wal_end.to_string();
                    let is_pg_active = applier.is_some();

                    match decode_pgoutput(&data, &mut self.rel_cache) {
                        Ok(Some(mut event)) => {
                            // Assign the stable idempotency key before
                            // filtering/transforms, so it depends only on
                            // the WAL position and stream order — a
                            // redelivered change re-derives the same id
                            // regardless of sink/filter configuration.
                            if matches!(
                                event,
                                WalEvent::Insert { .. }
                                    | WalEvent::Update { .. }
                                    | WalEvent::Delete { .. }
                                    | WalEvent::Truncate { .. }
                            ) {
                                if self.last_change_lsn == Some(wal_start) {
                                    self.change_seq += 1;
                                } else {
                                    self.last_change_lsn = Some(wal_start);
                                    self.change_seq = 0;
                                }
                                let id = derive_event_id(&wal_start.to_string(), self.change_seq);
                                event.set_event_id(id);
                            }

                            // One gate: computed on the pre-transform event,
                            // then applied to the applier AND the sinks.
                            // Transforms apply afterward.
                            let forward = should_forward(&event, &self.config, &self.row_filter);

                            self.transforms.apply(&mut event);

                            log_event(&event, &lsn_str);

                            // Relation events teach the applier each
                            // table's replica-identity key columns (needed
                            // to address UPDATEs that carry no old tuple);
                            // they reach the applier even when
                            // --emit-schema keeps them from the sinks.
                            if matches!(event, WalEvent::Relation { .. }) {
                                if let Some(applier) = applier.as_deref_mut() {
                                    if let Err(e) = applier.handle_event(&event).await {
                                        error!(error = %e, "PG applier event failed");
                                        break;
                                    }
                                }
                            }

                            if forward {
                                if let Some(applier) = applier.as_deref_mut() {
                                    if !matches!(event, WalEvent::Relation { .. }) {
                                        if let Err(e) = applier.handle_event(&event).await {
                                            error!(error = %e, "PG applier event failed");
                                            break;
                                        }
                                    }
                                }

                                let env = event_env(&event, &lsn_str);
                                // See the Begin arm: never `continue` past an
                                // undelivered event, or a later LSN advance
                                // acknowledges it and it is lost for good.
                                if self
                                    .deliver(&event.to_json(), &env, &lsn_str, "row")
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }

                            // LSN-advance policy: with an applier active the rows
                            // are buffered until commit, so progress advances at
                            // commit boundaries; without one, it advances here.
                            last_seen_lsn = last_seen_lsn.max(wal_end);
                            if !is_pg_active {
                                self.ack(source, wal_end);
                            }
                        }
                        Ok(None) => {
                            last_seen_lsn = last_seen_lsn.max(wal_end);
                            self.ack(source, wal_end);
                        }
                        Err(e) => {
                            // Fail closed: continuing would let the next
                            // event advance the monotonic LSN past this
                            // one, silently acknowledging a lost change.
                            // Ending the session redelivers from the last
                            // acknowledged LSN (with reconnect backoff).
                            error!(error = %e, "WAL decode error; ending session to redeliver");
                            break;
                        }
                    }
                }
            }
        }

        drop(applier_guard);
        if let Some(m) = &self.metrics {
            m.set_ready(false);
        }

        let last_applied = source.last_applied_lsn();
        *self.resume_lsn.lock().await = last_applied;

        if clean_exit {
            SessionExit::Shutdown
        } else if last_applied != start_lsn {
            SessionExit::ReconnectAfterHealthy
        } else {
            SessionExit::Reconnect
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Filter helpers (table name, op)
// ─────────────────────────────────────────────────────────────────────────────

/// An empty `--table` entry can never match a real table (PostgreSQL
/// identifiers are non-empty), so it would silently drop every event
/// while the slot advances past them. Fail at startup instead; omit
/// `--table` entirely to forward all published tables.
pub(crate) fn validate_table_filters(filter: &[String]) -> Result<()> {
    if filter.iter().any(|f| f.is_empty()) {
        bail!(
            "--table must not be empty (an empty entry matches no table and              would silently drop every event); omit --table to forward all              published tables"
        );
    }
    Ok(())
}

fn table_matches(schema: &str, table: &str, filter: &[String]) -> bool {
    if filter.is_empty() {
        return true;
    }
    let qualified = qualified_name(schema, table);
    filter.iter().any(|f| f == table || f == &qualified)
}

fn op_matches(op: &str, filter: &[OpFilter]) -> bool {
    if filter.is_empty() {
        return true;
    }
    filter.iter().any(|f| match f {
        OpFilter::Insert => op == "insert",
        OpFilter::Update => op == "update",
        OpFilter::Delete => op == "delete",
        OpFilter::Truncate => op == "truncate",
    })
}

pub(crate) fn should_forward(
    event: &WalEvent,
    config: &ReplicateSessionConfig,
    row_filter: &RowFilter,
) -> bool {
    match event {
        WalEvent::Insert { schema, table, .. }
        | WalEvent::Update { schema, table, .. }
        | WalEvent::Delete { schema, table, .. } => {
            let op = event.op_label().to_lowercase();
            table_matches(schema, table, &config.tables)
                && op_matches(&op, &config.ops)
                && row_filter.should_forward(event)
        }
        WalEvent::Truncate { tables, .. } => {
            op_matches("truncate", &config.ops)
                && (config.tables.is_empty()
                    || tables.iter().any(|t| config.tables.iter().any(|f| f == t)))
        }
        WalEvent::Begin { .. } | WalEvent::Commit { .. } => config.emit_txn_boundaries,
        WalEvent::Relation { .. } => config.emit_schema,
        WalEvent::Keepalive { .. } => false,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Event → env-var map (for shell sinks)
// ─────────────────────────────────────────────────────────────────────────────

/// Env-var keys used to pass WAL event fields to child processes (single
/// source of truth; the shell/AMQP sinks and parquet/iceberg sinks read these).
pub(crate) const PGX_OP: &str = "PGX_OP";
pub(crate) const PGX_SCHEMA: &str = "PGX_SCHEMA";
pub(crate) const PGX_TABLE: &str = "PGX_TABLE";
pub(crate) const PGX_LSN: &str = "PGX_LSN";
pub(crate) const PGX_NEW: &str = "PGX_NEW";
pub(crate) const PGX_OLD: &str = "PGX_OLD";
pub(crate) const PGX_XID: &str = "PGX_XID";
pub(crate) const PGX_TABLES: &str = "PGX_TABLES";
pub(crate) const PGX_PAYLOAD: &str = "PGX_PAYLOAD";
pub(crate) const PGX_EVENT_ID: &str = "PGX_EVENT_ID";
pub(crate) const PGX_SOURCE: &str = "PGX_SOURCE";

fn json_or_dash(v: &impl serde::Serialize) -> String {
    match serde_json::to_string(v) {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "Failed to serialize row for event_env");
            String::new()
        }
    }
}

pub(crate) fn event_env(event: &WalEvent, lsn_str: &str) -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert(PGX_OP.to_string(), event.op_label().to_lowercase());
    env.insert(PGX_LSN.to_string(), lsn_str.to_string());
    if let Some(id) = event.event_id() {
        env.insert(PGX_EVENT_ID.to_string(), id.to_string());
    }

    match event {
        WalEvent::Insert {
            schema,
            table,
            new,
            snapshot,
            ..
        } => {
            env.insert(PGX_SCHEMA.to_string(), schema.clone());
            env.insert(PGX_TABLE.to_string(), table.clone());
            env.insert(PGX_NEW.to_string(), json_or_dash(new));
            if *snapshot {
                env.insert(PGX_SOURCE.to_string(), "snapshot".to_string());
            }
        }
        WalEvent::Update {
            schema,
            table,
            new,
            old,
            ..
        } => {
            env.insert(PGX_SCHEMA.to_string(), schema.clone());
            env.insert(PGX_TABLE.to_string(), table.clone());
            env.insert(PGX_NEW.to_string(), json_or_dash(new));
            if let Some(o) = old {
                env.insert(PGX_OLD.to_string(), json_or_dash(o));
            }
        }
        WalEvent::Delete {
            schema, table, old, ..
        } => {
            env.insert(PGX_SCHEMA.to_string(), schema.clone());
            env.insert(PGX_TABLE.to_string(), table.clone());
            env.insert(PGX_OLD.to_string(), json_or_dash(old));
        }
        WalEvent::Truncate { tables, .. } => {
            env.insert(PGX_TABLES.to_string(), tables.join(","));
        }
        WalEvent::Begin { xid, .. } => {
            env.insert(PGX_XID.to_string(), xid.to_string());
        }
        _ => {}
    }
    env
}

// ─────────────────────────────────────────────────────────────────────────────
// Console log helper
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) fn log_event(event: &WalEvent, lsn_str: &str) {
    match event {
        WalEvent::Insert { schema, table, .. } => debug!(
            op = "insert", schema = %schema, table = %table, lsn = %lsn_str, "WAL event"
        ),
        WalEvent::Update { schema, table, .. } => debug!(
            op = "update", schema = %schema, table = %table, lsn = %lsn_str, "WAL event"
        ),
        WalEvent::Delete { schema, table, .. } => debug!(
            op = "delete", schema = %schema, table = %table, lsn = %lsn_str, "WAL event"
        ),
        WalEvent::Truncate { tables, .. } => debug!(
            op = "truncate", tables = %tables.join(", "), lsn = %lsn_str, "WAL event"
        ),
        WalEvent::Begin { xid, .. } => debug!(op = "begin", xid, "WAL event"),
        WalEvent::Commit { .. } => debug!(op = "commit", lsn = %lsn_str, "WAL event"),
        WalEvent::Relation {
            schema,
            table,
            columns,
            schema_version,
            changes,
            ..
        } => debug!(
            op = "relation", schema = %schema, table = %table,
            col_count = columns.len(), schema_version = %schema_version,
            change_count = changes.len(), "WAL schema event"
        ),
        WalEvent::Keepalive { .. } => {}
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tests: the session is driven through `run()` with a scripted source and
// in-memory fakes, asserting the gate, the LSN policy, and session outcomes.
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::replicate::filter::parse_where_arg;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    #[test]
    fn empty_table_filter_fails_instead_of_dropping_everything() {
        assert!(validate_table_filters(&[]).is_ok());
        assert!(validate_table_filters(&["orders".into(), "public.users".into()]).is_ok());
        let err = validate_table_filters(&["orders".into(), String::new()]).unwrap_err();
        assert!(
            err.to_string().contains("--table must not be empty"),
            "{err}"
        );
    }

    struct FailingSink;
    #[async_trait::async_trait]
    impl WalSink for FailingSink {
        fn name(&self) -> &str {
            "failing"
        }
        async fn send_wal(&self, _event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
            anyhow::bail!("sink down")
        }
    }

    /// Regression (real-PG sink-outage script): a dead-lettered event
    /// must count as handled so the stream advances past a poison
    /// event; without a DLQ the failure must stay unacked.
    #[tokio::test]
    async fn dlq_write_advances_stream_no_dlq_stays_unacked() {
        let sink: Arc<dyn WalSink> = Arc::new(FailingSink);
        let retry = RetryPolicy {
            max_retries: 0,
            base_ms: 1,
            max_ms: 1,
        };
        let env = HashMap::from([(PGX_EVENT_ID.to_string(), "0/1#0".to_string())]);
        let event = r#"{"op":"insert","event_id":"0/1#0"}"#;

        let dir = std::env::temp_dir().join(format!("pgx-dlq-advance-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let dlq = Some(Arc::new(DlqStore::new(dir.join("dlq.jsonl"))));
        assert!(
            deliver_to_sink(&sink, &dlq, &retry, &None, event, &env, "0/1", "row")
                .await
                .is_ok()
        );
        // Second delivery of the same event: already in DLQ, still Ok.
        assert!(
            deliver_to_sink(&sink, &dlq, &retry, &None, event, &env, "0/1", "row")
                .await
                .is_ok()
        );
        assert!(
            deliver_to_sink(&sink, &None, &retry, &None, event, &env, "0/1", "row")
                .await
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── pgoutput test encoders ──────────────────────────────────────────────

    fn u16(v: u16) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    fn u32(v: u32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    fn cstring(s: &str) -> Vec<u8> {
        let mut b = s.as_bytes().to_vec();
        b.push(0);
        b
    }

    fn rel_msg(rel_id: u32, schema: &str, table: &str, cols: &[(&str, u32)]) -> Vec<u8> {
        let mut b = vec![b'R'];
        b.extend(u32(rel_id));
        b.extend(cstring(schema));
        b.extend(cstring(table));
        b.push(0); // replica identity
        b.extend(u16(cols.len() as u16));
        for (name, type_id) in cols {
            b.push(0); // flags
            b.extend(cstring(name));
            b.extend(u32(*type_id));
            b.extend((-1i32).to_be_bytes()); // type modifier
        }
        b
    }

    fn text_col(v: &str) -> Vec<u8> {
        let mut b = vec![b't'];
        b.extend(u32(v.len() as u32));
        b.extend(v.as_bytes());
        b
    }

    fn insert_msg(rel_id: u32, vals: &[&str]) -> Vec<u8> {
        let mut b = vec![b'I'];
        b.extend(u32(rel_id));
        b.push(b'N');
        b.extend(u16(vals.len() as u16));
        for v in vals {
            b.extend(text_col(v));
        }
        b
    }

    fn xlog(lsn: u64, data: Vec<u8>) -> ReplicationEvent {
        ReplicationEvent::XLogData {
            wal_start: Lsn::from_u64(lsn),
            wal_end: Lsn::from_u64(lsn),
            data: bytes::Bytes::from(data),
        }
    }

    fn begin_event(final_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Begin {
            final_lsn: Lsn::from_u64(final_lsn),
            xid: 1,
            commit_time: 0,
        }
    }

    fn commit_event(end_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Commit {
            lsn: Lsn::from_u64(end_lsn),
            end_lsn: Lsn::from_u64(end_lsn),
            commit_time: 0,
        }
    }

    // ── Fakes ───────────────────────────────────────────────────────────────

    #[derive(Default)]
    struct ApplierLog {
        began: usize,
        commits: usize,
        relations: usize,
        events: Vec<WalEvent>,
    }

    struct FakeApplier {
        log: Arc<StdMutex<ApplierLog>>,
        fail_on: Option<usize>,
    }

    #[async_trait]
    impl Applier for FakeApplier {
        fn handle_begin(&mut self) {
            self.log.lock().unwrap().began += 1;
        }
        async fn handle_event(&mut self, event: &WalEvent) -> Result<()> {
            let mut log = self.log.lock().unwrap();
            if matches!(event, WalEvent::Relation { .. }) {
                // Key-column learning, not a DML delivery: counted apart
                // so fail_on indexes DML events only.
                log.relations += 1;
                return Ok(());
            }
            if Some(log.events.len()) == self.fail_on {
                drop(log);
                anyhow::bail!("applier failed");
            }
            log.events.push(event.clone());
            Ok(())
        }
        async fn handle_commit(&mut self) -> Result<()> {
            self.log.lock().unwrap().commits += 1;
            Ok(())
        }
    }

    struct FakeSink {
        sent: Arc<StdMutex<Vec<String>>>,
        /// Fail the Nth `send_wal` call (0-based); the event is not recorded.
        fail_on: Option<usize>,
        calls: std::sync::atomic::AtomicUsize,
        /// Simulate a buffering sink's durable watermark cap.
        durable_cap: Option<Lsn>,
    }

    #[async_trait]
    impl WalSink for FakeSink {
        fn name(&self) -> &str {
            "fake"
        }
        async fn send_wal(&self, event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if Some(n) == self.fail_on {
                anyhow::bail!("sink failed");
            }
            self.sent.lock().unwrap().push(event_json.to_string());
            Ok(())
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
        fn durable_lsn(&self) -> Option<Lsn> {
            self.durable_cap
        }
    }

    struct ScriptedSource {
        events: VecDeque<ReplicationEvent>,
        applied: Cell<Lsn>,
    }

    impl ScriptedSource {
        fn new(events: Vec<ReplicationEvent>) -> Self {
            Self {
                events: events.into(),
                applied: Cell::new(Lsn::ZERO),
            }
        }
    }

    #[async_trait]
    impl EventSource for ScriptedSource {
        async fn recv(&mut self) -> Result<Option<ReplicationEvent>> {
            Ok(self.events.pop_front())
        }
        fn update_applied_lsn(&self, lsn: Lsn) {
            self.applied.set(lsn);
        }
        fn last_applied_lsn(&self) -> Lsn {
            self.applied.get()
        }
        fn stop(&self) {}
    }

    // ── Harness ─────────────────────────────────────────────────────────────

    enum ApplierMode {
        None,
        Ok,
        FailOn(usize),
    }

    struct Harness {
        session: ReplicateSession,
        applier_log: Arc<StdMutex<ApplierLog>>,
        sink_log: Arc<StdMutex<Vec<String>>>,
        resume: Arc<tokio::sync::Mutex<Lsn>>,
    }

    impl Harness {
        fn new(config: ReplicateSessionConfig, row_filter: RowFilter, mode: ApplierMode) -> Self {
            Self::with_sink_failure(config, row_filter, mode, None, None)
        }

        fn with_sink_failure(
            config: ReplicateSessionConfig,
            row_filter: RowFilter,
            mode: ApplierMode,
            sink_fail_on: Option<usize>,
            durable_cap: Option<Lsn>,
        ) -> Self {
            let applier_log = Arc::new(StdMutex::new(ApplierLog::default()));
            let sink_log = Arc::new(StdMutex::new(Vec::new()));
            let resume = Arc::new(tokio::sync::Mutex::new(Lsn::ZERO));

            let applier = match mode {
                ApplierMode::None => None,
                ApplierMode::Ok | ApplierMode::FailOn(_) => Some(Box::new(FakeApplier {
                    log: applier_log.clone(),
                    fail_on: match mode {
                        ApplierMode::FailOn(n) => Some(n),
                        _ => None,
                    },
                })
                    as Box<dyn Applier>),
            };

            let sink: Arc<dyn WalSink> = Arc::new(FakeSink {
                sent: sink_log.clone(),
                fail_on: sink_fail_on,
                calls: std::sync::atomic::AtomicUsize::new(0),
                durable_cap,
            });

            let session = ReplicateSession::new(
                config,
                row_filter,
                ColumnTransforms::new(),
                sink,
                Arc::new(tokio::sync::Mutex::new(applier)),
                resume.clone(),
                None,
                RetryPolicy {
                    max_retries: 0,
                    base_ms: 1,
                    max_ms: 1,
                },
                None,
            );

            Self {
                session,
                applier_log,
                sink_log,
                resume,
            }
        }

        async fn run(&mut self, events: Vec<ReplicationEvent>) -> SessionExit {
            let mut source = ScriptedSource::new(events);
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let mut shutdown = Shutdown::from_receiver(rx);
            self.session.run(&mut source, &mut shutdown).await
        }

        async fn applied(&self) -> Lsn {
            *self.resume.lock().await
        }

        fn applier_events(&self) -> Vec<WalEvent> {
            self.applier_log.lock().unwrap().events.clone()
        }

        fn sink_sent(&self) -> Vec<String> {
            self.sink_log.lock().unwrap().clone()
        }
    }

    fn orders_relation() -> Vec<u8> {
        rel_msg(1, "public", "orders", &[("id", 23), ("status", 25)])
    }

    // ── Tests ───────────────────────────────────────────────────────────────

    /// Regression for the live bug: `--where` filters must gate the applier as
    /// well as the sinks, so filtered-out rows never reach the target.
    #[tokio::test]
    async fn where_filter_gates_the_applier_and_the_sink() {
        let mut rf = RowFilter::new();
        let (key, expr) = parse_where_arg("public.orders:status = 'active'").unwrap();
        rf.add(key, expr);

        let mut h = Harness::new(ReplicateSessionConfig::default(), rf, ApplierMode::Ok);
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "inactive"])),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        let events = h.applier_events();
        assert_eq!(
            events.len(),
            1,
            "filtered-out row must not reach the applier"
        );
        match &events[0] {
            WalEvent::Insert {
                schema, table, new, ..
            } => {
                assert_eq!(schema, "public");
                assert_eq!(table, "orders");
                assert_eq!(new.get("status").and_then(|c| c.as_str()), Some("active"));
            }
            other => panic!("expected insert, got {other:?}"),
        }
        let sent = h.sink_sent();
        assert_eq!(sent.len(), 1, "filtered-out row must not reach the sink");
        assert!(sent[0].contains("\"active\""));
    }

    /// The table filter gates both the applier and the sink identically.
    #[tokio::test]
    async fn table_filter_gates_the_applier_and_the_sink() {
        let config = ReplicateSessionConfig {
            tables: vec!["public.orders".to_string()],
            ..ReplicateSessionConfig::default()
        };
        let mut h = Harness::new(config, RowFilter::new(), ApplierMode::Ok);
        let exit = h
            .run(vec![
                xlog(10, rel_msg(1, "public", "orders", &[("id", 23)])),
                xlog(20, rel_msg(2, "public", "inventory", &[("id", 23)])),
                xlog(30, insert_msg(1, &["42"])),
                xlog(40, insert_msg(2, &["7"])),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        assert_eq!(
            h.applier_events().len(),
            1,
            "only orders reaches the applier"
        );
        assert_eq!(h.sink_sent().len(), 1, "only orders reaches the sink");
    }

    /// Without an applier, LSN advances per XLogData and every event is sunk.
    #[tokio::test]
    async fn without_applier_lsn_advances_per_xlogdata() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
        );
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        assert_eq!(h.applied().await, Lsn::from_u64(30));
        assert_eq!(h.sink_sent().len(), 2);
    }

    /// A buffering sink's durable watermark caps every ack — per-row,
    /// commit, and keepalive alike — so the slot is never acked past
    /// events that exist only in the sink's memory buffer.
    #[tokio::test]
    async fn ack_never_passes_sink_durable_watermark() {
        let mut h = Harness::with_sink_failure(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
            None,
            Some(Lsn::from_u64(15)),
        );
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])),
                ReplicationEvent::KeepAlive {
                    wal_end: Lsn::from_u64(100),
                },
            ])
            .await;
        assert!(matches!(exit, SessionExit::Shutdown));
        assert_eq!(h.applied().await, Lsn::from_u64(15));
        assert_eq!(h.sink_sent().len(), 2, "events still delivered to the sink");
    }

    /// With an applier active, per-row LSNs are not advanced; progress moves at
    /// commit boundaries, and the buffered rows reach the applier.
    #[tokio::test]
    async fn with_applier_lsn_advances_at_commit() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::Ok,
        );
        let exit = h
            .run(vec![
                begin_event(10),
                xlog(15, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])),
                commit_event(40),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        assert_eq!(h.applied().await, Lsn::from_u64(40));
        let log = h.applier_log.lock().unwrap();
        assert_eq!(log.began, 1);
        assert_eq!(log.commits, 1);
        assert_eq!(log.events.len(), 2);
        // The Relation reached the applier (key-column learning) even
        // though --emit-schema is off and the sink never saw it.
        assert_eq!(log.relations, 1);
        assert_eq!(h.sink_sent().len(), 2);
    }

    /// With boundary emission on, BEGIN and COMMIT are forwarded to the sink.
    #[tokio::test]
    async fn emit_txn_boundaries_forwards_begin_and_commit() {
        let config = ReplicateSessionConfig {
            emit_txn_boundaries: true,
            ..ReplicateSessionConfig::default()
        };
        let mut h = Harness::new(config, RowFilter::new(), ApplierMode::None);
        let exit = h
            .run(vec![
                begin_event(10),
                xlog(15, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                commit_event(30),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        let sent = h.sink_sent();
        assert_eq!(sent.len(), 3);
        assert!(sent[0].contains("\"op\":\"begin\""));
        assert!(sent[2].contains("\"op\":\"commit\""));
        assert_eq!(h.applied().await, Lsn::from_u64(30));
    }

    /// An applier failure before any progress is a plain reconnect: the loop
    /// must not `continue` forever with the LSN stuck.
    #[tokio::test]
    async fn applier_failure_without_progress_is_reconnect() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::FailOn(0),
        );
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
            ])
            .await;

        assert!(matches!(exit, SessionExit::Reconnect));
        assert_eq!(h.applied().await, Lsn::ZERO);
    }

    /// An applier failure after a committed transaction counts as healthy
    /// progress: reconnect-after-healthy, and the committed LSN is persisted.
    #[tokio::test]
    async fn applier_failure_after_progress_is_reconnect_after_healthy() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::FailOn(1),
        );
        let exit = h
            .run(vec![
                begin_event(10),
                xlog(15, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                commit_event(40),
                xlog(50, insert_msg(1, &["43", "active"])),
            ])
            .await;

        assert!(matches!(exit, SessionExit::ReconnectAfterHealthy));
        assert_eq!(h.applied().await, Lsn::from_u64(40));
    }

    /// A keepalive acknowledges the server's latest LSN.
    #[tokio::test]
    async fn keepalive_advances_applied_lsn() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
        );
        let exit = h
            .run(vec![ReplicationEvent::KeepAlive {
                wal_end: Lsn::from_u64(50),
            }])
            .await;

        assert!(matches!(exit, SessionExit::Shutdown));
        assert_eq!(h.applied().await, Lsn::from_u64(50));
    }

    fn sent_event_ids(h: &Harness) -> Vec<String> {
        h.sink_sent()
            .iter()
            .map(|j| {
                serde_json::from_str::<serde_json::Value>(j).unwrap()["event_id"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    /// Every DML event carries a stable event_id; changes sharing one WAL
    /// record (same wal_start, e.g. multi-row INSERT) get distinct seq
    /// suffixes, and replaying the transaction re-derives identical ids.
    #[tokio::test]
    async fn event_ids_are_stable_across_redelivery_and_unique_per_change() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
        );
        let script = || {
            vec![
                begin_event(100),
                xlog(20, orders_relation()),
                xlog(30, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])), // same WAL record
                xlog(40, insert_msg(1, &["44", "active"])),
                commit_event(110),
            ]
        };

        h.run(script()).await;
        let first = sent_event_ids(&h);
        assert_eq!(first.len(), 3);
        assert!(first[0].ends_with("#0"), "{first:?}");
        assert!(first[1].ends_with("#1"), "{first:?}");
        assert!(first[2].ends_with("#0"), "{first:?}");
        let unique: std::collections::HashSet<_> = first.iter().collect();
        assert_eq!(unique.len(), 3, "distinct changes, distinct ids");

        // Redelivery of the same transaction (reconnect replay).
        h.run(script()).await;
        let second = sent_event_ids(&h);
        assert_eq!(&second[3..], &first[..], "redelivery re-derives same ids");
    }

    /// Regression: a single-change transaction redelivered in-process must
    /// not get a bumped seq just because its LSN was the last one seen.
    #[tokio::test]
    async fn single_change_txn_redelivery_keeps_event_id() {
        let mut h = Harness::new(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
        );
        let script = || {
            vec![
                begin_event(100),
                // Relation first, as pgoutput always sends it: decoding a
                // change for an unknown relation now fails closed and ends
                // the session for redelivery instead of forwarding it.
                xlog(20, orders_relation()),
                xlog(30, insert_msg(1, &["42", "active"])),
                commit_event(110),
            ]
        };
        h.run(script()).await;
        h.run(script()).await;
        let ids = sent_event_ids(&h);
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], ids[1]);
    }

    /// Regression: a failed sink send must not be skipped. Previously the loop
    /// `continue`d, so the next event advanced the monotonic LSN past the
    /// undelivered one and it was never redelivered. Now the session ends and
    /// the resume LSN stays at the last event that was actually delivered.
    #[tokio::test]
    async fn sink_failure_ends_session_without_skipping_the_event() {
        let mut h = Harness::with_sink_failure(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
            Some(1),
            None,
        );
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])), // sink fails here
                xlog(40, insert_msg(1, &["44", "active"])), // must not be reached
            ])
            .await;

        assert!(matches!(
            exit,
            SessionExit::Reconnect | SessionExit::ReconnectAfterHealthy
        ));
        assert_eq!(h.applied().await, Lsn::from_u64(20));
        assert_eq!(h.sink_sent().len(), 1);
    }

    /// A sink failure on the very first event leaves progress untouched, so the
    /// reconnect replays from the start position.
    #[tokio::test]
    async fn sink_failure_on_first_row_does_not_acknowledge_it() {
        let mut h = Harness::with_sink_failure(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
            Some(0),
            None,
        );
        let exit = h
            .run(vec![
                xlog(10, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
            ])
            .await;

        // The Relation message itself counts as progress (LSN 10); the
        // failed insert at LSN 20 is not acknowledged.
        assert!(matches!(exit, SessionExit::ReconnectAfterHealthy));
        assert_eq!(h.applied().await, Lsn::from_u64(10));
        assert!(h.sink_sent().is_empty());
    }

    /// Regression: BEGIN must not acknowledge the transaction's commit LSN
    /// before its rows are delivered. A mid-transaction sink failure leaves
    /// progress at the last delivered row, not at the commit LSN.
    #[tokio::test]
    async fn begin_does_not_acknowledge_commit_lsn_before_rows_are_delivered() {
        let mut h = Harness::with_sink_failure(
            ReplicateSessionConfig::default(),
            RowFilter::new(),
            ApplierMode::None,
            Some(1),
            None,
        );
        let exit = h
            .run(vec![
                begin_event(100),
                xlog(15, orders_relation()),
                xlog(20, insert_msg(1, &["42", "active"])),
                xlog(30, insert_msg(1, &["43", "active"])), // sink fails here
                commit_event(110),
            ])
            .await;

        assert!(matches!(
            exit,
            SessionExit::Reconnect | SessionExit::ReconnectAfterHealthy
        ));
        assert_eq!(h.applied().await, Lsn::from_u64(20));
    }
}
