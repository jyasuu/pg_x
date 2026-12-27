//! Dead-letter queue (DLQ) for events whose sink delivery ultimately fails.
//!
//! Storage is an append-only JSONL file (zero new dependencies): each line is
//! either a record or a tombstone, and readers fold the log by record id
//! (last write wins, tombstone deletes). Appends are `fsync`ed before the
//! caller settles the event (ack / LSN advance / continue), so a crash after
//! settling cannot lose an event that was reported as dead-lettered.
//!
//! Why not SQLite / a Postgres table? SQLite would add a dependency (and a
//! C library) for what is a low-volume failure path; a PG table would require
//! DDL on the user's database and would be unavailable exactly when the
//! database is the thing that is down. JSONL is inspectable with standard
//! tools and replayable by `pgx dlq replay`.
//!
//! Security: the file contains raw database event payloads. It is created
//! with mode `0600` (parent directory `0700` when we create it) and existing
//! files are tightened to `0600` on write. Sink credentials are never stored:
//! targets and error strings are sanitized (URL userinfo/query stripped,
//! `password=`-style values redacted) before they reach disk. The payload
//! itself is stored verbatim — that is the point of a DLQ — so treat the file
//! as sensitive data.

use anyhow::{Context, Result};
use clap::Args;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};

use crate::utils::config::DlqConfig;

// ─────────────────────────────────────────────────────────────────────────────
// CLI / config resolution
// ─────────────────────────────────────────────────────────────────────────────

/// DLQ flags shared by `listen`, `consume`, and `replicate`.
#[derive(Args, Debug, Clone, Default)]
pub struct DlqArgs {
    /// Dead-letter queue file for events whose sink delivery ultimately
    /// fails (default: ~/.pgx/dlq.jsonl, created 0600 on first failure).
    #[arg(long = "dlq-path", env = "PGX_DLQ_PATH")]
    pub dlq_path: Option<PathBuf>,

    /// Disable the dead-letter queue. Failed events are then only logged
    /// (listen) or follow the command's existing error policy.
    #[arg(long = "disable-dlq", default_value_t = false)]
    pub disable_dlq: bool,

    /// Retries after the first sink-delivery attempt before an event is
    /// dead-lettered (default 3; 0 = single attempt, then DLQ).
    #[arg(long = "dlq-max-retries")]
    pub dlq_max_retries: Option<u32>,

    /// Base sink-retry delay in milliseconds, doubling per attempt
    /// (default 500).
    #[arg(long = "dlq-retry-base-ms")]
    pub dlq_retry_base_ms: Option<u64>,

    /// Cap for the sink-retry delay in milliseconds (default 30000).
    #[arg(long = "dlq-retry-max-ms")]
    pub dlq_retry_max_ms: Option<u64>,
}

/// Sink-delivery retry policy: exponential backoff with jitter via
/// [`crate::utils::backoff::delay`], the same helper the reconnect loops use.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// Retries after the first attempt.
    pub max_retries: u32,
    pub base_ms: u64,
    pub max_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_ms: 500,
            max_ms: 30_000,
        }
    }
}

/// Resolved DLQ settings for one command run.
pub struct DlqSettings {
    pub store: Option<Arc<DlqStore>>,
    pub retry: RetryPolicy,
}

impl DlqArgs {
    /// Merge CLI flags over the `[dlq]` config section over built-in
    /// defaults. The DLQ is enabled by default: `listen` is otherwise
    /// at-most-once, so silently dropping failed events is the worse
    /// default. The file is only created on the first dead-lettered event.
    pub fn resolve(&self, cfg: Option<&DlqConfig>) -> Result<DlqSettings> {
        let retry = RetryPolicy {
            max_retries: self
                .dlq_max_retries
                .or(cfg.and_then(|c| c.max_retries))
                .unwrap_or(3),
            base_ms: self
                .dlq_retry_base_ms
                .or(cfg.and_then(|c| c.retry_base_ms))
                .unwrap_or(500),
            max_ms: self
                .dlq_retry_max_ms
                .or(cfg.and_then(|c| c.retry_max_ms))
                .unwrap_or(30_000),
        };
        crate::utils::backoff::validate(
            retry.base_ms,
            retry.max_ms,
            "--dlq-retry-base-ms",
            "--dlq-retry-max-ms",
        )?;

        let enabled = !self.disable_dlq && cfg.and_then(|c| c.enabled).unwrap_or(true);
        if !enabled {
            warn!("DLQ disabled — events whose sink delivery fails will not be persisted");
            return Ok(DlqSettings { store: None, retry });
        }

        let path = self
            .dlq_path
            .clone()
            .or_else(|| cfg.and_then(|c| c.path.as_ref()).map(|p| expand_home(p)))
            .or_else(default_dlq_path);
        match path {
            Some(path) => {
                info!(dlq_path = %path.display(), max_retries = retry.max_retries,
                    "DLQ enabled (file created 0600 on first dead-lettered event)");
                Ok(DlqSettings {
                    store: Some(Arc::new(DlqStore::new(path))),
                    retry,
                })
            }
            None => {
                warn!(
                    "DLQ enabled but no path could be resolved (no home directory); \
                       pass --dlq-path. Failed events will not be persisted"
                );
                Ok(DlqSettings { store: None, retry })
            }
        }
    }
}

/// Default DLQ location: `~/.pgx/dlq.jsonl`, next to `~/.pgx/config.toml`.
pub fn default_dlq_path() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".pgx").join("dlq.jsonl"))
}

fn expand_home(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(p)
}

// ─────────────────────────────────────────────────────────────────────────────
// Record
// ─────────────────────────────────────────────────────────────────────────────

/// One dead-lettered event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqRecord {
    /// Unique record id (UUIDv4); also used as the replay idempotency key
    /// when the event carries none of its own.
    pub id: String,
    /// Record format version.
    pub version: u32,
    /// When the event was first dead-lettered (RFC 3339, UTC).
    pub created_at: String,
    /// When this version of the record was written (RFC 3339, UTC).
    pub updated_at: String,
    /// Producing command: `listen`, `consume`, or `replicate`.
    pub source: String,
    /// Sink kind that failed (e.g. `webhook-simple`, `shell`, `fan-out`).
    pub sink_kind: String,
    /// Non-secret sink target descriptor (sanitized URL, exchange/routing
    /// key, topic, index…). Never contains credentials or shell commands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_target: Option<String>,
    /// The original event payload, verbatim.
    pub payload: Value,
    /// Stable idempotency key when the event has one (broker message id,
    /// WAL LSN…), so replay receivers can dedupe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Delivery attempts made before dead-lettering (1 + retries used).
    pub attempts: u32,
    /// Replay attempts made since (updated by `pgx dlq replay`).
    #[serde(default)]
    pub replay_attempts: u32,
    /// Last failure reason, sanitized and truncated.
    pub last_error: String,
    /// Non-secret context: channel, topic, query, stage, LSN, mode…
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

impl DlqRecord {
    pub fn new(
        source: &str,
        sink_kind: &str,
        payload: Value,
        attempts: u32,
        last_error: &str,
    ) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            version: 1,
            created_at: now.clone(),
            updated_at: now,
            source: source.to_string(),
            sink_kind: sink_kind.to_string(),
            sink_target: None,
            payload,
            idempotency_key: None,
            attempts,
            replay_attempts: 0,
            last_error: redact_secrets(last_error),
            metadata: BTreeMap::new(),
        }
    }

    pub fn with_target(mut self, target: Option<String>) -> Self {
        self.sink_target = target.and_then(|t| sanitize_target(&t));
        self
    }

    pub fn with_idempotency_key(mut self, key: Option<String>) -> Self {
        self.idempotency_key = key.filter(|k| !k.is_empty());
        self
    }

    pub fn with_metadata(mut self, key: &str, value: impl Into<String>) -> Self {
        self.metadata.insert(key.to_string(), value.into());
        self
    }
}

/// One JSONL line in the DLQ file.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum DlqLine {
    Record { record: Box<DlqRecord> },
    Tombstone { id: String, at: String },
}

/// Live DLQ depth snapshot for metrics: how many records are waiting,
/// how many lines could not be parsed, and when the oldest live record
/// was first dead-lettered (epoch seconds).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DlqDepth {
    pub live: u64,
    pub corrupt_lines: u64,
    pub oldest_created_at_epoch: Option<i64>,
}

/// One live record's index entry: display summary plus the byte offset
/// of its latest line, so listing / selecting records never loads every
/// payload. Load the full record with [`DlqStore::load`].
#[derive(Debug, Clone)]
pub struct DlqIndexEntry {
    pub id: String,
    pub created_at: String,
    pub source: String,
    pub sink_kind: String,
    pub sink_target: Option<String>,
    pub attempts: u32,
    pub replay_attempts: u32,
    pub last_error: String,
    offset: u64,
    len: u64,
}

/// Hard cap on one DLQ JSONL line when reading. A legitimate record is
/// one event payload; 512 MiB is far beyond any sane event while still
/// bounding what a corrupt or hostile file (e.g. gigabytes with no
/// newline) can make a reader allocate. Oversized lines count as
/// corrupt and reading resyncs at the next newline, so one bad line
/// cannot strand the records after it.
const MAX_DLQ_LINE_BYTES: usize = 512 * 1024 * 1024;

enum CappedLine {
    Line(Vec<u8>),
    Oversized,
}

/// Read one `\n`-terminated line, allocating at most `cap` bytes for it.
/// Bytes past the cap are drained without allocation up to the newline.
fn next_capped_line<R: BufRead>(reader: &mut R, cap: usize) -> std::io::Result<Option<CappedLine>> {
    Ok(next_capped_line_counted(reader, cap)?.map(|(line, _)| line))
}

/// Like [`next_capped_line`], plus total bytes consumed from the reader
/// (line bytes + the newline), so callers can track file offsets.
fn next_capped_line_counted<R: BufRead>(
    reader: &mut R,
    cap: usize,
) -> std::io::Result<Option<(CappedLine, u64)>> {
    let mut buf: Vec<u8> = Vec::new();
    let mut oversized = false;
    let mut saw_any = false;
    let mut consumed: u64 = 0;
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            return Ok(if oversized {
                Some((CappedLine::Oversized, consumed))
            } else if saw_any {
                Some((CappedLine::Line(buf), consumed))
            } else {
                None
            });
        }
        saw_any = true;
        let (take, done) = match chunk.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos, true),
            None => (chunk.len(), false),
        };
        if !oversized {
            if buf.len() + take > cap {
                oversized = true;
                buf = Vec::new(); // free what we accumulated
            } else {
                buf.extend_from_slice(&chunk[..take]);
            }
        }
        let n = if done { take + 1 } else { take };
        consumed += n as u64;
        reader.consume(n);
        if done {
            return Ok(Some((
                if oversized {
                    CappedLine::Oversized
                } else {
                    CappedLine::Line(buf)
                },
                consumed,
            )));
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Store
// ─────────────────────────────────────────────────────────────────────────────

/// Append-only JSONL DLQ store. All operations take an inter-process lock
/// file (`<path>.lock`, `O_EXCL`) so a running `listen`/`consume`/`replicate`
/// and a concurrent `pgx dlq replay`/`purge` cannot interleave writes.
pub struct DlqStore {
    path: PathBuf,
    /// Serializes threads in this process before they contend on the
    /// lock file.
    mutex: Mutex<()>,
}

impl DlqStore {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            mutex: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Append a record and fsync before returning.
    pub fn append(&self, record: &DlqRecord) -> Result<()> {
        let _guard = self.lock()?;
        self.append_line_locked(&DlqLine::Record {
            record: Box::new(record.clone()),
        })
    }

    /// Append only if no live record already carries the same idempotency
    /// key (used by `replicate`, where the same WAL event is redelivered
    /// after every reconnect until the sink recovers). Returns whether the
    /// record was appended. Records without a key always append.
    pub fn append_if_absent_key(&self, record: &DlqRecord) -> Result<bool> {
        let _guard = self.lock()?;
        if let Some(key) = &record.idempotency_key {
            // Shallow streaming scan (id + key only): this runs on every
            // redelivery during a sink outage, so it must not load every
            // live payload the way `list_locked` does.
            if self.has_live_key_locked(key, MAX_DLQ_LINE_BYTES)? {
                return Ok(false);
            }
        }
        self.append_line_locked(&DlqLine::Record {
            record: Box::new(record.clone()),
        })?;
        Ok(true)
    }

    /// Append a new version of an existing record (replay failure bookkeeping).
    pub fn update(&self, record: &DlqRecord) -> Result<()> {
        let mut record = record.clone();
        record.updated_at = chrono::Utc::now().to_rfc3339();
        self.append(&record)
    }

    /// Mark a record as replayed/removed by appending a tombstone.
    pub fn remove(&self, id: &str) -> Result<()> {
        let _guard = self.lock()?;
        self.append_line_locked(&DlqLine::Tombstone {
            id: id.to_string(),
            at: chrono::Utc::now().to_rfc3339(),
        })
    }

    /// All live records in first-seen order, plus the number of corrupt
    /// lines skipped. Test-only: production paths use [`Self::index`]
    /// plus [`Self::load`] so payloads load only when selected.
    #[cfg(test)]
    pub fn list(&self) -> Result<(Vec<DlqRecord>, usize)> {
        let _guard = self.lock()?;
        self.list_locked()
    }

    /// Index live records (summary + line offset) without loading any
    /// payload, in first-seen order, plus corrupt-line count. Same fold
    /// semantics as [`Self::list`].
    pub fn index(&self) -> Result<(Vec<DlqIndexEntry>, usize)> {
        let _guard = self.lock()?;
        self.index_locked_capped(MAX_DLQ_LINE_BYTES)
    }

    /// Load the full record an index entry points at. Fails if the file
    /// changed under the entry (offset now holds a different record),
    /// rather than silently returning the wrong payload.
    pub fn load(&self, entry: &DlqIndexEntry) -> Result<DlqRecord> {
        let _guard = self.lock()?;
        self.load_locked(entry)
    }

    fn load_locked(&self, entry: &DlqIndexEntry) -> Result<DlqRecord> {
        let mut file = std::fs::File::open(&self.path)
            .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))?;
        file.seek(SeekFrom::Start(entry.offset))
            .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))?;
        let mut buf = vec![0u8; entry.len as usize];
        file.read_exact(&mut buf)
            .with_context(|| format!("DLQ file {} changed since indexing", self.path.display()))?;
        match serde_json::from_slice::<DlqLine>(&buf) {
            Ok(DlqLine::Record { record }) if record.id == entry.id => Ok(*record),
            _ => anyhow::bail!(
                "DLQ file {} changed since indexing (record {} no longer at its offset); re-run",
                self.path.display(),
                entry.id
            ),
        }
    }

    /// Count live records without loading payloads: stream the JSONL
    /// file parsing only `kind`/`id`/`created_at` per line and fold by
    /// record id (same last-write-wins semantics as [`Self::list`]).
    /// Deliberately takes no lock file: this feeds a metrics gauge, so
    /// a torn final line mid-append may count as corrupt for one scrape
    /// and self-correct on the next — preferable to a scrape blocking
    /// (or being blocked by) a writer for up to the lock timeout.
    /// A missing file is depth zero, not an error.
    pub fn depth(&self) -> Result<DlqDepth> {
        self.depth_capped(MAX_DLQ_LINE_BYTES)
    }

    fn depth_capped(&self, max_line_bytes: usize) -> Result<DlqDepth> {
        #[derive(Deserialize)]
        struct DepthLine {
            kind: String,
            #[serde(default)]
            id: Option<String>,
            #[serde(default)]
            record: Option<DepthRecord>,
        }
        #[derive(Deserialize)]
        struct DepthRecord {
            id: String,
            #[serde(default)]
            created_at: Option<String>,
        }

        let file = match std::fs::File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(DlqDepth::default()),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))
            }
        };
        let mut live: HashMap<String, Option<i64>> = HashMap::new();
        let mut corrupt = 0u64;
        let mut reader = std::io::BufReader::new(file);
        while let Some(line) = next_capped_line(&mut reader, max_line_bytes)
            .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))?
        {
            let line = match line {
                CappedLine::Line(bytes) => bytes,
                // Oversized lines are corrupt for gauge purposes; the
                // reader has already resynced to the next line.
                CappedLine::Oversized => {
                    corrupt += 1;
                    continue;
                }
            };
            if line.iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            match serde_json::from_slice::<DepthLine>(&line) {
                Ok(DepthLine {
                    kind,
                    record: Some(record),
                    ..
                }) if kind == "record" => {
                    let epoch = record
                        .created_at
                        .as_deref()
                        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                        .map(|t| t.timestamp());
                    live.insert(record.id, epoch);
                }
                Ok(DepthLine {
                    kind, id: Some(id), ..
                }) if kind == "tombstone" => {
                    live.remove(&id);
                }
                _ => corrupt += 1,
            }
        }
        Ok(DlqDepth {
            live: live.len() as u64,
            corrupt_lines: corrupt,
            oldest_created_at_epoch: live.values().filter_map(|e| *e).min(),
        })
    }

    /// Remove every record by rewriting the file empty (compaction).
    /// Returns how many live records were removed.
    pub fn purge(&self) -> Result<usize> {
        let _guard = self.lock()?;
        let (entries, _) = self.index_locked_capped(MAX_DLQ_LINE_BYTES)?;
        self.rewrite_locked(&[])?;
        Ok(entries.len())
    }

    /// Async wrapper: the fsync must not block a runtime worker thread.
    pub async fn append_async(self: &Arc<Self>, record: DlqRecord) -> Result<()> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || store.append(&record))
            .await
            .context("DLQ append task panicked")?
    }

    pub async fn append_if_absent_key_async(self: &Arc<Self>, record: DlqRecord) -> Result<bool> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || store.append_if_absent_key(&record))
            .await
            .context("DLQ append task panicked")?
    }

    // ── internals (callers hold the lock) ───────────────────────────────────

    #[cfg(test)]
    fn list_locked(&self) -> Result<(Vec<DlqRecord>, usize)> {
        self.list_locked_capped(MAX_DLQ_LINE_BYTES)
    }

    #[cfg(test)]
    fn list_locked_capped(&self, max_line_bytes: usize) -> Result<(Vec<DlqRecord>, usize)> {
        let (entries, corrupt) = self.index_locked_capped(max_line_bytes)?;
        let mut records = Vec::with_capacity(entries.len());
        for entry in &entries {
            records.push(self.load_locked(entry)?);
        }
        Ok((records, corrupt))
    }

    /// Fold the log into index entries: shallow-parse each line (payload
    /// skipped via `IgnoredAny`, never built into a `Value` tree) and
    /// keep only the summary + offset of each live record's latest line.
    /// Peak memory is one line plus summaries, however large the DLQ.
    fn index_locked_capped(&self, max_line_bytes: usize) -> Result<(Vec<DlqIndexEntry>, usize)> {
        #[derive(Deserialize)]
        struct IndexLine {
            kind: String,
            #[serde(default)]
            id: Option<String>,
            #[serde(default)]
            record: Option<IndexRecord>,
        }
        #[derive(Deserialize)]
        struct IndexRecord {
            id: String,
            // Required-but-unused fields mirror `DlqRecord` so a line
            // missing them counts corrupt here exactly as in `list`.
            #[allow(dead_code)]
            version: u32,
            created_at: String,
            #[allow(dead_code)]
            updated_at: String,
            source: String,
            sink_kind: String,
            #[serde(default)]
            sink_target: Option<String>,
            #[allow(dead_code)]
            payload: serde::de::IgnoredAny,
            attempts: u32,
            #[serde(default)]
            replay_attempts: u32,
            last_error: String,
        }

        let file = match std::fs::File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))
            }
        };
        let mut order: Vec<String> = Vec::new();
        let mut live: BTreeMap<String, DlqIndexEntry> = BTreeMap::new();
        let mut corrupt = 0usize;
        let mut offset: u64 = 0;
        let mut reader = std::io::BufReader::new(file);
        while let Some((line, consumed)) = next_capped_line_counted(&mut reader, max_line_bytes)
            .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))?
        {
            let line_offset = offset;
            offset += consumed;
            let line = match line {
                CappedLine::Line(bytes) => bytes,
                CappedLine::Oversized => {
                    corrupt += 1;
                    continue;
                }
            };
            if line.iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            match serde_json::from_slice::<IndexLine>(&line) {
                Ok(IndexLine {
                    kind,
                    record: Some(record),
                    ..
                }) if kind == "record" => {
                    if !live.contains_key(&record.id) {
                        order.push(record.id.clone());
                    }
                    live.insert(
                        record.id.clone(),
                        DlqIndexEntry {
                            id: record.id,
                            created_at: record.created_at,
                            source: record.source,
                            sink_kind: record.sink_kind,
                            sink_target: record.sink_target,
                            attempts: record.attempts,
                            replay_attempts: record.replay_attempts,
                            last_error: record.last_error,
                            offset: line_offset,
                            len: line.len() as u64,
                        },
                    );
                }
                Ok(IndexLine {
                    kind, id: Some(id), ..
                }) if kind == "tombstone" => {
                    live.remove(&id);
                }
                _ => corrupt += 1,
            }
        }
        let entries = order
            .into_iter()
            .filter_map(|id| live.remove(&id))
            .collect();
        Ok((entries, corrupt))
    }

    /// Whether any live record carries `key`, folding the log with a
    /// shallow parse (record id + idempotency key, tombstones applied)
    /// so payloads are never loaded. Corrupt/oversized lines are
    /// skipped, matching `list_locked` semantics: an unreadable line
    /// cannot prove the key is present, so the caller appends.
    fn has_live_key_locked(&self, key: &str, max_line_bytes: usize) -> Result<bool> {
        #[derive(Deserialize)]
        struct KeyLine {
            kind: String,
            #[serde(default)]
            id: Option<String>,
            #[serde(default)]
            record: Option<KeyRecord>,
        }
        #[derive(Deserialize)]
        struct KeyRecord {
            id: String,
            #[serde(default)]
            idempotency_key: Option<String>,
        }

        let file = match std::fs::File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))
            }
        };
        let mut live: HashMap<String, Option<String>> = HashMap::new();
        let mut reader = std::io::BufReader::new(file);
        while let Some(line) = next_capped_line(&mut reader, max_line_bytes)
            .with_context(|| format!("Cannot read DLQ file {}", self.path.display()))?
        {
            let CappedLine::Line(line) = line else {
                continue;
            };
            if line.iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            match serde_json::from_slice::<KeyLine>(&line) {
                Ok(KeyLine {
                    kind,
                    record: Some(record),
                    ..
                }) if kind == "record" => {
                    live.insert(record.id, record.idempotency_key);
                }
                Ok(KeyLine {
                    kind, id: Some(id), ..
                }) if kind == "tombstone" => {
                    live.remove(&id);
                }
                _ => {}
            }
        }
        Ok(live.values().any(|k| k.as_deref() == Some(key)))
    }

    fn append_line_locked(&self, line: &DlqLine) -> Result<()> {
        ensure_parent_dir(&self.path)?;
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&self.path)
            .with_context(|| format!("Cannot open DLQ file {}", self.path.display()))?;
        tighten_permissions(&self.path);
        let mut buf = serde_json::to_string(line).context("Cannot serialize DLQ record")?;
        buf.push('\n');
        file.write_all(buf.as_bytes())
            .with_context(|| format!("Cannot write DLQ file {}", self.path.display()))?;
        file.sync_all()
            .with_context(|| format!("Cannot fsync DLQ file {}", self.path.display()))?;
        sync_parent_dir(&self.path);
        Ok(())
    }

    fn rewrite_locked(&self, records: &[DlqRecord]) -> Result<()> {
        ensure_parent_dir(&self.path)?;
        let tmp = self
            .path
            .with_extension(format!("jsonl.tmp.{}", std::process::id()));
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts
                .open(&tmp)
                .with_context(|| format!("Cannot create DLQ temp file {}", tmp.display()))?;
            tighten_permissions(&tmp);
            for record in records {
                let line = DlqLine::Record {
                    record: Box::new(record.clone()),
                };
                writeln!(file, "{}", serde_json::to_string(&line)?)?;
            }
            file.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path).with_context(|| {
            format!(
                "Cannot replace DLQ file {} with {}",
                self.path.display(),
                tmp.display()
            )
        })?;
        tighten_permissions(&self.path);
        sync_parent_dir(&self.path);
        Ok(())
    }

    fn lock(&self) -> Result<LockGuard<'_>> {
        self.lock_with_timeout(Duration::from_secs(10))
    }

    fn lock_with_timeout(&self, timeout: Duration) -> Result<LockGuard<'_>> {
        let guard = self
            .mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // The lock file lives next to the DLQ file; make sure the parent
        // exists so first-ever appends can lock too. Read-only operations
        // on a nonexistent DLQ in a nonexistent directory must not create
        // anything, so only create the parent when the DLQ file's directory
        // is expected to be written to — callers that only read check
        // existence first via `list` on a missing path returning early
        // *after* locking. To keep `dlq list` side-effect free, skip the
        // lock file entirely when neither file nor parent exists.
        let parent_exists = self
            .path
            .parent()
            .map(|p| p.as_os_str().is_empty() || p.exists())
            .unwrap_or(true);
        if !parent_exists && !self.path.exists() {
            return Ok(LockGuard {
                _mutex: guard,
                lock_path: None,
                token: String::new(),
            });
        }
        ensure_parent_dir(&self.path)?;
        let lock_path = lock_path_for(&self.path);
        // Owner identity written into the lock file: pid (for liveness
        // checks by contenders) plus a per-acquisition token (so Drop
        // only removes a lock file that is still ours).
        static LOCK_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let token = format!(
            "{}:{}",
            std::process::id(),
            LOCK_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            match opts.open(&lock_path) {
                Ok(mut f) => {
                    let _ = writeln!(f, "{token}");
                    return Ok(LockGuard {
                        _mutex: guard,
                        lock_path: Some(lock_path),
                        token,
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    // Break locks left behind by a crashed process, but
                    // never a live owner's lock: mtime alone is not proof
                    // of death (a huge DLQ scan or slow fsync can hold
                    // the lock past any age threshold, and breaking it
                    // lets append race purge's rename and lose records).
                    // A dead owner pid breaks immediately; the age rule
                    // remains only when liveness cannot be determined.
                    let owner_alive = lock_owner_alive(&lock_path);
                    let aged = std::fs::metadata(&lock_path)
                        .and_then(|m| m.modified())
                        .map(|t| t.elapsed().unwrap_or_default() > Duration::from_secs(60))
                        .unwrap_or(false);
                    if owner_alive == Some(false) || (owner_alive.is_none() && aged) {
                        warn!(lock = %lock_path.display(),
                            "Removing stale DLQ lock file");
                        let _ = std::fs::remove_file(&lock_path);
                        continue;
                    }
                    if std::time::Instant::now() >= deadline {
                        anyhow::bail!(
                            "Timed out waiting for DLQ lock {} (another pgx process \
                             may be writing; if none is, remove the lock file)",
                            lock_path.display()
                        );
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("Cannot create DLQ lock file {}", lock_path.display())
                    })
                }
            }
        }
    }
}

struct LockGuard<'a> {
    _mutex: std::sync::MutexGuard<'a, ()>,
    lock_path: Option<PathBuf>,
    token: String,
}

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        if let Some(p) = &self.lock_path {
            // Only remove the lock file if it is still ours; if it was
            // broken as stale and re-acquired by another process,
            // removing it would unguard that owner's critical section.
            let ours = std::fs::read_to_string(p)
                .map(|c| c.trim() == self.token)
                .unwrap_or(false);
            if ours {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

/// Whether the process named in a DLQ lock file is still alive.
/// `None` when it cannot be determined (unparsable content, or a
/// platform without `/proc`); callers then fall back to lock age.
/// Legacy lock files contain a bare pid, current ones `pid:token`.
fn lock_owner_alive(lock_path: &Path) -> Option<bool> {
    let content = std::fs::read_to_string(lock_path).ok()?;
    let pid: u32 = content.trim().split(':').next()?.parse().ok()?;
    if pid == std::process::id() {
        return Some(true);
    }
    #[cfg(target_os = "linux")]
    {
        Some(Path::new(&format!("/proc/{pid}")).exists())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

fn lock_path_for(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(".lock");
    PathBuf::from(s)
}

fn ensure_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Cannot create DLQ directory {}", parent.display()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
    }
    Ok(())
}

fn tighten_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            if meta.permissions().mode() & 0o777 != 0o600 {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn sync_parent_dir(path: &Path) {
    // Best-effort: the append/rewrite already fsynced the file; a
    // directory-sync failure must not fail a DLQ write that landed.
    let _ = crate::utils::fs::sync_parent_dir(path);
}

// ─────────────────────────────────────────────────────────────────────────────
// Sanitization — credentials must never reach the DLQ file
// ─────────────────────────────────────────────────────────────────────────────

/// Sanitize a sink target descriptor: if it parses as a URL, strip userinfo,
/// query, and fragment (webhook URLs often carry tokens in the query; AMQP /
/// NATS / Postgres URLs carry passwords in userinfo). Non-URL descriptors
/// (exchange names, topics) pass through redaction.
pub fn sanitize_target(target: &str) -> Option<String> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(mut url) = url::Url::parse(trimmed) {
        let _ = url.set_username("");
        let _ = url.set_password(None);
        url.set_query(None);
        url.set_fragment(None);
        return Some(url.to_string());
    }
    Some(redact_secrets(trimmed))
}

/// Redact credential-looking fragments from an error string and truncate it.
/// Error messages from HTTP/AMQP clients routinely embed the full URL,
/// including passwords and tokens.
pub fn redact_secrets(s: &str) -> String {
    let mut out = redact_secrets_full(s);
    const MAX: usize = 500;
    if out.chars().count() > MAX {
        out = out.chars().take(MAX).collect::<String>() + "…";
    }
    out
}

/// [`redact_secrets`] without the length cap, for operator-facing error
/// chains where truncating would hide the cause (top-level exit message,
/// log lines). Library errors (reqwest, lapin, …) routinely embed the
/// full credential URL in their Display, so any surface printing an
/// error chain must pass through here.
pub fn redact_secrets_full(s: &str) -> String {
    let mut out = redact_url_userinfo(s);
    for key in [
        "password",
        "passwd",
        "pwd",
        "token",
        "secret",
        "api_key",
        "apikey",
        "signature",
        "authorization",
    ] {
        out = redact_key_value(&out, key);
    }
    // Standalone "Bearer <token>" (e.g. an echoed Authorization header).
    out = redact_bearer(&out);
    out
}

/// Replace `scheme://user:pass@` with `scheme://***@` wherever it appears.
fn redact_url_userinfo(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(idx) = rest.find("://") {
        let after = &rest[idx + 3..];
        // Userinfo ends at the first '@' before any '/', '?', '#', or space.
        let authority_end = after
            .find(|c: char| c == '/' || c == '?' || c == '#' || c.is_whitespace())
            .unwrap_or(after.len());
        if let Some(at) = after[..authority_end].rfind('@') {
            out.push_str(&rest[..idx + 3]);
            out.push_str("***@");
            rest = &after[at + 1..];
        } else {
            out.push_str(&rest[..idx + 3]);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn redact_bearer(s: &str) -> String {
    let lower = s.to_lowercase();
    let mut out = String::with_capacity(s.len());
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("bearer ") {
        let value_start = pos + rel + "bearer ".len();
        let value_len = s[value_start..]
            .find(|c: char| c.is_whitespace() || c == '"' || c == ',')
            .unwrap_or(s.len() - value_start);
        if value_len == 0 {
            break;
        }
        out.push_str(&s[pos..value_start]);
        out.push_str("***");
        pos = value_start + value_len;
    }
    out.push_str(&s[pos..]);
    out
}

/// Replace `key=value` / `key: value` values (case-insensitive key) with `***`.
fn redact_key_value(s: &str, key: &str) -> String {
    let lower = s.to_lowercase();
    let mut out = String::with_capacity(s.len());
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find(key) {
        let start = pos + rel;
        let after_key = start + key.len();
        // Require a separator right after the key so `tokenizer=1` survives.
        let sep = s[after_key..].chars().next();
        if !matches!(sep, Some('=') | Some(':')) {
            out.push_str(&s[pos..after_key]);
            pos = after_key;
            continue;
        }
        let value_start = after_key + 1;
        let value_len = if key == "authorization" {
            s[value_start..]
                .find([',', ';', '"'])
                .unwrap_or(s.len() - value_start)
        } else {
            s[value_start..]
                .find(|c: char| c.is_whitespace() || c == '&' || c == ',' || c == ';' || c == '"')
                .unwrap_or(s.len() - value_start)
        };
        out.push_str(&s[pos..value_start]);
        out.push_str("***");
        pos = value_start + value_len;
    }
    out.push_str(&s[pos..]);
    out
}

// ─────────────────────────────────────────────────────────────────────────────
// Retry-then-dead-letter delivery
// ─────────────────────────────────────────────────────────────────────────────

/// Outcome of [`deliver_with_retry`].
pub enum DeliveryOutcome {
    /// `attempts` is kept for callers/tests that report retry counts.
    #[allow(dead_code)]
    Delivered {
        attempts: u32,
    },
    Failed {
        attempts: u32,
        error: anyhow::Error,
    },
}

/// Attempt delivery, retrying with exponential backoff + jitter
/// ([`crate::utils::backoff::delay`]) up to `policy.max_retries` times.
/// The caller dead-letters on `Failed` — this helper never drops an event
/// silently: every retry and the final failure are logged by the caller
/// with the attempt count returned here.
///
/// Note some sinks retry internally too (the webhook transport retries
/// twice), so total attempts can exceed `1 + max_retries` for those sinks.
pub async fn deliver_with_retry<F, Fut>(
    policy: &RetryPolicy,
    sink_name: &str,
    mut attempt: F,
) -> DeliveryOutcome
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        match attempt().await {
            Ok(()) => return DeliveryOutcome::Delivered { attempts },
            Err(e) => {
                let retries_used = attempts - 1;
                if retries_used >= policy.max_retries {
                    return DeliveryOutcome::Failed { attempts, error: e };
                }
                let delay =
                    crate::utils::backoff::delay(retries_used + 1, policy.base_ms, policy.max_ms);
                warn!(
                    sink = sink_name,
                    attempt = attempts,
                    max_retries = policy.max_retries,
                    delay_ms = delay.as_millis() as u64,
                    error = %e,
                    "Sink delivery failed; retrying with backoff"
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn store_in(dir: &tempfile::TempDir) -> DlqStore {
        DlqStore::new(dir.path().join("sub").join("dlq.jsonl"))
    }

    fn record(payload: Value) -> DlqRecord {
        DlqRecord::new("listen", "webhook-simple", payload, 4, "boom")
    }

    #[test]
    fn append_list_remove_purge_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        // Listing a nonexistent DLQ is empty and creates nothing.
        let (records, corrupt) = store.list().unwrap();
        assert!(records.is_empty() && corrupt == 0);
        assert!(!store.path().exists());

        let a = record(json!({"n": 1}));
        let b = record(json!({"n": 2}));
        store.append(&a).unwrap();
        store.append(&b).unwrap();
        let (records, corrupt) = store.list().unwrap();
        assert_eq!(corrupt, 0);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].id, a.id);
        assert_eq!(records[1].payload, json!({"n": 2}));

        // Update replaces in place (same id, order preserved).
        let mut b2 = b.clone();
        b2.replay_attempts = 1;
        b2.last_error = "still down".to_string();
        store.update(&b2).unwrap();
        let (records, _) = store.list().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].replay_attempts, 1);

        store.remove(&a.id).unwrap();
        let (records, _) = store.list().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, b.id);

        assert_eq!(store.purge().unwrap(), 1);
        let (records, _) = store.list().unwrap();
        assert!(records.is_empty());
    }

    #[test]
    fn index_summaries_and_load_latest_version() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let a = record(json!({"n": 1}));
        let b = record(json!({"n": 2}));
        store.append(&a).unwrap();
        store.append(&b).unwrap();
        // Update: index must point at the latest line, order preserved.
        let mut a2 = a.clone();
        a2.payload = json!({"n": 10});
        a2.replay_attempts = 2;
        store.update(&a2).unwrap();
        store.remove(&b.id).unwrap();

        let (entries, corrupt) = store.index().unwrap();
        assert_eq!(corrupt, 0);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, a.id);
        assert_eq!(entries[0].replay_attempts, 2);
        let loaded = store.load(&entries[0]).unwrap();
        assert_eq!(loaded.payload, json!({"n": 10}));

        // A stale entry (file rewritten under it) fails loudly instead
        // of returning whatever record now sits at the offset.
        store.purge().unwrap();
        store.append(&record(json!({"n": 99}))).unwrap();
        assert!(store.load(&entries[0]).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn file_and_parent_permissions_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        store.append(&record(json!(1))).unwrap();
        let mode = std::fs::metadata(store.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "DLQ file must be 0600");
        let parent_mode = std::fs::metadata(store.path().parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(parent_mode, 0o700, "created DLQ directory must be 0700");

        // A pre-existing world-readable file is tightened on append.
        std::fs::set_permissions(store.path(), std::fs::Permissions::from_mode(0o644)).unwrap();
        store.append(&record(json!(2))).unwrap();
        let mode = std::fs::metadata(store.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn redact_secrets_full_masks_chain_without_truncating() {
        // A top-level anyhow chain as printed on exit: context line plus
        // a library error embedding the credential URL, longer than the
        // DLQ 500-char cap. The full variant must mask every secret and
        // keep the tail (the actual cause) intact.
        let chain = format!(
            "Webhook POST failed to http://alice:s3cretPW@127.0.0.1:1/hook?token=tok123\n\nCaused by:\n    error sending request for url (http://127.0.0.1:1/hook?token=tok123): {}\n    amqp://bob:hunter2@broker/vhost Authorization: Bearer abc123",
            "x".repeat(600)
        );
        let out = redact_secrets_full(&chain);
        for secret in ["s3cretPW", "tok123", "hunter2", "abc123"] {
            assert!(!out.contains(secret), "leaked {secret}: {out}");
        }
        assert!(out.ends_with("Authorization:***"), "{out}");
        assert!(out.chars().count() > 500, "must not truncate: {out}");
        // The capped variant still truncates for DLQ storage.
        assert!(redact_secrets(&chain).chars().count() <= 501);
    }

    #[test]
    fn corrupt_lines_are_counted_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        store.append(&record(json!(1))).unwrap();
        // Simulate a torn write.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(store.path())
            .unwrap();
        writeln!(f, "{{\"kind\":\"record\",\"record\":{{\"id\":\"x\"").unwrap();
        drop(f);
        let (records, corrupt) = store.list().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(corrupt, 1);
    }

    #[test]
    fn depth_counts_live_records_without_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        // Missing file: depth zero, not an error, creates nothing.
        assert_eq!(store.depth().unwrap(), DlqDepth::default());
        assert!(!store.path().exists());

        let mut a = record(json!({"big": "x".repeat(10_000)}));
        a.created_at = "2026-01-02T00:00:00Z".to_string();
        let mut b = record(json!(2));
        b.created_at = "2026-01-01T00:00:00Z".to_string();
        store.append(&a).unwrap();
        store.append(&b).unwrap();
        // Update of the same id must not double-count.
        store.update(&b).unwrap();
        let depth = store.depth().unwrap();
        assert_eq!(depth.live, 2);
        assert_eq!(depth.corrupt_lines, 0);
        assert_eq!(
            depth.oldest_created_at_epoch,
            Some(
                chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                    .unwrap()
                    .timestamp()
            )
        );

        // Tombstone (replay/purge path) reduces depth; a torn line is
        // counted corrupt, never as a live record.
        store.remove(&b.id).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(store.path())
            .unwrap();
        writeln!(f, "{{\"kind\":\"record\",\"record\":{{\"id\":\"x\"").unwrap();
        drop(f);
        let depth = store.depth().unwrap();
        assert_eq!(depth.live, 1);
        assert_eq!(depth.corrupt_lines, 1);
    }

    #[test]
    fn append_if_absent_key_dedupes() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let r = record(json!(1)).with_idempotency_key(Some("0/1A2B:webhook".into()));
        assert!(store.append_if_absent_key(&r).unwrap());
        let r2 = record(json!(1)).with_idempotency_key(Some("0/1A2B:webhook".into()));
        assert!(!store.append_if_absent_key(&r2).unwrap());
        assert_eq!(store.list().unwrap().0.len(), 1);
        // After removal the key is free again.
        store.remove(&r.id).unwrap();
        assert!(store.append_if_absent_key(&r2).unwrap());
    }

    #[test]
    fn secrets_never_reach_the_record() {
        let r = DlqRecord::new(
            "listen",
            "rabbitmq-simple",
            json!({"a": 1}),
            4,
            "connect amqp://guest:s3cret@mq:5672/%2F failed password=hunter2 token=abc123 \
             Authorization: Bearer tok-xyz https://h.example/x?signature=sig123",
        )
        .with_target(Some(
            "https://user:p4ss@hooks.example.com/x?token=abc123#frag".to_string(),
        ));
        let serialized = serde_json::to_string(&r).unwrap();
        for secret in ["s3cret", "hunter2", "abc123", "p4ss", "tok-xyz", "sig123"] {
            assert!(
                !serialized.contains(secret),
                "leaked {secret}: {serialized}"
            );
        }
        assert_eq!(
            r.sink_target.as_deref(),
            Some("https://hooks.example.com/x")
        );
        // Non-URL targets pass through.
        assert_eq!(
            sanitize_target("orders/order.created").as_deref(),
            Some("orders/order.created")
        );
    }

    #[tokio::test]
    async fn retry_succeeds_after_transient_failures() {
        let calls = AtomicU32::new(0);
        let policy = RetryPolicy {
            max_retries: 3,
            base_ms: 1,
            max_ms: 2,
        };
        let outcome = deliver_with_retry(&policy, "test", || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 2 {
                    anyhow::bail!("transient")
                }
                Ok(())
            }
        })
        .await;
        assert!(matches!(
            outcome,
            DeliveryOutcome::Delivered { attempts: 3 }
        ));
    }

    #[tokio::test]
    async fn retry_exhaustion_reports_attempts() {
        let policy = RetryPolicy {
            max_retries: 2,
            base_ms: 1,
            max_ms: 2,
        };
        let outcome =
            deliver_with_retry(&policy, "test", || async { anyhow::bail!("permanent") }).await;
        match outcome {
            DeliveryOutcome::Failed { attempts, error } => {
                assert_eq!(attempts, 3);
                assert!(error.to_string().contains("permanent"));
            }
            DeliveryOutcome::Delivered { .. } => panic!("must fail"),
        }
    }
    #[test]
    fn non_utf8_line_is_one_corrupt_line_not_a_dead_dlq() {
        // Previously `list` used read_to_string on the whole file, so a
        // single non-UTF8 corrupt line made every record unreadable and
        // replay impossible; `depth` errored the same way via lines().
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let a = record(json!(1));
        let b = record(json!(2));
        store.append(&a).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(store.path())
            .unwrap();
        f.write_all(&[0xff, 0xfe, b'\n']).unwrap();
        drop(f);
        store.append(&b).unwrap();

        let (records, corrupt) = store.list().unwrap();
        assert_eq!(corrupt, 1);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].id, a.id);
        assert_eq!(records[1].id, b.id);
        let depth = store.depth().unwrap();
        assert_eq!(depth.live, 2);
        assert_eq!(depth.corrupt_lines, 1);
    }

    #[test]
    fn oversized_line_counts_corrupt_and_resyncs() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let a = record(json!(1));
        let b = record(json!(2));
        store.append(&a).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(store.path())
            .unwrap();
        // No newline for 8 KiB: with a 1 KiB cap this must be drained,
        // counted corrupt once, and not swallow the following record.
        writeln!(f, "{}", "x".repeat(8192)).unwrap();
        drop(f);
        store.append(&b).unwrap();

        let (records, corrupt) = store.list_locked_capped(1024).unwrap();
        assert_eq!(corrupt, 1);
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].id, b.id);
        let depth = store.depth_capped(1024).unwrap();
        assert_eq!(depth.live, 2);
        assert_eq!(depth.corrupt_lines, 1);
        // The shallow key scan resyncs the same way.
        assert!(!store.has_live_key_locked("nope", 1024).unwrap());
    }

    #[test]
    fn legacy_dlq_line_without_newer_fields_loads() {
        // Frozen v1 shape before sink_target / idempotency_key /
        // replay_attempts / metadata existed. Upgrading must not strand
        // records already on disk. See docs/compatibility.md.
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let legacy = r#"{"kind":"record","record":{"id":"legacy-1","version":1,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z","source":"replicate","sink_kind":"webhook","payload":{"op":"insert","rel_id":1,"schema":"public","table":"t","new":{"id":"1"}},"attempts":4,"last_error":"boom"}}"#;
        std::fs::create_dir_all(store.path().parent().unwrap()).unwrap();
        std::fs::write(store.path(), format!("{legacy}\n")).unwrap();
        let (records, corrupt) = store.list().unwrap();
        assert_eq!(corrupt, 0);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, "legacy-1");
        assert_eq!(records[0].replay_attempts, 0);
        assert!(records[0].metadata.is_empty());
    }

    #[test]
    fn future_dlq_line_with_unknown_fields_loads() {
        // A newer writer's extra fields must not make the whole line
        // "corrupt" for an older reader.
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let future = r#"{"kind":"record","future_line_field":true,"record":{"id":"future-1","version":1,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z","source":"replicate","sink_kind":"webhook","payload":{},"attempts":1,"last_error":"boom","future_record_field":[1,2]}}"#;
        std::fs::create_dir_all(store.path().parent().unwrap()).unwrap();
        std::fs::write(store.path(), format!("{future}\n")).unwrap();
        let (records, corrupt) = store.list().unwrap();
        assert_eq!(corrupt, 0);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, "future-1");
    }

    #[test]
    fn dead_owner_lock_breaks_and_live_owner_lock_is_never_broken() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        std::fs::create_dir_all(store.path().parent().unwrap()).unwrap();
        let lock_path = lock_path_for(store.path());

        // A lock left by a dead process breaks immediately, not after
        // the old 60s age rule (which the 10s wait could never reach,
        // so every DLQ op failed for a minute after a crash).
        #[cfg(target_os = "linux")]
        {
            std::fs::write(&lock_path, "4000000000:0\n").unwrap();
            let guard = store
                .lock_with_timeout(Duration::from_millis(500))
                .expect("dead owner's lock must break");
            drop(guard);
            assert!(!lock_path.exists(), "own lock removed on drop");
        }

        // A live owner's lock is never broken, however old it looks:
        // breaking it would let append race purge's rename.
        std::fs::write(&lock_path, format!("{}:other\n", std::process::id())).unwrap();
        let err = store
            .lock_with_timeout(Duration::from_millis(200))
            .err()
            .expect("live owner's lock must not break");
        assert!(err.to_string().contains("Timed out waiting"), "{err}");
        assert!(lock_path.exists(), "live owner's lock untouched");
    }
}
