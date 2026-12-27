use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::warn;

/// Buffers documents and flushes them to Elasticsearch via the `_bulk` API.
/// Threshold-based: flushes when `max_items` is reached.
pub struct BulkBuffer {
    inner: Mutex<Inner>,
    /// Serializes flushes so concurrent confirmed pushes coalesce: items
    /// enqueued while a `_bulk` POST is in flight form the next batch
    /// instead of racing parallel POSTs.
    flush_lock: Mutex<()>,
    client: reqwest::Client,
    es_url: String,
    max_items: usize,
}

/// Cap on the item Vec's initial allocation; see `BulkBuffer::new`.
const MAX_PREALLOC_ITEMS: usize = 1024;

struct Inner {
    items: Vec<BulkItem>,
}

/// One bulk item: an `index` item is `[action, document]`, a `delete`
/// item is `[action]` only. Keeping items grouped (rather than a flat
/// line list) is what lets a failed flush settle exactly the failed
/// items when deletes and indexes are mixed.
struct BulkItem {
    lines: Vec<String>,
    /// `Some` for ack-safe (confirmed) pushes: resolved only when
    /// Elasticsearch has answered for this item, so the caller must not
    /// ack its source message before then. `None` for buffered pushes
    /// (bulk export), whose caller flushes explicitly and owns retries.
    waiter: Option<tokio::sync::oneshot::Sender<std::result::Result<(), String>>>,
}

impl BulkBuffer {
    pub fn new(client: reqwest::Client, es_url: String, max_items: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                // `max_items` is operator-controlled (`--es-batch-size`);
                // it is a flush threshold, not an allocation request.
                // Preallocating it verbatim lets a typo abort the process
                // on a multi-gigabyte allocation before any document
                // arrives, so cap the hint — the Vec still grows to the
                // threshold as items actually enqueue.
                items: Vec::with_capacity(max_items.min(MAX_PREALLOC_ITEMS)),
            }),
            flush_lock: Mutex::new(()),
            client,
            es_url,
            max_items,
        })
    }

    /// Buffered push: returns once the document is in the in-memory
    /// buffer, NOT once Elasticsearch has it. Only for callers that
    /// flush explicitly and can rerun on failure (bulk export); a
    /// caller that acks a source message on `Ok` would lose buffered
    /// documents on crash. Ack-driven callers use `push_confirmed`.
    pub async fn push(self: &Arc<Self>, index: &str, id: Option<&str>, doc: &Value) -> Result<()> {
        let action = bulk_action_line("index", index, id);
        let doc_str = serde_json::to_string(doc)?;
        self.enqueue(vec![action, doc_str]).await
    }

    /// Ack-safe push: returns `Ok` only after Elasticsearch confirms
    /// this document in a `_bulk` response, and `Err` when it does not
    /// (transport failure, HTTP error, or per-item rejection), leaving
    /// redelivery to the caller instead of requeueing in memory. This
    /// closes the ack-before-flush loss window: previously `push`
    /// returned on buffer insertion and the source was acked up to one
    /// flush interval before the document reached Elasticsearch.
    /// Concurrent confirmed pushes still batch: items enqueued while a
    /// flush is in flight go out together in the next one.
    pub async fn push_confirmed(
        self: &Arc<Self>,
        index: &str,
        id: Option<&str>,
        doc: &Value,
    ) -> Result<()> {
        let action = bulk_action_line("index", index, id);
        let doc_str = serde_json::to_string(doc)?;
        self.enqueue_confirmed(vec![action, doc_str]).await
    }

    /// Ack-safe push of an already-serialized document. The replicate
    /// path produces compact event JSON itself; parsing it into a
    /// `Value` tree only to re-serialize it here would allocate the
    /// whole document again per event. The caller guarantees valid
    /// JSON; a newline would break NDJSON framing, so it is rejected
    /// instead of corrupting the bulk body.
    pub async fn push_confirmed_raw(
        self: &Arc<Self>,
        index: &str,
        id: Option<&str>,
        doc_json: &str,
    ) -> Result<()> {
        anyhow::ensure!(
            !doc_json.contains('\n'),
            "raw ES document must be single-line JSON"
        );
        let action = bulk_action_line("index", index, id);
        self.enqueue_confirmed(vec![action, doc_json.to_string()])
            .await
    }

    /// Buffer a delete of document `id` from `index`. Deleting a document
    /// that does not exist is not an error (see `failed_items`), so
    /// redelivered deletes are harmless.
    /// Ack-safe delete; see `push_confirmed`.
    pub async fn push_delete_confirmed(self: &Arc<Self>, index: &str, id: &str) -> Result<()> {
        let action = bulk_action_line("delete", index, Some(id));
        self.enqueue_confirmed(vec![action]).await
    }

    async fn enqueue_confirmed(self: &Arc<Self>, lines: Vec<String>) -> Result<()> {
        let rx = self.queue_confirmed(lines).await;
        // Drive the flush ourselves; if a concurrent flush already took
        // the item, this flushes the next batch or nothing, and the
        // waiter still carries this item's own outcome.
        let _ = self.flush().await;
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => anyhow::bail!(e),
            Err(_) => anyhow::bail!("ES bulk flush dropped the item without a result"),
        }
    }

    async fn queue_confirmed(
        &self,
        lines: Vec<String>,
    ) -> tokio::sync::oneshot::Receiver<std::result::Result<(), String>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut inner = self.inner.lock().await;
        inner.items.push(BulkItem {
            lines,
            waiter: Some(tx),
        });
        rx
    }

    async fn enqueue(self: &Arc<Self>, item: Vec<String>) -> Result<()> {
        let full = {
            let mut inner = self.inner.lock().await;
            inner.items.push(BulkItem {
                lines: item,
                waiter: None,
            });
            inner.items.len() >= self.max_items
        };
        if full {
            self.flush_inner().await?;
        }
        Ok(())
    }

    pub async fn flush(self: &Arc<Self>) -> Result<()> {
        self.flush_inner().await
    }

    async fn flush_inner(&self) -> Result<()> {
        let _flush_guard = self.flush_lock.lock().await;
        let items = {
            let mut inner = self.inner.lock().await;
            if inner.items.is_empty() {
                return Ok(());
            }
            std::mem::take(&mut inner.items)
        };
        let item_count = items.len();
        let body = items
            .iter()
            .flat_map(|item| item.lines.iter())
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";

        let url = format!("{}/_bulk", self.es_url);
        let result = self
            .client
            .post(&url)
            .header("Content-Type", "application/x-ndjson")
            .body(body)
            .send()
            .await;

        let response = match result {
            Ok(r) => r,
            Err(e) => {
                // Buffered items requeue at the front so the next flush
                // retries them; confirmed items report the failure to
                // their waiter so the caller nacks/redelivers instead of
                // the document living only in this process's memory.
                let msg = format!(
                    "ES _bulk POST failed to {}: {e}",
                    crate::utils::db::redact_url(&url)
                );
                self.settle_failed(items, &msg).await;
                return Err(e).with_context(|| {
                    format!(
                        "ES _bulk POST failed to {}; {item_count} item(s) not confirmed",
                        crate::utils::db::redact_url(&url)
                    )
                });
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let text = crate::utils::tls::read_text_truncated(response, 64 * 1024).await;
            let msg = format!("ES _bulk failed (HTTP {status}): {text}");
            self.settle_failed(items, &msg).await;
            anyhow::bail!("{msg}; {item_count} item(s) not confirmed");
        }

        // A 200 _bulk response can still carry per-item failures
        // ("errors": true); without this check a rejected document would
        // be silently dropped while the caller acks the message as
        // delivered. Requeue only the failed items instead of dropping
        // them (a delete of a missing document is success, not failure).
        // Cap scales with the batch: a real _bulk response is a few
        // hundred bytes per item, so 16 KiB/item is generous headroom
        // for error reasons while still bounding a broken/hostile ES.
        // Oversize settles everything as failed (redelivery is safe:
        // _id is stable) rather than guessing per-item outcomes.
        let cap = (item_count.saturating_mul(16 * 1024)).clamp(1024 * 1024, 256 * 1024 * 1024);
        let text = match crate::utils::tls::read_body_capped(response, cap).await {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(e) => {
                let msg = format!("ES _bulk response unreadable: {e}");
                self.settle_failed(items, &msg).await;
                anyhow::bail!("{msg}; {item_count} item(s) not confirmed");
            }
        };
        // Typed parse first: a real _bulk response is mostly per-item
        // bookkeeping (_shards, _version, ...) that a Value tree would
        // allocate in full only to read status/error. Any shape the
        // typed form rejects falls back to the Value walk below, so
        // malformed-response semantics are exactly what they were.
        let (has_errors, failed) = match parse_bulk_response(&text) {
            BulkParse::Typed { errors, failed } => (errors, failed),
            BulkParse::Fallback => {
                let Ok(parsed) = serde_json::from_str::<Value>(&text) else {
                    settle_ok(items);
                    return Ok(()); // unparseable body: HTTP status already checked
                };
                (
                    parsed.get("errors").and_then(Value::as_bool) == Some(true),
                    failed_items(&parsed),
                )
            }
        };
        if !has_errors {
            settle_ok(items);
            return Ok(());
        }
        let Some(failed) = failed else {
            // errors:true but no item list to identify the failures:
            // settle everything as failed rather than guess which
            // items landed (redelivery/upsert makes retry safe).
            let msg = "ES _bulk reported errors without an item list";
            self.settle_failed(items, msg).await;
            anyhow::bail!("{msg}; {item_count} item(s) not confirmed");
        };
        if failed.is_empty() {
            // Every item succeeded (delete-of-missing-doc 404s included).
            settle_ok(items);
            return Ok(());
        }
        let reasons: Vec<String> = failed.iter().map(|(_, reason)| reason.clone()).collect();
        let reason_by_idx: std::collections::HashMap<usize, String> = failed.into_iter().collect();
        let mut failed_items = Vec::new();
        for (idx, item) in items.into_iter().enumerate() {
            match reason_by_idx.get(&idx) {
                Some(reason) => failed_items.push((item, reason.clone())),
                None => settle_ok(vec![item]),
            }
        }
        let n = failed_items.len();
        for (item, reason) in failed_items {
            self.settle_failed(vec![item], &format!("ES _bulk item failed: {reason}"))
                .await;
        }
        anyhow::bail!(
            "ES _bulk item failures ({n} of {item_count} not confirmed): {}",
            reasons.join("; ")
        )
    }

    /// Settle failed items: confirmed waiters get the error (their
    /// caller redelivers), buffered items requeue at the front for the
    /// next flush. Note: a long ES outage grows the buffered backlog;
    /// confirmed pushes instead backpressure their caller, which is
    /// the point of the ack-safe path.
    async fn settle_failed(&self, items: Vec<BulkItem>, msg: &str) {
        let mut requeue = Vec::new();
        for item in items {
            match item.waiter {
                Some(tx) => {
                    let _ = tx.send(Err(msg.to_string()));
                }
                None => requeue.push(item),
            }
        }
        if !requeue.is_empty() {
            let mut inner = self.inner.lock().await;
            requeue.append(&mut inner.items);
            inner.items = requeue;
        }
    }
}

fn settle_ok(items: Vec<BulkItem>) {
    for item in items {
        if let Some(tx) = item.waiter {
            let _ = tx.send(Ok(()));
        }
    }
}

/// One `_bulk` action line, JSON-escaped (ids may contain quotes etc.).
/// Built by escaping the two strings directly instead of allocating a
/// Value tree per event; `op` is an internal constant ("index"/"delete").
fn bulk_action_line(op: &str, index: &str, id: Option<&str>) -> String {
    let index = serde_json::to_string(index).expect("string escaping cannot fail");
    match id {
        Some(id) => {
            let id = serde_json::to_string(id).expect("string escaping cannot fail");
            format!(r#"{{"{op}":{{"_index":{index},"_id":{id}}}}}"#)
        }
        None => format!(r#"{{"{op}":{{"_index":{index}}}}}"#),
    }
}

/// Typed `_bulk` response: only the fields failure detection reads.
/// Everything else ES returns per item is skipped by the deserializer
/// without allocation, unlike a `Value` tree of the whole response.
#[derive(Deserialize)]
struct BulkResponse {
    #[serde(default)]
    errors: Option<bool>,
    #[serde(default)]
    items: Option<Vec<BulkItemEntry>>,
}

/// One response item: a single-key object `{"index": {...}}`. Pairs are
/// kept in wire order so the first entry wins exactly as in the Value
/// walk; a non-object item is `None` (skipped, index preserved).
struct BulkItemEntry(Option<(String, BulkItemResult)>);

impl<'de> Deserialize<'de> for BulkItemEntry {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = BulkItemEntry;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a bulk item object")
            }
            fn visit_map<A>(self, mut map: A) -> std::result::Result<BulkItemEntry, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut first = None;
                while let Some((op, result)) = map.next_entry::<String, BulkItemResult>()? {
                    if first.is_none() {
                        first = Some((op, result));
                    }
                }
                Ok(BulkItemEntry(first))
            }
            // Non-object items carry no result to judge; the Value walk
            // skipped them the same way. Any other shape that reaches
            // here (seq, string, number, ...) is consumed by serde_json
            // only via deserialize_any, so reject it and let the caller
            // fall back to the Value walk for exact semantics.
        }
        deserializer.deserialize_map(Visitor)
    }
}

#[derive(Deserialize)]
struct BulkItemResult {
    #[serde(default)]
    status: Option<u64>,
    #[serde(default)]
    error: Option<BulkItemError>,
}

#[derive(Deserialize)]
struct BulkItemError {
    #[serde(default)]
    reason: Option<String>,
}

enum BulkParse {
    Typed {
        errors: bool,
        failed: Option<Vec<(usize, String)>>,
    },
    /// Shape the typed form does not accept; caller re-reads as Value.
    Fallback,
}

fn parse_bulk_response(text: &str) -> BulkParse {
    let Ok(resp) = serde_json::from_str::<BulkResponse>(text) else {
        return BulkParse::Fallback;
    };
    let failed = resp.items.map(|items| {
        let mut failed = Vec::new();
        for (idx, BulkItemEntry(entry)) in items.into_iter().enumerate() {
            let Some((op, result)) = entry else { continue };
            let status = result.status.unwrap_or(0);
            if op == "delete" && status == 404 {
                continue;
            }
            if result.error.is_none() && status < 300 {
                continue;
            }
            let reason = result
                .error
                .and_then(|e| e.reason)
                .unwrap_or_else(|| "unknown error".to_string());
            failed.push((idx, format!("{op} -> HTTP {status}: {reason}")));
        }
        failed
    });
    BulkParse::Typed {
        errors: resp.errors == Some(true),
        failed,
    }
}

/// Failed items of a `_bulk` response as `(index, reason)` pairs, or
/// `None` when the response carries no item list to identify them by.
///
/// An item failed when it carries an `error` object or an HTTP status
/// of 300 or above — except a delete of a missing document (404 /
/// `not_found`), which is success: deletes must be idempotent under
/// redelivery.
fn failed_items(response: &Value) -> Option<Vec<(usize, String)>> {
    let items = response.get("items").and_then(Value::as_array)?;
    let mut failed = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        let Some((op, result)) = item.as_object().and_then(|o| o.iter().next()) else {
            continue;
        };
        let status = result.get("status").and_then(Value::as_u64).unwrap_or(0);
        if op == "delete" && status == 404 {
            continue;
        }
        let has_error = result.get("error").is_some_and(|e| !e.is_null());
        if !has_error && status < 300 {
            continue;
        }
        let reason = result
            .pointer("/error/reason")
            .and_then(Value::as_str)
            .unwrap_or("unknown error");
        failed.push((idx, format!("{op} -> HTTP {status}: {reason}")));
    }
    Some(failed)
}

/// Background flush task. Runs every `interval_secs` and drains the buffer.
/// Sends `true` via `shutdown_signal` (a `watch::Sender`) to trigger a final flush.
/// When the sender is dropped (struct goes out of scope), the receiver gets `RecvError::Closed`
/// and the task flushes one last time before exiting.
pub fn spawn_bulk_flusher(
    buffer: Arc<BulkBuffer>,
    interval_secs: u64,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
        loop {
            let closed = tokio::select! {
                biased;
                result = shutdown.changed() => result.is_err(),
                _ = ticker.tick() => false,
            };

            if closed || *shutdown.borrow() {
                if let Err(e) = buffer.flush().await {
                    warn!(error = %e, "BulkBuffer final flush failed");
                }
                break;
            }

            if let Err(e) = buffer.flush().await {
                warn!(error = %e, "BulkBuffer periodic flush failed");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn action_line_escapes_id() {
        let line = bulk_action_line("index", "materials", Some(r#"a"b"#));
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["index"]["_id"], r#"a"b"#);
        assert_eq!(v["index"]["_index"], "materials");
    }

    #[test]
    fn delete_action_line() {
        let line = bulk_action_line("delete", "materials", Some("M001"));
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["delete"]["_id"], "M001");
    }

    #[test]
    fn failed_items_are_identified() {
        let resp = json!({
            "errors": true,
            "items": [
                {"index": {"_id": "1", "status": 201}},
                {"index": {"_id": "2", "status": 400, "error": {"type": "mapper_parsing_exception", "reason": "bad field"}}},
                {"index": {"_id": "3", "status": 201}}
            ]
        });
        let failed = failed_items(&resp).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].0, 1);
        assert!(failed[0].1.contains("bad field"), "{}", failed[0].1);
        assert!(failed_items(&json!({"errors": false, "items": []}))
            .unwrap()
            .is_empty());
        // No item list: caller must requeue everything, not guess.
        assert!(failed_items(&json!({"errors": true})).is_none());
    }

    #[test]
    fn delete_missing_doc_is_not_a_failure() {
        let resp = json!({
            "errors": true,
            "items": [
                {"delete": {"status": 404, "result": "not_found"}},
                {"delete": {"status": 200, "result": "deleted"}},
                {"index": {"status": 429}}
            ]
        });
        // Delete 404 is success; a status-only failure (no error object,
        // e.g. 429) still counts and must be requeued.
        let failed = failed_items(&resp).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].0, 2);
    }

    #[test]
    fn typed_bulk_response_matches_value_walk() {
        // Realistic ES shape: extra per-item bookkeeping the typed
        // parse must skip, delete-of-missing 404, status-only failure.
        let text = r#"{"took":3,"errors":true,"items":[
            {"index":{"_index":"idx","_id":"1","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"status":201}},
            {"index":{"_index":"idx","_id":"2","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad field","caused_by":{"type":"x","reason":"y"}}}},
            {"delete":{"_index":"idx","_id":"3","result":"not_found","status":404}},
            {"index":{"_index":"idx","_id":"4","status":429}},
            {}
        ]}"#;
        let BulkParse::Typed { errors, failed } = parse_bulk_response(text) else {
            panic!("realistic response must take the typed path");
        };
        assert!(errors);
        let failed = failed.unwrap();
        let value_failed = failed_items(&serde_json::from_str::<Value>(text).unwrap()).unwrap();
        assert_eq!(failed, value_failed);
        assert_eq!(failed.len(), 2);
        // No errors / no items shapes.
        let BulkParse::Typed { errors, failed } =
            parse_bulk_response(r#"{"errors":false,"items":[]}"#)
        else {
            panic!("typed");
        };
        assert!(!errors && failed.unwrap().is_empty());
        let BulkParse::Typed { errors, failed } = parse_bulk_response(r#"{"errors":true}"#) else {
            panic!("typed");
        };
        assert!(errors && failed.is_none());
    }

    #[test]
    fn odd_bulk_response_shapes_fall_back_to_value_walk() {
        // Each of these is judged by the old Value walk, whose
        // semantics must not change: non-bool errors, non-array items,
        // string status, non-object error/item, duplicate fields.
        for text in [
            r#"{"errors":"yes","items":[]}"#,
            r#"{"errors":true,"items":{}}"#,
            r#"{"errors":true,"items":[{"index":{"status":"400"}}]}"#,
            r#"{"errors":true,"items":[{"index":{"status":400,"error":"boom"}}]}"#,
            r#"{"errors":true,"items":[42]}"#,
            r#"{"errors":true,"errors":false,"items":[]}"#,
            r#"{"errors":true,"items":[{"index":{"status":400,"status":201}}]}"#,
            "not json",
            "[1,2]",
        ] {
            assert!(
                matches!(parse_bulk_response(text), BulkParse::Fallback),
                "{text} must fall back"
            );
        }
    }

    #[tokio::test]
    async fn huge_max_items_does_not_preallocate() {
        // Regression: `--es-batch-size` flowed straight into
        // `Vec::with_capacity`, so an absurd value aborted the process
        // allocating instead of merely raising the flush threshold.
        let buffer = BulkBuffer::new(
            reqwest::Client::new(),
            "http://127.0.0.1:1".to_string(),
            usize::MAX,
        );
        assert_eq!(buffer.max_items, usize::MAX);
        assert!(buffer.inner.lock().await.items.capacity() <= MAX_PREALLOC_ITEMS);
    }

    #[tokio::test]
    async fn failed_flush_requeues_documents() {
        // Nothing listens on this port: the POST fails at transport level.
        let buffer = BulkBuffer::new(
            reqwest::Client::new(),
            "http://127.0.0.1:1".to_string(),
            100,
        );
        buffer
            .push("idx", Some("1"), &json!({"a": 1}))
            .await
            .unwrap();
        buffer
            .enqueue(vec![bulk_action_line("delete", "idx", Some("2"))])
            .await
            .unwrap();
        assert!(buffer.flush().await.is_err());
        // Both items are back in the buffer, not lost: the index item
        // keeps its document line, the delete item is action-only.
        let inner = buffer.inner.lock().await;
        assert_eq!(inner.items.len(), 2);
        assert_eq!(inner.items[0].lines.len(), 2);
        assert_eq!(inner.items[1].lines.len(), 1);
    }

    /// Minimal mock Elasticsearch: accepts one `_bulk` POST, optionally
    /// delays, replies with `body`. Returns the base URL.
    async fn mock_es(body: &'static str, delay_ms: u64) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            // Read headers, then the Content-Length body.
            let mut need = None;
            loop {
                let n = sock.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if need.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..pos]).to_lowercase();
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        need = Some(pos + 4 + len);
                    }
                }
                if need.is_some_and(|need| buf.len() >= need) {
                    break;
                }
            }
            if delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn confirmed_push_waits_for_es_answer() {
        // Regression: ack-before-flush loss window. The confirmed push
        // must not resolve while Elasticsearch has not answered yet.
        let url = mock_es(
            r#"{"errors":false,"items":[{"index":{"status":201}}]}"#,
            400,
        )
        .await;
        let buffer = BulkBuffer::new(reqwest::Client::new(), url, 500);
        let doc = json!({"a": 1});
        let push = buffer.push_confirmed("idx", Some("1"), &doc);
        tokio::pin!(push);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut push)
                .await
                .is_err(),
            "confirmed push resolved before ES answered"
        );
        push.await.unwrap();
        assert!(buffer.inner.lock().await.items.is_empty());
    }

    #[tokio::test]
    async fn oversize_bulk_response_settles_failed_not_ok() {
        // A broken/hostile ES streaming an unbounded 200 body must not
        // OOM the process or be guessed as success: the item settles
        // as failed so the caller redelivers (stable _id).
        let body: &'static str = Box::leak("x".repeat(2 * 1024 * 1024).into_boxed_str());
        let url = mock_es(body, 0).await;
        let buffer = BulkBuffer::new(reqwest::Client::new(), url, 500);
        let err = buffer
            .push_confirmed("idx", Some("1"), &json!({"a": 1}))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("cap"), "{err:#}");
        assert!(buffer.inner.lock().await.items.is_empty());
    }

    #[tokio::test]
    async fn confirmed_push_failure_is_reported_not_requeued() {
        // Nothing listens: the caller must learn of the failure (and
        // nack/redeliver); the item must not sit in memory as if the
        // ack had been safe.
        let buffer = BulkBuffer::new(
            reqwest::Client::new(),
            "http://127.0.0.1:1".to_string(),
            500,
        );
        assert!(buffer
            .push_confirmed("idx", Some("1"), &json!({"a": 1}))
            .await
            .is_err());
        assert!(buffer.inner.lock().await.items.is_empty());
    }

    #[tokio::test]
    async fn confirmed_per_item_failure_settles_only_failed_waiter() {
        let url = mock_es(
            r#"{"errors":true,"items":[{"index":{"status":201}},{"index":{"status":400,"error":{"reason":"bad field"}}}]}"#,
            0,
        )
        .await;
        let buffer = BulkBuffer::new(reqwest::Client::new(), url, 500);
        let rx_ok = buffer
            .queue_confirmed(vec![
                bulk_action_line("index", "idx", Some("1")),
                "{}".into(),
            ])
            .await;
        let rx_bad = buffer
            .queue_confirmed(vec![
                bulk_action_line("index", "idx", Some("2")),
                "{}".into(),
            ])
            .await;
        assert!(buffer.flush().await.is_err());
        assert!(rx_ok.await.unwrap().is_ok());
        let err = rx_bad.await.unwrap().unwrap_err();
        assert!(err.contains("bad field"), "{err}");
        assert!(buffer.inner.lock().await.items.is_empty());
    }
    #[tokio::test]
    async fn confirmed_raw_push_waits_for_es_answer() {
        let url = mock_es(r#"{"errors":false,"items":[{"index":{"status":201}}]}"#, 0).await;
        let buffer = BulkBuffer::new(reqwest::Client::new(), url, 500);
        buffer
            .push_confirmed_raw("idx", Some("1"), r#"{"a":1}"#)
            .await
            .unwrap();
        assert!(buffer.inner.lock().await.items.is_empty());
    }

    #[tokio::test]
    async fn confirmed_raw_push_rejects_newline_framing() {
        let buffer = BulkBuffer::new(
            reqwest::Client::new(),
            "http://127.0.0.1:1".to_string(),
            500,
        );
        let err = buffer
            .push_confirmed_raw("idx", Some("1"), "{\n\"a\":1}")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("single-line"), "{err}");
        assert!(buffer.inner.lock().await.items.is_empty());
    }

    /// Cost the raw path removes: Value-tree parse + re-serialize of a
    /// workload-sized event vs copying the already-serialized string.
    /// Ignored; run with `cargo test --release es_raw -- --ignored --nocapture`.
    #[test]
    #[ignore = "perf measurement, run manually in release"]
    fn es_raw_vs_value_roundtrip_perf() {
        let event = r#"{"op":"insert","lsn":"0/1A2B3C","event_id":"0/1A2B3C#0","schema":"public","table":"orders","new":{"id":42,"customer":"alice","amount":"19.99","status":"paid","note":"hello world","created_at":"2026-12-25T10:00:00Z"}}"#;
        let n = 200_000;
        let start = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..n {
            let v: Value = serde_json::from_str(std::hint::black_box(event)).unwrap();
            sink += serde_json::to_string(&v).unwrap().len();
        }
        let value_ns = start.elapsed().as_nanos() / n;
        let start = std::time::Instant::now();
        for _ in 0..n {
            sink += std::hint::black_box(event.to_string()).len();
        }
        let raw_ns = start.elapsed().as_nanos() / n;
        println!("value roundtrip {value_ns}ns/event, raw copy {raw_ns}ns/event (sink {sink})");
    }

    /// Cost the typed parse removes: Value tree of a 500-item _bulk
    /// response vs typed fields only. Ignored; run with
    /// `cargo test --release bulk_response -- --ignored --nocapture`.
    #[test]
    #[ignore = "perf measurement, run manually in release"]
    fn bulk_response_typed_vs_value_perf() {
        let item = r#"{"index":{"_index":"orders","_id":"42","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":7,"_primary_term":1,"status":201}}"#;
        let text = format!(
            r#"{{"took":12,"errors":false,"items":[{}]}}"#,
            vec![item; 500].join(",")
        );
        let n = 2_000;
        let start = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..n {
            let v: Value = serde_json::from_str(std::hint::black_box(&text)).unwrap();
            sink += failed_items(&v).unwrap().len();
        }
        let value_ns = start.elapsed().as_nanos() / n;
        let start = std::time::Instant::now();
        for _ in 0..n {
            match parse_bulk_response(std::hint::black_box(&text)) {
                BulkParse::Typed { failed, .. } => sink += failed.unwrap().len(),
                BulkParse::Fallback => panic!("typed path expected"),
            }
        }
        let typed_ns = start.elapsed().as_nanos() / n;
        println!(
            "500-item bulk response: value {value_ns}ns/batch, typed {typed_ns}ns/batch (sink {sink})"
        );
    }
}
