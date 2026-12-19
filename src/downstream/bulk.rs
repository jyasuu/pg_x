use anyhow::{Context, Result};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::warn;

/// Buffers documents and flushes them to Elasticsearch via the `_bulk` API.
/// Threshold-based: flushes when `max_items` is reached.
pub struct BulkBuffer {
    inner: Mutex<Inner>,
    client: reqwest::Client,
    es_url: String,
    max_items: usize,
}

struct Inner {
    /// One entry per bulk item: an `index` item is `[action, document]`,
    /// a `delete` item is `[action]` only. Keeping items grouped (rather
    /// than a flat line list) is what lets a failed flush requeue exactly
    /// the failed items when deletes and indexes are mixed.
    items: Vec<Vec<String>>,
}

impl BulkBuffer {
    pub fn new(client: reqwest::Client, es_url: String, max_items: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                items: Vec::with_capacity(max_items),
            }),
            client,
            es_url,
            max_items,
        })
    }

    pub async fn push(self: &Arc<Self>, index: &str, id: Option<&str>, doc: &Value) -> Result<()> {
        let action = bulk_action_line("index", index, id);
        let doc_str = serde_json::to_string(doc)?;
        self.enqueue(vec![action, doc_str]).await
    }

    /// Buffer a delete of document `id` from `index`. Deleting a document
    /// that does not exist is not an error (see `failed_items`), so
    /// redelivered deletes are harmless.
    pub async fn push_delete(self: &Arc<Self>, index: &str, id: &str) -> Result<()> {
        let action = bulk_action_line("delete", index, Some(id));
        self.enqueue(vec![action]).await
    }

    async fn enqueue(self: &Arc<Self>, item: Vec<String>) -> Result<()> {
        let full = {
            let mut inner = self.inner.lock().await;
            inner.items.push(item);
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
            .flatten()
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
                // Previously the batch was cleared before the POST, so a
                // transport failure silently lost every buffered document
                // (callers had already been told delivery succeeded).
                // Requeue at the front so the next flush retries it.
                self.requeue(items).await;
                return Err(e).with_context(|| {
                    format!("ES _bulk POST failed to {url}; {item_count} item(s) requeued")
                });
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            self.requeue(items).await;
            anyhow::bail!("ES _bulk failed (HTTP {status}): {text}; {item_count} item(s) requeued");
        }

        // A 200 _bulk response can still carry per-item failures
        // ("errors": true); without this check a rejected document would
        // be silently dropped while the caller acks the message as
        // delivered. Requeue only the failed items instead of dropping
        // them (a delete of a missing document is success, not failure).
        let text = response.text().await.unwrap_or_default();
        let Ok(parsed) = serde_json::from_str::<Value>(&text) else {
            return Ok(()); // unparseable body: HTTP status already checked
        };
        if parsed.get("errors").and_then(Value::as_bool) != Some(true) {
            return Ok(());
        }
        let Some(failed) = failed_items(&parsed) else {
            // errors:true but no item list to identify the failures:
            // requeue everything rather than guess which items landed.
            self.requeue(items).await;
            anyhow::bail!(
                "ES _bulk reported errors without an item list; {item_count} item(s) requeued"
            );
        };
        if failed.is_empty() {
            // Every item succeeded (delete-of-missing-doc 404s included).
            return Ok(());
        }
        let reasons: Vec<String> = failed.iter().map(|(_, reason)| reason.clone()).collect();
        let failed_indices: std::collections::HashSet<usize> =
            failed.iter().map(|(idx, _)| *idx).collect();
        let (failed_items, _succeeded): (Vec<_>, Vec<_>) = items
            .into_iter()
            .enumerate()
            .partition(|(idx, _)| failed_indices.contains(idx));
        let n = failed_items.len();
        self.requeue(failed_items.into_iter().map(|(_, item)| item).collect())
            .await;
        anyhow::bail!(
            "ES _bulk item failures ({n} of {item_count} requeued): {}",
            reasons.join("; ")
        )
    }

    /// Put items back at the front of the buffer for the next flush.
    /// Note: a long ES outage grows the buffer (producers were already told
    /// their documents were accepted); that trade-off is preferable to
    /// silently losing them, and the periodic flusher keeps retrying.
    async fn requeue(&self, mut items: Vec<Vec<String>>) {
        let mut inner = self.inner.lock().await;
        items.append(&mut inner.items);
        inner.items = items;
    }
}

/// One `_bulk` action line, JSON-escaped (ids may contain quotes etc.).
fn bulk_action_line(op: &str, index: &str, id: Option<&str>) -> String {
    let mut meta = serde_json::json!({ "_index": index });
    if let Some(id) = id {
        meta["_id"] = Value::String(id.to_string());
    }
    serde_json::json!({ op: meta }).to_string()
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
        buffer.push_delete("idx", "2").await.unwrap();
        assert!(buffer.flush().await.is_err());
        // Both items are back in the buffer, not lost: the index item
        // keeps its document line, the delete item is action-only.
        let inner = buffer.inner.lock().await;
        assert_eq!(inner.items.len(), 2);
        assert_eq!(inner.items[0].len(), 2);
        assert_eq!(inner.items[1].len(), 1);
    }
}
