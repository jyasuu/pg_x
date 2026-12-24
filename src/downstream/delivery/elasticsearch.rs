use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

use crate::downstream::bulk::{spawn_bulk_flusher, BulkBuffer};

/// Elasticsearch transport handle shared by the sink seams.
///
/// Owns the HTTP client, the bulk buffer, and the periodic flush task; hides
/// buffering and `_id` derivation behind one `push` method.
pub struct Elasticsearch {
    #[allow(dead_code)]
    es_url: String,
    #[allow(dead_code)]
    client: reqwest::Client,
    bulk_buffer: Arc<BulkBuffer>,
    _flush_shutdown: tokio::sync::watch::Sender<bool>,
}

impl Elasticsearch {
    pub fn new(es_url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        let es_url = es_url.trim_end_matches('/').to_string();
        let bulk_buffer = BulkBuffer::new(client.clone(), es_url.clone(), 500);
        let (flush_tx, flush_rx) = tokio::sync::watch::channel(false);
        spawn_bulk_flusher(Arc::clone(&bulk_buffer), 5, flush_rx);

        Ok(Self {
            es_url,
            client,
            bulk_buffer,
            _flush_shutdown: flush_tx,
        })
    }

    /// Derive the ES `_id` for a document: the explicit `--id-field` string
    /// wins when present, then the message id (idempotent mode), then `None`
    /// (ES auto-generates the id).
    pub fn doc_id(id_field: Option<&str>, doc: &Value, msg_id: Option<&str>) -> Option<String> {
        let explicit = id_field.and_then(|idf| match doc {
            Value::Object(m) => m.get(idf).and_then(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            }),
            _ => None,
        });
        explicit.or_else(|| msg_id.map(|s| s.to_string()))
    }

    /// Whether a composed document signals "the source row is gone": the
    /// GraphQL executor returns an empty array when the root resolver
    /// matches no row (e.g. after a DELETE). Such a document must delete
    /// the indexed document, not be indexed itself.
    pub fn is_delete_signal(doc: &Value) -> bool {
        matches!(doc, Value::Null) || matches!(doc, Value::Array(a) if a.is_empty())
    }

    /// Index `doc` under `index`, optionally keyed by `doc_id`.
    /// Ack-safe: returns only after Elasticsearch confirms the document,
    /// so callers may ack their source message on `Ok` without a
    /// crash-loss window. Concurrent pushes still batch into one
    /// `_bulk` request while a flush is in flight.
    pub async fn push(&self, index: &str, doc_id: Option<&str>, doc: &Value) -> Result<()> {
        self.bulk_buffer.push_confirmed(index, doc_id, doc).await
    }

    /// Delete document `doc_id` from `index`, ack-safe like `push`
    /// (idempotent: deleting a missing document is not an error).
    pub async fn delete(&self, index: &str, doc_id: &str) -> Result<()> {
        self.bulk_buffer.push_delete_confirmed(index, doc_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::Elasticsearch;
    use serde_json::json;

    #[test]
    fn id_field_wins_over_msg_id() {
        let doc = json!({"id": "abc", "x": 1});
        assert_eq!(
            Elasticsearch::doc_id(Some("id"), &doc, Some("m1")),
            Some("abc".to_string())
        );
    }

    #[test]
    fn id_field_missing_falls_back_to_msg_id() {
        let doc = json!({"x": 1});
        assert_eq!(
            Elasticsearch::doc_id(Some("id"), &doc, Some("m1")),
            Some("m1".to_string())
        );
    }

    #[test]
    fn msg_id_used_when_no_id_field() {
        let doc = json!({"x": 1});
        assert_eq!(
            Elasticsearch::doc_id(None, &doc, Some("m1")),
            Some("m1".to_string())
        );
    }

    #[test]
    fn numeric_id_field_is_stringified() {
        let doc = json!({"id": 42});
        assert_eq!(
            Elasticsearch::doc_id(Some("id"), &doc, None),
            Some("42".to_string())
        );
    }

    #[test]
    fn delete_signal_is_empty_composition() {
        assert!(Elasticsearch::is_delete_signal(&json!([])));
        assert!(Elasticsearch::is_delete_signal(&json!(null)));
        assert!(!Elasticsearch::is_delete_signal(&json!({"id": "x"})));
        assert!(!Elasticsearch::is_delete_signal(&json!([{"id": "x"}])));
    }

    #[test]
    fn none_when_no_key_available() {
        let doc = json!({"x": 1});
        assert_eq!(Elasticsearch::doc_id(Some("id"), &doc, None), None);
    }
}
