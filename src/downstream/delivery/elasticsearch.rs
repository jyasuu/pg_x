use anyhow::Result;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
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
        let client = crate::utils::tls::http_client(Duration::from_secs(30))?;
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

    /// Same `_id` derivation as [`Self::doc_id`], from already-serialized
    /// JSON: scan the top-level object capturing only the `id_field`
    /// value and skipping everything else with `IgnoredAny`, instead of
    /// building a `Value` tree for the whole document just to read one
    /// field. Semantics match `doc_id` on the parsed value (string or
    /// number id, last duplicate key wins, non-object or missing /
    /// non-scalar field falls back to `msg_id`); invalid JSON is an
    /// error, as the full parse was. With no `id_field` the document is
    /// not parsed at all.
    pub fn doc_id_from_json(
        id_field: Option<&str>,
        doc_json: &str,
        msg_id: Option<&str>,
    ) -> Result<Option<String>> {
        let Some(id_field) = id_field else {
            return Ok(msg_id.map(|s| s.to_string()));
        };
        let mut de = serde_json::Deserializer::from_str(doc_json);
        let explicit = IdFieldSeed(id_field).deserialize(&mut de)?;
        de.end()?;
        Ok(explicit.or_else(|| msg_id.map(|s| s.to_string())))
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

    /// Ack-safe push of an already-serialized document; see
    /// `BulkBuffer::push_confirmed_raw`. For callers that produced
    /// compact JSON themselves and already know the `_id`.
    pub async fn push_raw(&self, index: &str, doc_id: Option<&str>, doc_json: &str) -> Result<()> {
        self.bulk_buffer
            .push_confirmed_raw(index, doc_id, doc_json)
            .await
    }

    /// Delete document `doc_id` from `index`, ack-safe like `push`
    /// (idempotent: deleting a missing document is not an error).
    pub async fn delete(&self, index: &str, doc_id: &str) -> Result<()> {
        self.bulk_buffer.push_delete_confirmed(index, doc_id).await
    }
}

/// Deserialize seed that extracts one top-level field's string/number
/// value from a JSON document, skipping all other values.
struct IdFieldSeed<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for IdFieldSeed<'_> {
    type Value = Option<String>;

    fn deserialize<D>(self, deserializer: D) -> std::result::Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct IdFieldVisitor<'a>(&'a str);

        impl<'de> Visitor<'de> for IdFieldVisitor<'_> {
            type Value = Option<String>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON document")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                // Last duplicate key wins, matching Value's map.
                let mut found: Option<Option<String>> = None;
                while let Some(key) = map.next_key::<std::borrow::Cow<'_, str>>()? {
                    if key == self.0 {
                        found = Some(map.next_value_seed(IdValueSeed)?);
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(found.flatten())
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(None)
            }

            fn visit_str<E: serde::de::Error>(
                self,
                _v: &str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_bool<E: serde::de::Error>(
                self,
                _v: bool,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_i64<E: serde::de::Error>(
                self,
                _v: i64,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_u64<E: serde::de::Error>(
                self,
                _v: u64,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_f64<E: serde::de::Error>(
                self,
                _v: f64,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }
        }

        deserializer.deserialize_any(IdFieldVisitor(self.0))
    }
}

/// The `id_field` value itself: string/number become the id (numbers
/// formatted as `serde_json::Number` formats them, as `doc_id` did),
/// anything else is present-but-unusable.
struct IdValueSeed;

impl<'de> DeserializeSeed<'de> for IdValueSeed {
    type Value = Option<String>;

    fn deserialize<D>(self, deserializer: D) -> std::result::Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct IdValueVisitor;

        impl<'de> Visitor<'de> for IdValueVisitor {
            type Value = Option<String>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an id value")
            }

            fn visit_str<E: serde::de::Error>(
                self,
                v: &str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }

            fn visit_string<E: serde::de::Error>(
                self,
                v: String,
            ) -> std::result::Result<Self::Value, E> {
                Ok(Some(v))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
                Ok(serde_json::Number::from_f64(v).map(|n| n.to_string()))
            }

            fn visit_bool<E: serde::de::Error>(
                self,
                _v: bool,
            ) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(None)
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(None)
            }
        }

        deserializer.deserialize_any(IdValueVisitor)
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

    #[test]
    fn doc_id_from_json_matches_value_doc_id() {
        // Every shape doc_id handles, checked against the Value path
        // it replaces: string/number ids (incl. float formatting),
        // missing/non-scalar fields, nested same-name keys, duplicate
        // keys (last wins), escaped keys, non-object documents.
        let cases = [
            r#"{"id":"abc","x":1}"#,
            r#"{"id":42}"#,
            r#"{"id":1e2}"#,
            r#"{"id":1.50}"#,
            r#"{"id":-0}"#,
            r#"{"id":18446744073709551615}"#,
            r#"{"x":1}"#,
            r#"{"id":true}"#,
            r#"{"id":null}"#,
            r#"{"id":{"id":"nested"}}"#,
            r#"{"id":[1,2]}"#,
            r#"{"new":{"id":"nested"},"id":"top"}"#,
            r#"{"id":"first","id":"last"}"#,
            r#"{"id":"first","id":true}"#,
            r#"{"i\u0064":"escaped-key"}"#,
            r#"{"id":"a\"b\n"}"#,
            r#"[1,2,3]"#,
            r#""just a string""#,
            "42",
            "null",
        ];
        for doc_json in cases {
            let doc: serde_json::Value = serde_json::from_str(doc_json).unwrap();
            for msg_id in [Some("m1"), None] {
                assert_eq!(
                    Elasticsearch::doc_id_from_json(Some("id"), doc_json, msg_id).unwrap(),
                    Elasticsearch::doc_id(Some("id"), &doc, msg_id),
                    "doc {doc_json} msg_id {msg_id:?}"
                );
            }
        }
    }

    #[test]
    fn doc_id_from_json_rejects_invalid_json() {
        assert!(Elasticsearch::doc_id_from_json(Some("id"), "{not json", Some("m1")).is_err());
        assert!(Elasticsearch::doc_id_from_json(Some("id"), r#"{"id":1} trailing"#, None).is_err());
        // No id_field: no parse, msg_id straight through.
        assert_eq!(
            Elasticsearch::doc_id_from_json(None, "{not json", Some("m1")).unwrap(),
            Some("m1".to_string())
        );
    }

    /// Cost the scan removes vs the old id_field path (value-tree
    /// parse, doc_id, re-serialize). Ignored; run manually in release.
    #[test]
    #[ignore = "perf measurement, run manually in release"]
    fn doc_id_from_json_perf() {
        let event = r#"{"op":"insert","lsn":"0/1A2B3C","event_id":"0/1A2B3C#0","schema":"public","table":"orders","new":{"id":42,"customer":"alice","amount":"19.99","status":"paid","note":"hello world","created_at":"2026-12-25T10:00:00Z"}}"#;
        let n = 200_000;
        let start = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..n {
            let v: serde_json::Value = serde_json::from_str(std::hint::black_box(event)).unwrap();
            sink += Elasticsearch::doc_id(Some("event_id"), &v, None)
                .unwrap()
                .len();
            sink += serde_json::to_string(&v).unwrap().len();
        }
        let value_ns = start.elapsed().as_nanos() / n;
        let start = std::time::Instant::now();
        for _ in 0..n {
            sink += Elasticsearch::doc_id_from_json(
                Some("event_id"),
                std::hint::black_box(event),
                None,
            )
            .unwrap()
            .unwrap()
            .len();
        }
        let scan_ns = start.elapsed().as_nanos() / n;
        println!("value parse+id+serialize {value_ns}ns/event, field scan {scan_ns}ns/event (sink {sink})");
    }
}
