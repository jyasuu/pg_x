use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::BTreeMap;

// ─────────────────────────────────────────────────────────────────────────────
// Column value — three distinct states from pgoutput
// ─────────────────────────────────────────────────────────────────────────────

/// A column value as received from the pgoutput logical replication stream.
///
/// PostgreSQL's tuple format distinguishes three states that `Option<String>`
/// cannot represent unambiguously:
///
/// | pgoutput tag | Meaning                                    | Serialises as       |
/// |--------------|--------------------------------------------|---------------------|
/// | `'t'`        | Text value (even if the text is "NULL")    | `"some text"`       |
/// | `'n'`        | SQL NULL                                   | `null`              |
/// | `'u'`        | Unchanged / not sent (TOAST or non-key)    | `{"$unchanged": true}` |
///
/// The `'u'` case is an unchanged TOAST value in an UPDATE new tuple.
/// Key-only old tuples (REPLICA IDENTITY DEFAULT/INDEX) mark non-key columns
/// with the NULL tag on the wire; the decoder rewrites those to `Unchanged`
/// so "not sent" is never confused with a real NULL (see decoder.rs).
///
/// Run `ALTER TABLE t REPLICA IDENTITY FULL` to receive all column values.
#[derive(Debug, Clone, PartialEq)]
pub enum ColVal {
    /// A text-encoded SQL value (may be any non-null SQL type).
    Text(String),
    /// SQL NULL.
    Null,
    /// Column not sent by the server (unchanged TOAST or non-replica-identity column).
    Unchanged,
}

impl<'de> Deserialize<'de> for ColVal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct ColValVisitor;
        impl<'de> Visitor<'de> for ColValVisitor {
            type Value = ColVal;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON string, null, or {\"$unchanged\": true}")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<ColVal, E> {
                Ok(ColVal::Text(v.to_string()))
            }
            fn visit_none<E: de::Error>(self) -> Result<ColVal, E> {
                Ok(ColVal::Null)
            }
            fn visit_unit<E: de::Error>(self) -> Result<ColVal, E> {
                Ok(ColVal::Null)
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<ColVal, M::Error> {
                let mut key: Option<String> = None;
                while let Some(k) = map.next_key::<String>()? {
                    if k == "$unchanged" {
                        let _: bool = map.next_value()?;
                        return Ok(ColVal::Unchanged);
                    }
                    key = Some(k);
                }
                // Unknown key — ignore or error
                Err(de::Error::custom(format!(
                    "expected {{\"$unchanged\": true}}, got key {:?}",
                    key.unwrap_or_default()
                )))
            }
        }
        d.deserialize_any(ColValVisitor)
    }
}

#[allow(dead_code)]
impl ColVal {
    /// Returns `true` if the column was not sent by the server.
    pub fn is_unchanged(&self) -> bool {
        matches!(self, ColVal::Unchanged)
    }

    /// Returns the text value if present.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            ColVal::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

impl Serialize for ColVal {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            ColVal::Text(v) => s.serialize_str(v),
            ColVal::Null => s.serialize_none(),
            // Use a structured marker so consumers can tell "not sent" from NULL
            // without needing to know a magic string.
            ColVal::Unchanged => {
                let mut map = s.serialize_map(Some(1))?;
                map.serialize_entry("$unchanged", &true)?;
                map.end()
            }
        }
    }
}

/// BTreeMap, not HashMap: event JSON must serialize deterministically
/// (stable column order) so redelivered/snapshot events are byte-identical
/// and downstream diffing/dedupe on the payload works. A HashMap made the
/// same event serialize with different key order across runs.
pub type Row = BTreeMap<String, ColVal>;

/// Qualified `schema.table` name used for filtering, file names, and tables.
pub fn qualified_name(schema: &str, table: &str) -> String {
    format!("{schema}.{table}")
}

// ─────────────────────────────────────────────────────────────────────────────
// Schema identity & evolution
// ─────────────────────────────────────────────────────────────────────────────

/// Content hash identifying one exact table schema: schema name, table name,
/// and every column's name, replica-identity key flag, type OID, and type
/// modifier, in column order. Rendered as 16 lowercase hex digits.
///
/// The hash changes iff the schema changes; reverting DDL restores the
/// previous hash. It is stamped on every DML event (`schema_version`) so
/// consumers can detect schema drift without enabling relation events.
/// FNV-1a is used because the value only needs to be stable and
/// change-sensitive, not collision-resistant against adversaries.
pub fn schema_version(schema: &str, table: &str, columns: &[ColumnDef]) -> String {
    fn mix(hash: &mut u64, bytes: &[u8]) {
        for &b in bytes {
            *hash ^= b as u64;
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        // Field separator so ("ab","c") and ("a","bc") hash differently.
        *hash ^= 0xff;
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    mix(&mut hash, schema.as_bytes());
    mix(&mut hash, table.as_bytes());
    for col in columns {
        mix(&mut hash, col.name.as_bytes());
        mix(&mut hash, &[col.is_key as u8]);
        mix(&mut hash, &col.type_id.to_be_bytes());
        mix(&mut hash, &col.type_modifier.to_be_bytes());
    }
    format!("{hash:016x}")
}

/// One detected difference between two consecutive `Relation` messages for
/// the same table. Carried on the `relation` event (`changes`).
///
/// pgoutput carries no column identity across DDL, so a column rename is
/// reported as `column_removed` + `column_added`; there is no way to tell it
/// apart from a drop plus an add of a same-typed column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum SchemaChange {
    ColumnAdded {
        column: String,
        type_id: u32,
    },
    ColumnRemoved {
        column: String,
        type_id: u32,
    },
    ColumnTypeChanged {
        column: String,
        old_type_id: u32,
        new_type_id: u32,
        old_type_modifier: i32,
        new_type_modifier: i32,
    },
    ColumnKeyChanged {
        column: String,
        old_is_key: bool,
        new_is_key: bool,
    },
    RelationRenamed {
        old_schema: String,
        old_table: String,
        new_schema: String,
        new_table: String,
    },
}

/// Diff two versions of a relation's schema. Columns are matched by name;
/// pure reordering produces no entries (row objects are keyed by name), but
/// still changes `schema_version`.
pub fn diff_schema(
    old_schema: &str,
    old_table: &str,
    old_columns: &[ColumnDef],
    new_schema: &str,
    new_table: &str,
    new_columns: &[ColumnDef],
) -> Vec<SchemaChange> {
    let mut changes = Vec::new();
    if old_schema != new_schema || old_table != new_table {
        changes.push(SchemaChange::RelationRenamed {
            old_schema: old_schema.to_string(),
            old_table: old_table.to_string(),
            new_schema: new_schema.to_string(),
            new_table: new_table.to_string(),
        });
    }
    for old in old_columns {
        match new_columns.iter().find(|c| c.name == old.name) {
            None => changes.push(SchemaChange::ColumnRemoved {
                column: old.name.clone(),
                type_id: old.type_id,
            }),
            Some(new) => {
                if new.type_id != old.type_id || new.type_modifier != old.type_modifier {
                    changes.push(SchemaChange::ColumnTypeChanged {
                        column: old.name.clone(),
                        old_type_id: old.type_id,
                        new_type_id: new.type_id,
                        old_type_modifier: old.type_modifier,
                        new_type_modifier: new.type_modifier,
                    });
                }
                if new.is_key != old.is_key {
                    changes.push(SchemaChange::ColumnKeyChanged {
                        column: old.name.clone(),
                        old_is_key: old.is_key,
                        new_is_key: new.is_key,
                    });
                }
            }
        }
    }
    for new in new_columns {
        if !old_columns.iter().any(|c| c.name == new.name) {
            changes.push(SchemaChange::ColumnAdded {
                column: new.name.clone(),
                type_id: new.type_id,
            });
        }
    }
    changes
}

// ─────────────────────────────────────────────────────────────────────────────
// WAL event enum
// ─────────────────────────────────────────────────────────────────────────────

/// How a masked column value is anonymized. `Null`/`Unchanged` values are
/// never masked (there is no value to hide, and NULL-ness is not PII).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaskStrategy {
    /// Deterministic SHA-256 hex of the value: equal inputs stay equal, so
    /// downstream joins/group-bys on the column keep working.
    Hash,
    /// Replace with a fixed `***`.
    Redact,
}

impl MaskStrategy {
    fn apply(&self, value: &str) -> String {
        match self {
            MaskStrategy::Hash => {
                use sha2::{Digest, Sha256};
                hex::encode(Sha256::digest(value.as_bytes()))
            }
            MaskStrategy::Redact => "***".to_string(),
        }
    }
}

/// A decoded WAL event from the pgoutput logical replication protocol.
///
/// Compatibility contract (see `docs/compatibility.md`): fields added after
/// the first release (`event_id`, `schema_version`, `snapshot`, `changes`)
/// are `#[serde(default)]`, so event JSON written by older versions still
/// parses; unknown fields are ignored (no `deny_unknown_fields`), so JSON
/// written by a newer version still parses here during a rolling upgrade or
/// DLQ replay with an older binary. New fields must keep both properties.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WalEvent {
    /// Marks the start of a transaction.
    Begin {
        lsn: String,
        commit_time: i64,
        xid: u32,
    },

    /// Marks the successful commit of a transaction.
    Commit {
        lsn: String,
        end_lsn: String,
        commit_time: i64,
    },

    /// Describes a relation (table) — emitted before the first DML on that table.
    Relation {
        rel_id: u32,
        schema: String,
        table: String,
        columns: Vec<ColumnDef>,
        /// Content hash of this exact schema (see `schema_version`).
        #[serde(default)]
        schema_version: String,
        /// Differences from the previous Relation for this table in this
        /// session; empty for the first Relation seen.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        changes: Vec<SchemaChange>,
    },

    /// A row was inserted.
    Insert {
        /// Stable idempotency key for this change (see [`derive_event_id`]).
        /// Assigned by the replicate session from the WAL position; `None`
        /// for events constructed without one (tests, deserialized old JSON).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
        rel_id: u32,
        schema: String,
        table: String,
        /// Schema hash of the relation this row was decoded against.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema_version: Option<String>,
        /// `true` for rows from the initial snapshot copy (`--snapshot`),
        /// absent for streamed WAL inserts.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        snapshot: bool,
        /// New row — all columns are always `Text` or `Null` for inserts.
        new: Row,
    },

    /// A row was updated.
    Update {
        /// Stable idempotency key; see `Insert::event_id`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
        rel_id: u32,
        schema: String,
        table: String,
        /// Schema hash of the relation this row was decoded against.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema_version: Option<String>,
        /// Old row values.
        ///
        /// - `None` — server sent no old tuple (update did not touch replica-identity cols)
        /// - `Some(row)` — old values; non-key columns may be `Unchanged` under DEFAULT identity
        ///
        /// To always receive full old rows: `ALTER TABLE t REPLICA IDENTITY FULL`
        old: Option<Row>,
        /// New (post-update) row — all columns present.
        new: Row,
    },

    /// A row was deleted.
    Delete {
        /// Stable idempotency key; see `Insert::event_id`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
        rel_id: u32,
        schema: String,
        table: String,
        /// Schema hash of the relation this row was decoded against.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema_version: Option<String>,
        /// Old row at time of deletion.
        ///
        /// Under `REPLICA IDENTITY DEFAULT` only key columns are `Text`/`Null`;
        /// all other columns will be `Unchanged`. A table with no replica
        /// identity at all (no PK) sends no old tuple: `old` is then an
        /// empty map (`"old":{}`) and the deleted row cannot be identified.
        ///
        /// To always receive full old rows: `ALTER TABLE t REPLICA IDENTITY FULL`
        old: Row,
    },

    /// One or more tables were truncated.
    Truncate {
        /// Stable idempotency key; see `Insert::event_id`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
        rel_ids: Vec<u32>,
        tables: Vec<String>,
        cascade: bool,
        restart_seqs: bool,
    },

    /// A server keepalive — handled internally, not normally forwarded.
    Keepalive {
        wal_end: String,
        reply_requested: bool,
    },
}

/// Derive the stable idempotency key (`event_id`) for a WAL change.
///
/// `lsn` is the WAL position of the change record (the XLogData
/// `wal_start`), *not* the server's current WAL end (`wal_end`), which
/// changes between deliveries. `seq` disambiguates multiple row changes
/// carried by one WAL record (e.g. a multi-row INSERT / COPY): it is the
/// 0-based index of the change among consecutive changes sharing the same
/// `lsn`, in stream order. Logical decoding replays an unconfirmed
/// transaction whole and in order, so a redelivered change derives the
/// same `event_id`, while distinct changes derive distinct ids.
///
/// Scope: ids are unique per source database timeline. A consumer merging
/// streams from several databases (or across a timeline promotion) must
/// namespace them itself.
pub fn derive_event_id(lsn: &str, seq: u64) -> String {
    format!("{lsn}#{seq}")
}

/// Derive the stable idempotency key (`event_id`) for one snapshot-copy row.
///
/// A snapshot copy has no WAL position of its own, and a failed copy is
/// retried from a *new* slot/consistent point, so the id must not depend on
/// either. It is `snapshot:<schema>.<table>:<key>:<content-hash>` where
/// `<key>` is the JSON-encoded primary-key column/value pairs (in column
/// order) and the FNV-1a content hash covers every delivered column's name
/// and value (NULL distinguished from the text `"NULL"`). Re-sending the
/// same row unchanged — the retry case — re-derives the same id, so a
/// consumer deduping on `event_id` drops the duplicate; if the row changed
/// between attempts the hash differs and the newer copy is not dropped as
/// a duplicate of the stale one.
///
/// Tables whose delivered columns include no primary-key column have no
/// row identity to key on; those fall back to
/// `snapshot:<schema>.<table>#<seq>:<content-hash>`, where `seq` is the
/// row's 0-based index within its table's copy. The copy query has no
/// `ORDER BY`, so that fallback is best-effort: it dedupes a retry only if
/// the retry reads the rows in the same order.
pub fn derive_snapshot_event_id(
    schema: &str,
    table: &str,
    columns: &[ColumnDef],
    row: &Row,
    seq: u64,
) -> String {
    fn mix(hash: &mut u64, bytes: &[u8]) {
        for &b in bytes {
            *hash ^= b as u64;
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        // Field separator so ("ab","c") and ("a","bc") hash differently.
        *hash ^= 0xff;
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut key: Vec<(&str, Option<&str>)> = Vec::new();
    for col in columns {
        mix(&mut hash, col.name.as_bytes());
        match row.get(&col.name) {
            Some(ColVal::Text(v)) => {
                mix(&mut hash, b"t");
                mix(&mut hash, v.as_bytes());
                if col.is_key {
                    key.push((&col.name, Some(v.as_str())));
                }
            }
            Some(ColVal::Null) | None => {
                mix(&mut hash, b"n");
                if col.is_key {
                    key.push((&col.name, None));
                }
            }
            Some(ColVal::Unchanged) => {
                mix(&mut hash, b"u");
                if col.is_key {
                    key.push((&col.name, None));
                }
            }
        }
    }
    if key.is_empty() {
        format!("snapshot:{schema}.{table}#{seq}:{hash:016x}")
    } else {
        // JSON encoding keeps key values containing separators unambiguous.
        let key_json = serde_json::to_string(&key).unwrap_or_default();
        format!("snapshot:{schema}.{table}:{key_json}:{hash:016x}")
    }
}

/// Column metadata from a Relation message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    /// Whether this column is part of the replica identity.
    pub is_key: bool,
    /// PostgreSQL type OID.
    pub type_id: u32,
    /// Type modifier (atttypmod).
    pub type_modifier: i32,
}

#[allow(dead_code)]
impl WalEvent {
    pub fn op_label(&self) -> &'static str {
        match self {
            WalEvent::Begin { .. } => "BEGIN",
            WalEvent::Commit { .. } => "COMMIT",
            WalEvent::Relation { .. } => "RELATION",
            WalEvent::Insert { .. } => "INSERT",
            WalEvent::Update { .. } => "UPDATE",
            WalEvent::Delete { .. } => "DELETE",
            WalEvent::Truncate { .. } => "TRUNCATE",
            WalEvent::Keepalive { .. } => "KEEPALIVE",
        }
    }

    pub fn table_name(&self) -> Option<(&str, &str)> {
        match self {
            WalEvent::Insert { schema, table, .. }
            | WalEvent::Update { schema, table, .. }
            | WalEvent::Delete { schema, table, .. } => Some((schema, table)),
            _ => None,
        }
    }

    /// The stable idempotency key, when one was assigned (DML / TRUNCATE).
    pub fn event_id(&self) -> Option<&str> {
        match self {
            WalEvent::Insert { event_id, .. }
            | WalEvent::Update { event_id, .. }
            | WalEvent::Delete { event_id, .. }
            | WalEvent::Truncate { event_id, .. } => event_id.as_deref(),
            _ => None,
        }
    }

    /// Assign the idempotency key (DML / TRUNCATE only; other variants
    /// already carry their LSN, and this is a no-op for them).
    pub fn set_event_id(&mut self, id: String) {
        match self {
            WalEvent::Insert { event_id, .. }
            | WalEvent::Update { event_id, .. }
            | WalEvent::Delete { event_id, .. }
            | WalEvent::Truncate { event_id, .. } => *event_id = Some(id),
            _ => {}
        }
    }

    pub fn to_json(&self) -> String {
        match serde_json::to_string(self) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize WAL event to JSON");
                "{}".to_string()
            }
        }
    }

    /// Apply column transforms (mask, drop, rename) in-place, in that order:
    /// masks see original column names and values, drops then remove columns
    /// outright, renames last. Renames first remove all old keys, then insert
    /// under new names, so `a→b, b→a` correctly swaps values without data loss.
    pub fn apply_transforms(
        &mut self,
        drop_cols: &[String],
        renames: &[(String, String)],
        masks: &[(String, MaskStrategy)],
    ) {
        let mut rows = match self {
            WalEvent::Insert { new, .. } => vec![new],
            WalEvent::Update { old, new, .. } => {
                let mut v = vec![new];
                if let Some(ref mut o) = old {
                    v.push(o);
                }
                v
            }
            WalEvent::Delete { old, .. } => vec![old],
            _ => return,
        };
        for row in &mut rows {
            for (col, strategy) in masks {
                if let Some(ColVal::Text(v)) = row.get_mut(col) {
                    *v = strategy.apply(v);
                }
            }
            for col in drop_cols {
                row.remove(col);
            }
            // Two-phase rename: first remove all old keys, then insert new ones.
            // This prevents data loss when keys collide (e.g. a→b, b→a).
            let mut pending: Vec<(String, ColVal)> = Vec::new();
            for (old_name, new_name) in renames {
                if let Some(val) = row.remove(old_name) {
                    pending.push((new_name.clone(), val));
                }
            }
            for (new_key, val) in pending {
                row.insert(new_key, val);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── ColVal ───────────────────────────────────────────────────────────────

    #[test]
    fn colval_is_unchanged() {
        assert!(ColVal::Unchanged.is_unchanged());
        assert!(!ColVal::Text("x".into()).is_unchanged());
        assert!(!ColVal::Null.is_unchanged());
    }

    #[test]
    fn colval_as_str() {
        assert_eq!(ColVal::Text("hello".into()).as_str(), Some("hello"));
        assert_eq!(ColVal::Null.as_str(), None);
        assert_eq!(ColVal::Unchanged.as_str(), None);
    }

    #[test]
    fn colval_serialize_text() {
        let v = serde_json::to_value(ColVal::Text("foo".into())).unwrap();
        assert_eq!(v, serde_json::json!("foo"));
    }

    #[test]
    fn colval_serialize_null() {
        let v = serde_json::to_value(&ColVal::Null).unwrap();
        assert_eq!(v, serde_json::Value::Null);
    }

    #[test]
    fn colval_serialize_unchanged() {
        let v = serde_json::to_value(&ColVal::Unchanged).unwrap();
        assert_eq!(v, serde_json::json!({"$unchanged": true}));
    }

    // ── WalEvent ─────────────────────────────────────────────────────────────

    #[test]
    fn op_label_all_variants() {
        assert_eq!(
            WalEvent::Begin {
                lsn: "0/0".into(),
                commit_time: 0,
                xid: 0
            }
            .op_label(),
            "BEGIN"
        );
        assert_eq!(
            WalEvent::Commit {
                lsn: "0/0".into(),
                end_lsn: "0/0".into(),
                commit_time: 0
            }
            .op_label(),
            "COMMIT"
        );
        assert_eq!(
            WalEvent::Relation {
                rel_id: 0,
                schema: "s".into(),
                table: "t".into(),
                columns: vec![],
                schema_version: String::new(),
                changes: vec![]
            }
            .op_label(),
            "RELATION"
        );
        assert_eq!(
            WalEvent::Insert {
                event_id: None,
                rel_id: 0,
                schema: "s".into(),
                table: "t".into(),
                schema_version: None,
                snapshot: false,
                new: Row::new()
            }
            .op_label(),
            "INSERT"
        );
        assert_eq!(
            WalEvent::Update {
                event_id: None,
                rel_id: 0,
                schema: "s".into(),
                table: "t".into(),
                schema_version: None,
                old: None,
                new: Row::new()
            }
            .op_label(),
            "UPDATE"
        );
        assert_eq!(
            WalEvent::Delete {
                event_id: None,
                rel_id: 0,
                schema: "s".into(),
                table: "t".into(),
                schema_version: None,
                old: Row::new()
            }
            .op_label(),
            "DELETE"
        );
        assert_eq!(
            WalEvent::Truncate {
                event_id: None,
                rel_ids: vec![],
                tables: vec![],
                cascade: false,
                restart_seqs: false
            }
            .op_label(),
            "TRUNCATE"
        );
        assert_eq!(
            WalEvent::Keepalive {
                wal_end: "0/0".into(),
                reply_requested: false
            }
            .op_label(),
            "KEEPALIVE"
        );
    }

    #[test]
    fn table_name_insert_update_delete() {
        let insert = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            snapshot: false,
            new: Row::new(),
        };
        assert_eq!(insert.table_name(), Some(("public", "users")));

        let update = WalEvent::Update {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            old: None,
            new: Row::new(),
        };
        assert_eq!(update.table_name(), Some(("public", "users")));

        let delete = WalEvent::Delete {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            old: Row::new(),
        };
        assert_eq!(delete.table_name(), Some(("public", "users")));
    }

    #[test]
    fn table_name_other_variants() {
        assert_eq!(
            WalEvent::Begin {
                lsn: "0/0".into(),
                commit_time: 0,
                xid: 0
            }
            .table_name(),
            None
        );
        assert_eq!(
            WalEvent::Commit {
                lsn: "0/0".into(),
                end_lsn: "0/0".into(),
                commit_time: 0
            }
            .table_name(),
            None
        );
    }

    #[test]
    fn to_json_insert() {
        let event = WalEvent::Insert {
            event_id: None,
            rel_id: 42,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("name".into(), ColVal::Text("Alice".into()));
                r
            },
        };
        let json = event.to_json();
        assert!(json.contains("insert"), "JSON: {json}");
        assert!(json.contains("Alice"), "JSON: {json}");
        assert!(json.contains("public"), "JSON: {json}");
        assert!(json.contains("users"), "JSON: {json}");
    }

    #[test]
    fn apply_transforms_drop() {
        let mut event = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("1".into()));
                r.insert("b".into(), ColVal::Text("2".into()));
                r
            },
        };
        event.apply_transforms(&["b".to_string()], &[], &[]);
        let new = match &event {
            WalEvent::Insert { new, .. } => new,
            _ => panic!("expected Insert"),
        };
        assert!(new.contains_key("a"));
        assert!(!new.contains_key("b"));
    }

    #[test]
    fn apply_transforms_rename_simple() {
        let mut event = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("1".into()));
                r
            },
        };
        event.apply_transforms(&[], &[("a".to_string(), "b".to_string())], &[]);
        let new = match &event {
            WalEvent::Insert { new, .. } => new,
            _ => panic!("expected Insert"),
        };
        assert!(!new.contains_key("a"));
        assert_eq!(new.get("b").and_then(|c| c.as_str()), Some("1"));
    }

    #[test]
    fn apply_transforms_swap_rename() {
        let mut event = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("x".into()));
                r.insert("b".into(), ColVal::Text("y".into()));
                r
            },
        };
        // a→b, b→a should swap without data loss
        event.apply_transforms(
            &[],
            &[
                ("a".to_string(), "b".to_string()),
                ("b".to_string(), "a".to_string()),
            ],
            &[],
        );
        let new = match &event {
            WalEvent::Insert { new, .. } => new,
            _ => panic!("expected Insert"),
        };
        assert_eq!(new.get("a").and_then(|c| c.as_str()), Some("y"));
        assert_eq!(new.get("b").and_then(|c| c.as_str()), Some("x"));
    }

    #[test]
    fn apply_transforms_update_both_rows() {
        let mut event = WalEvent::Update {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: None,
            old: Some({
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("old".into()));
                r
            }),
            new: {
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("new".into()));
                r
            },
        };
        event.apply_transforms(&[], &[("a".to_string(), "b".to_string())], &[]);
        match &event {
            WalEvent::Update { old, new, .. } => {
                let old = old.as_ref().unwrap();
                assert_eq!(old.get("b").and_then(|c| c.as_str()), Some("old"));
                assert_eq!(new.get("b").and_then(|c| c.as_str()), Some("new"));
            }
            _ => panic!("expected Update"),
        }
    }

    #[test]
    fn apply_transforms_delete() {
        let mut event = WalEvent::Delete {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: None,
            old: {
                let mut r = Row::new();
                r.insert("a".into(), ColVal::Text("val".into()));
                r
            },
        };
        event.apply_transforms(&["a".to_string()], &[], &[]);
        let old = match &event {
            WalEvent::Delete { old, .. } => old,
            _ => panic!("expected Delete"),
        };
        assert!(old.is_empty());
    }

    // ── event_id ─────────────────────────────────────────────────────────────

    #[test]
    fn derive_event_id_is_stable_and_unique() {
        assert_eq!(
            derive_event_id("0/1A2B3C", 0),
            derive_event_id("0/1A2B3C", 0)
        );
        assert_ne!(
            derive_event_id("0/1A2B3C", 0),
            derive_event_id("0/1A2B3C", 1)
        );
        assert_ne!(
            derive_event_id("0/1A2B3C", 0),
            derive_event_id("0/1A2B40", 0)
        );
    }

    #[test]
    fn derive_snapshot_event_id_dedupes_resend_but_not_changed_row() {
        let cols = vec![
            ColumnDef {
                name: "id".into(),
                is_key: true,
                type_id: 23,
                type_modifier: -1,
            },
            ColumnDef {
                name: "v".into(),
                is_key: false,
                type_id: 25,
                type_modifier: -1,
            },
        ];
        let row = |id: &str, v: ColVal| {
            let mut r = Row::new();
            r.insert("id".into(), ColVal::Text(id.into()));
            r.insert("v".into(), v);
            r
        };
        let a = row("1", ColVal::Text("x".into()));
        // Same row re-sent (retry from a new slot): same id, any seq.
        assert_eq!(
            derive_snapshot_event_id("public", "t", &cols, &a, 0),
            derive_snapshot_event_id("public", "t", &cols, &a, 7)
        );
        assert!(derive_snapshot_event_id("public", "t", &cols, &a, 0)
            .starts_with(r#"snapshot:public.t:[["id","1"]]:"#));
        // Different key, or same key with changed content: different id.
        assert_ne!(
            derive_snapshot_event_id("public", "t", &cols, &a, 0),
            derive_snapshot_event_id("public", "t", &cols, &row("2", ColVal::Text("x".into())), 0)
        );
        assert_ne!(
            derive_snapshot_event_id("public", "t", &cols, &a, 0),
            derive_snapshot_event_id("public", "t", &cols, &row("1", ColVal::Null), 0)
        );
        // NULL is not the text "NULL".
        assert_ne!(
            derive_snapshot_event_id("public", "t", &cols, &row("1", ColVal::Null), 0),
            derive_snapshot_event_id(
                "public",
                "t",
                &cols,
                &row("1", ColVal::Text("NULL".into())),
                0
            )
        );
        // No key column delivered: seq distinguishes identical rows.
        let no_key = vec![ColumnDef {
            name: "v".into(),
            is_key: false,
            type_id: 25,
            type_modifier: -1,
        }];
        let mut r = Row::new();
        r.insert("v".into(), ColVal::Text("x".into()));
        assert_ne!(
            derive_snapshot_event_id("public", "t", &no_key, &r, 0),
            derive_snapshot_event_id("public", "t", &no_key, &r, 1)
        );
        assert!(derive_snapshot_event_id("public", "t", &no_key, &r, 0)
            .starts_with("snapshot:public.t#0:"));
    }

    #[test]
    fn event_id_serializes_and_old_json_still_parses() {
        let mut event = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "orders".into(),
            schema_version: None,
            snapshot: false,
            new: Row::new(),
        };
        // Unassigned: omitted from JSON (pre-event_id wire format).
        assert!(!event.to_json().contains("event_id"));
        assert_eq!(event.event_id(), None);

        event.set_event_id(derive_event_id("0/1A2B3C", 0));
        let json = event.to_json();
        assert!(json.contains(r#""event_id":"0/1A2B3C#0""#), "{json}");
        let back: WalEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(back.event_id(), Some("0/1A2B3C#0"));

        // JSON produced before event_id existed still deserializes.
        let old = r#"{"op":"insert","rel_id":1,"schema":"public","table":"orders","new":{}}"#;
        let parsed: WalEvent = serde_json::from_str(old).unwrap();
        assert_eq!(parsed.event_id(), None);
    }

    #[test]
    fn apply_transforms_noop_on_begin() {
        let mut event = WalEvent::Begin {
            lsn: "0/0".into(),
            commit_time: 0,
            xid: 1,
        };
        // Should not panic
        event.apply_transforms(&["a".to_string()], &[], &[]);
    }

    #[test]
    fn apply_transforms_mask_hash_redact_and_null() {
        let mk = |email: &str| WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("email".into(), ColVal::Text(email.into()));
                r.insert("ssn".into(), ColVal::Text("123-45".into()));
                r.insert("note".into(), ColVal::Null);
                r
            },
        };
        let masks = vec![
            ("email".to_string(), MaskStrategy::Hash),
            ("ssn".to_string(), MaskStrategy::Redact),
            ("note".to_string(), MaskStrategy::Hash),
        ];
        let mut e1 = mk("a@example.com");
        e1.apply_transforms(&[], &[], &masks);
        let mut e2 = mk("a@example.com");
        e2.apply_transforms(&[], &[], &masks);
        let mut e3 = mk("b@example.com");
        e3.apply_transforms(&[], &[], &masks);
        let get = |e: &WalEvent, c: &str| match e {
            WalEvent::Insert { new, .. } => new.get(c).cloned(),
            _ => panic!("expected Insert"),
        };
        // hash: deterministic, 64-hex, input-dependent, not the plaintext
        assert_eq!(get(&e1, "email"), get(&e2, "email"));
        assert_ne!(get(&e1, "email"), get(&e3, "email"));
        match get(&e1, "email") {
            Some(ColVal::Text(v)) => {
                assert_eq!(v.len(), 64);
                assert!(v.chars().all(|c| c.is_ascii_hexdigit()));
            }
            other => panic!("expected hashed text, got {other:?}"),
        }
        assert_eq!(get(&e1, "ssn"), Some(ColVal::Text("***".into())));
        assert_eq!(get(&e1, "note"), Some(ColVal::Null), "NULL stays NULL");
    }

    #[test]
    fn apply_transforms_mask_then_rename_uses_original_name() {
        let mut event = WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "users".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                r.insert("email".into(), ColVal::Text("a@example.com".into()));
                r
            },
        };
        event.apply_transforms(
            &[],
            &[("email".to_string(), "email_hash".to_string())],
            &[("email".to_string(), MaskStrategy::Hash)],
        );
        match &event {
            WalEvent::Insert { new, .. } => {
                assert!(new.get("email").is_none());
                match new.get("email_hash") {
                    Some(ColVal::Text(v)) => assert_eq!(v.len(), 64),
                    other => panic!("expected hashed email_hash, got {other:?}"),
                }
            }
            _ => panic!("expected Insert"),
        }
    }
    // ── Schema version / diff ────────────────────────────────────────────

    fn col(name: &str, is_key: bool, type_id: u32) -> ColumnDef {
        ColumnDef {
            name: name.into(),
            is_key,
            type_id,
            type_modifier: -1,
        }
    }

    #[test]
    fn schema_version_stable_and_change_sensitive() {
        let cols = vec![col("id", true, 23), col("name", false, 25)];
        let v = schema_version("public", "users", &cols);
        assert_eq!(v.len(), 16);
        assert_eq!(v, schema_version("public", "users", &cols));
        // Any change flips it: type, key flag, name, table, order.
        assert_ne!(
            v,
            schema_version(
                "public",
                "users",
                &[col("id", true, 20), col("name", false, 25)]
            )
        );
        assert_ne!(
            v,
            schema_version(
                "public",
                "users",
                &[col("id", false, 23), col("name", false, 25)]
            )
        );
        assert_ne!(
            v,
            schema_version(
                "public",
                "users",
                &[col("id", true, 23), col("full_name", false, 25)]
            )
        );
        assert_ne!(v, schema_version("public", "people", &cols));
        assert_ne!(
            v,
            schema_version(
                "public",
                "users",
                &[col("name", false, 25), col("id", true, 23)]
            )
        );
        // Reverting restores the original hash.
        assert_eq!(v, schema_version("public", "users", &cols));
    }

    #[test]
    fn diff_schema_reports_each_change_kind() {
        let old = vec![
            col("id", true, 23),
            col("name", false, 25),
            col("gone", false, 25),
        ];
        let new = vec![
            col("id", false, 20),
            col("name", false, 25),
            col("email", false, 25),
        ];
        let changes = diff_schema("public", "users", &old, "public", "users", &new);
        assert!(changes.contains(&SchemaChange::ColumnTypeChanged {
            column: "id".into(),
            old_type_id: 23,
            new_type_id: 20,
            old_type_modifier: -1,
            new_type_modifier: -1,
        }));
        assert!(changes.contains(&SchemaChange::ColumnKeyChanged {
            column: "id".into(),
            old_is_key: true,
            new_is_key: false,
        }));
        assert!(changes.contains(&SchemaChange::ColumnRemoved {
            column: "gone".into(),
            type_id: 25
        }));
        assert!(changes.contains(&SchemaChange::ColumnAdded {
            column: "email".into(),
            type_id: 25
        }));
        assert_eq!(changes.len(), 4);
        // Identical schemas diff to nothing.
        assert!(diff_schema("public", "users", &old, "public", "users", &old).is_empty());
    }

    #[test]
    fn snapshot_insert_serializes_marker_streamed_does_not() {
        let mk = |snapshot: bool| WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "t".into(),
            schema_version: Some("abc".into()),
            snapshot,
            new: Row::new(),
        };
        let snap = serde_json::to_value(mk(true)).unwrap();
        assert_eq!(snap["snapshot"], serde_json::json!(true));
        assert_eq!(snap["schema_version"], serde_json::json!("abc"));
        let streamed = serde_json::to_value(mk(false)).unwrap();
        assert!(streamed.get("snapshot").is_none());
        // Old payloads without the new fields still deserialize.
        let old: WalEvent = serde_json::from_str(
            r#"{"op":"insert","rel_id":1,"schema":"public","table":"t","new":{"id":"1"}}"#,
        )
        .unwrap();
        assert!(matches!(
            old,
            WalEvent::Insert {
                snapshot: false,
                schema_version: None,
                ..
            }
        ));
    }
    // ── Upgrade compatibility: golden fixtures ───────────────────────────
    // These literals are frozen shapes from older releases. If a change
    // breaks parsing them, it breaks DLQ replay / downstream consumers
    // across an upgrade — fix the change, not the fixture.

    #[test]
    fn legacy_event_json_without_newer_fields_parses() {
        // Pre-event_id / pre-schema_version / pre-snapshot shapes.
        let cases = [
            r#"{"op":"begin","lsn":"0/16B3748","commit_time":123,"xid":42}"#,
            r#"{"op":"commit","lsn":"0/16B3748","end_lsn":"0/16B37A0","commit_time":124}"#,
            r#"{"op":"relation","rel_id":16384,"schema":"public","table":"users","columns":[{"name":"id","is_key":true,"type_id":23,"type_modifier":-1}]}"#,
            r#"{"op":"insert","rel_id":16384,"schema":"public","table":"users","new":{"id":"1","name":"ada"}}"#,
            r#"{"op":"update","rel_id":16384,"schema":"public","table":"users","old":null,"new":{"id":"1","name":"ada2"}}"#,
            r#"{"op":"delete","rel_id":16384,"schema":"public","table":"users","old":{"id":"1"}}"#,
            r#"{"op":"truncate","rel_ids":[16384],"tables":["public.users"],"cascade":false,"restart_seqs":false}"#,
        ];
        for json in cases {
            let ev: WalEvent = serde_json::from_str(json)
                .unwrap_or_else(|e| panic!("legacy fixture must parse: {json}: {e}"));
            assert!(ev.event_id().is_none(), "legacy event has no id: {json}");
        }
    }

    #[test]
    fn future_event_json_with_unknown_fields_parses() {
        // A newer writer may add fields; an older reader must ignore them
        // rather than fail the whole event (rolling upgrade / DLQ replay).
        let json = r#"{"op":"insert","event_id":"0/1#0","rel_id":1,"schema":"public","table":"t","future_field":{"nested":true},"new":{"id":"1"}}"#;
        let ev: WalEvent = serde_json::from_str(json).expect("unknown fields ignored");
        assert_eq!(ev.event_id(), Some("0/1#0"));
    }

    #[test]
    fn documented_json_snippets_match_event_schema() {
        // README/docs teach the event format via fenced ```json / ```jsonc
        // examples. Unknown fields are ignored on deserialize (rolling
        // upgrade, above), so a renamed field would keep "parsing" while
        // teaching consumers a key pgx no longer emits. Every documented
        // snippet must parse as JSON, and every event-shaped object in
        // one must deserialize as a WalEvent whose re-serialization still
        // carries every documented key.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            // Self-declared historical plans describe past shapes.
            if name.ends_with(".md")
                && name != "replication-roadmap.md"
                && name != "mcp-implementation.md"
            {
                sources.push(path);
            }
        }
        let (mut snippets, mut events, mut other) = (0, 0, 0);
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            // Fences may be indented inside a list; scan line by line.
            let mut lines = text.lines();
            while let Some(line) = lines.next() {
                let fence = line.trim();
                if fence != "```json" && fence != "```jsonc" {
                    continue;
                }
                let mut body: Vec<&str> = Vec::new();
                for inner in lines.by_ref() {
                    if inner.trim() == "```" {
                        break;
                    }
                    body.push(inner);
                }
                let snippet_owned = body.join("\n");
                let snippet = snippet_owned.as_str();
                snippets += 1;
                // jsonc examples carry // comment lines; JSONL examples
                // carry one object per line. Strip comments, then read
                // consecutive JSON values either way.
                let stripped: String = snippet
                    .lines()
                    .filter(|line| !line.trim_start().starts_with("//"))
                    .collect::<Vec<_>>()
                    .join("\n");
                let mut values = 0;
                for value in
                    serde_json::Deserializer::from_str(&stripped).into_iter::<serde_json::Value>()
                {
                    let value = value.unwrap_or_else(|e| {
                        panic!("{source:?} json snippet must parse: {e}\n{snippet}")
                    });
                    values += 1;
                    let Some(object) = value.as_object() else {
                        other += 1;
                        continue;
                    };
                    if !object.contains_key("op") {
                        other += 1;
                        continue;
                    }
                    events += 1;
                    let mut candidate = object.clone();
                    // docs/demo.md omits rel_id/schema_version for
                    // brevity and says so; inject the omitted required
                    // field so the rest of the shape is still checked.
                    candidate
                        .entry("rel_id".to_string())
                        .or_insert_with(|| serde_json::json!(0));
                    let event: WalEvent =
                        serde_json::from_value(serde_json::Value::Object(candidate))
                            .unwrap_or_else(|e| {
                                panic!("{source:?} documented event must deserialize: {e}\n{value}")
                            });
                    let round_tripped = serde_json::to_value(&event).expect("event serializes");
                    let round_tripped = round_tripped.as_object().expect("event is an object");
                    for key in object.keys() {
                        assert!(
                            round_tripped.contains_key(key),
                            "{source:?} documented event teaches key {key:?} that \
                             WalEvent no longer emits:\n{value}"
                        );
                    }
                }
                assert!(values > 0, "{source:?} json snippet is empty:\n{snippet}");
            }
        }
        assert!(
            snippets >= 5 && events >= 10 && other >= 2,
            "expected the documented json snippets, found {snippets} snippets, \
             {events} events, {other} other values"
        );
    }
}
