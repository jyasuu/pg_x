//! Decoder for the PostgreSQL `pgoutput` logical replication plugin wire format.
//!
//! pgoutput message type tags (first byte of the XLogData payload):
//!
//! | Byte | Message   |
//! |------|-----------|
//! | `R`  | Relation  |
//! | `I`  | Insert    |
//! | `U`  | Update    |
//! | `D`  | Delete    |
//! | `T`  | Truncate  |
//! | `O`  | Origin    |  (skipped)
//! | `Y`  | Type      |  (skipped)
//! | `M`  | Message   |  (skipped)
//!
//! `B` (Begin) and `C` (Commit) are not decoded here: the replication client
//! intercepts them with `parse_pgoutput_boundary` (proto.rs) and surfaces them
//! as typed `ReplicationEvent::Begin`/`ReplicationEvent::Commit`.
//!
//! ## Tuple column kinds
//!
//! Each column in a tuple is prefixed by a tag byte:
//!
//! | Tag | Meaning                                                |
//! |-----|--------------------------------------------------------|
//! |`'t'`| Text-encoded value                                     |
//! |`'n'`| SQL NULL                                               |
//! |`'u'`| Unchanged (TOAST or non-replica-identity, not sent)    |
//! |`'b'`| Binary value (proto_version ≥ 2, hex-encoded in output)|

use anyhow::{bail, Result};
use std::collections::HashMap;

use super::event::{diff_schema, qualified_name, schema_version, ColVal, ColumnDef, Row, WalEvent};

// ─────────────────────────────────────────────────────────────────────────────
// Low-level byte reader
// ─────────────────────────────────────────────────────────────────────────────

struct Buf<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Buf<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8> {
        if self.pos >= self.data.len() {
            bail!("unexpected end of buffer reading u8");
        }
        let b = self.data[self.pos];
        self.pos += 1;
        Ok(b)
    }
    fn read_u16(&mut self) -> Result<u16> {
        self.ensure(2)?;
        let v = u16::from_be_bytes([self.data[self.pos], self.data[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }
    fn read_i32(&mut self) -> Result<i32> {
        self.ensure(4)?;
        let v = i32::from_be_bytes(
            self.data[self.pos..self.pos + 4]
                .try_into()
                .expect("ensure(4) guarantees 4 bytes"),
        );
        self.pos += 4;
        Ok(v)
    }
    fn read_u32(&mut self) -> Result<u32> {
        self.ensure(4)?;
        let v = u32::from_be_bytes(
            self.data[self.pos..self.pos + 4]
                .try_into()
                .expect("ensure(4) guarantees 4 bytes"),
        );
        self.pos += 4;
        Ok(v)
    }
    fn read_cstring(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.data.len() && self.data[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.data.len() {
            bail!("unterminated cstring in replication buffer");
        }
        // client_encoding is UTF8, so names should always be valid UTF-8;
        // lossy conversion preserves information instead of silently
        // collapsing a malformed name to "".
        let s = String::from_utf8_lossy(&self.data[start..self.pos]).into_owned();
        self.pos += 1;
        Ok(s)
    }
    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        self.ensure(n)?;
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }
    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }
    fn ensure(&self, n: usize) -> Result<()> {
        // Compare against remaining instead of pos + n: a wire-supplied
        // length near usize::MAX must error, not overflow the addition.
        if n > self.remaining() {
            bail!(
                "buffer underrun: need {} bytes, have {}",
                n,
                self.remaining()
            );
        }
        Ok(())
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Relation cache  (OID → schema / table / columns)
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct RelationInfo {
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnDef>,
    /// Content hash of this exact schema (see `event::schema_version`).
    pub schema_version: String,
}

pub type RelationCache = HashMap<u32, RelationInfo>;

// ─────────────────────────────────────────────────────────────────────────────
// Public entry point
// ─────────────────────────────────────────────────────────────────────────────

/// Decode one pgoutput message from a raw XLogData payload.
///
/// `data` is the bytes in `ReplicationEvent::XLogData { data, .. }` — the
/// pgoutput payload after the 24-byte XLogData header has been stripped.
///
/// Returns:
/// - `Ok(Some(event))` — a decoded WAL event
/// - `Ok(None)`        — intentionally skipped message (Origin / Type / Message)
/// - `Err(_)`          — malformed data
pub fn decode_pgoutput(data: &[u8], rel_cache: &mut RelationCache) -> Result<Option<WalEvent>> {
    let mut buf = Buf::new(data);
    dispatch(&mut buf, rel_cache)
}

// ─────────────────────────────────────────────────────────────────────────────
// Message dispatcher
// ─────────────────────────────────────────────────────────────────────────────

fn dispatch(buf: &mut Buf<'_>, rel_cache: &mut RelationCache) -> Result<Option<WalEvent>> {
    let tag = buf.read_u8()?;
    match tag {
        // Begin/Commit never reach the decoder: the client intercepts them via
        // parse_pgoutput_boundary before forwarding the payload here.
        b'R' => decode_relation(buf, rel_cache),
        b'I' => decode_insert(buf, rel_cache),
        b'U' => decode_update(buf, rel_cache),
        b'D' => decode_delete(buf, rel_cache),
        b'T' => decode_truncate(buf, rel_cache),
        b'O' | b'Y' | b'M' => Ok(None),
        other => bail!(
            "unknown pgoutput message type: 0x{:02X} ('{}')",
            other,
            other as char
        ),
    }
}

// ── Relation ───────────────────────────────────────────────────────────────

fn decode_relation(buf: &mut Buf<'_>, rel_cache: &mut RelationCache) -> Result<Option<WalEvent>> {
    let rel_id = buf.read_u32()?;
    let schema = buf.read_cstring()?;
    let table = buf.read_cstring()?;
    let _replica_identity = buf.read_u8()?;
    let ncols = buf.read_u16()?;
    // Each column needs at least 10 bytes on the wire (flags + empty
    // cstring NUL + type id + type modifier). Reject counts the buffer
    // cannot possibly hold before allocating for them.
    if ncols as usize > buf.remaining() / 10 {
        bail!(
            "relation {rel_id} claims {ncols} columns but only {} bytes remain",
            buf.remaining()
        );
    }

    let mut columns = Vec::with_capacity(ncols as usize);
    for _ in 0..ncols {
        let flags = buf.read_u8()?;
        let is_key = (flags & 0x01) != 0;
        let name = buf.read_cstring()?;
        let type_id = buf.read_u32()?;
        let type_mod = buf.read_i32()?;
        columns.push(ColumnDef {
            name,
            is_key,
            type_id,
            type_modifier: type_mod,
        });
    }

    // Duplicate column names would silently overwrite each other in the
    // name-keyed row map; treat them as a protocol/schema error instead.
    for (i, col) in columns.iter().enumerate() {
        if columns[..i].iter().any(|c| c.name == col.name) {
            bail!(
                "relation {rel_id} ({schema}.{table}) has duplicate column '{}'",
                col.name
            );
        }
    }

    let version = schema_version(&schema, &table, &columns);
    let changes = match rel_cache.get(&rel_id) {
        Some(prev) if prev.schema_version != version => diff_schema(
            &prev.schema,
            &prev.table,
            &prev.columns,
            &schema,
            &table,
            &columns,
        ),
        _ => Vec::new(),
    };
    if !changes.is_empty() {
        tracing::info!(
            rel_id,
            schema = %schema,
            table = %table,
            schema_version = %version,
            changes = ?changes,
            "Schema change detected"
        );
    }

    rel_cache.insert(
        rel_id,
        RelationInfo {
            schema: schema.clone(),
            table: table.clone(),
            columns: columns.clone(),
            schema_version: version.clone(),
        },
    );

    Ok(Some(WalEvent::Relation {
        rel_id,
        schema,
        table,
        columns,
        schema_version: version,
        changes,
    }))
}

// ── Tuple decoding (shared by Insert / Update / Delete) ───────────────────

fn decode_tuple(buf: &mut Buf<'_>, columns: &[ColumnDef]) -> Result<Row> {
    let ncols = buf.read_u16()? as usize;
    // pgoutput tuples always carry one entry per relation column (unsent
    // values arrive as the 'u' unchanged marker). A count mismatch means
    // the relation cache and the stream disagree; forwarding would either
    // drop values or invent placeholder column names, so fail instead and
    // let the caller redeliver rather than acknowledge a corrupted row.
    if ncols != columns.len() {
        bail!(
            "tuple column count {ncols} does not match relation column count {}",
            columns.len()
        );
    }
    let mut row = HashMap::with_capacity(ncols);

    for col_def in columns {
        let col = col_def.name.clone();
        let val = match buf.read_u8()? {
            b'n' => ColVal::Null,
            b'u' => ColVal::Unchanged,
            b't' => {
                let len = buf.read_u32()? as usize;
                let bytes = buf.read_bytes(len)?;
                ColVal::Text(String::from_utf8_lossy(bytes).into_owned())
            }
            b'b' => {
                // Binary value (proto_version ≥ 2) — hex-encode for portability
                let len = buf.read_u32()? as usize;
                let bytes = buf.read_bytes(len)?;
                ColVal::Text(format!("\\x{}", hex::encode(bytes)))
            }
            other => bail!("unknown tuple column kind: 0x{:02X}", other),
        };
        row.insert(col, val);
    }
    Ok(row)
}

/// Decode an old tuple (update/delete). With a key-only old tuple ('K',
/// REPLICA IDENTITY DEFAULT/INDEX) the server sends only key columns and
/// marks every other column with the NULL tag — indistinguishable from a
/// real NULL unless corrected here. Those columns become `Unchanged`
/// ("not sent"), so consumers and the PostgreSQL applier do not treat them
/// as `= NULL` conditions. A full old tuple ('O', REPLICA IDENTITY FULL)
/// keeps real NULLs as NULL.
fn decode_old_tuple(buf: &mut Buf<'_>, info: &RelationInfo, key_only: bool) -> Result<Row> {
    let mut row = decode_tuple(buf, &info.columns)?;
    if key_only {
        for col in &info.columns {
            if !col.is_key {
                if let Some(v) = row.get_mut(&col.name) {
                    if *v == ColVal::Null {
                        *v = ColVal::Unchanged;
                    }
                }
            }
        }
    }
    Ok(row)
}

/// Look up a relation that a DML message refers to. pgoutput always sends a
/// Relation message before the first change on a table in a session, so a
/// miss means the stream and the cache disagree; erroring (and redelivering)
/// beats forwarding the row under a fabricated table name.
fn relation_for<'a>(
    rel_cache: &'a RelationCache,
    rel_id: u32,
    op: &str,
) -> Result<&'a RelationInfo> {
    rel_cache.get(&rel_id).ok_or_else(|| {
        anyhow::anyhow!("{op} for unknown relation id {rel_id} (no preceding Relation message)")
    })
}

// ── Insert ─────────────────────────────────────────────────────────────────

fn decode_insert(buf: &mut Buf<'_>, rel_cache: &RelationCache) -> Result<Option<WalEvent>> {
    let rel_id = buf.read_u32()?;
    let flag = buf.read_u8()?;
    if flag != b'N' {
        bail!("unexpected insert tuple flag: 0x{flag:02X}");
    }
    let info = relation_for(rel_cache, rel_id, "insert")?.clone();
    let new = decode_tuple(buf, &info.columns)?;
    Ok(Some(WalEvent::Insert {
        event_id: None,
        rel_id,
        schema: info.schema,
        table: info.table,
        schema_version: Some(info.schema_version),
        snapshot: false,
        new,
    }))
}

// ── Update ─────────────────────────────────────────────────────────────────

fn decode_update(buf: &mut Buf<'_>, rel_cache: &RelationCache) -> Result<Option<WalEvent>> {
    let rel_id = buf.read_u32()?;
    let info = relation_for(rel_cache, rel_id, "update")?.clone();

    // Optional old-tuple indicator:
    //   'O' = full old row  (REPLICA IDENTITY FULL)
    //   'K' = key cols only (REPLICA IDENTITY DEFAULT or INDEX)
    //   'N' = no old tuple sent; this byte is already the new-tuple flag
    let flag = buf.read_u8()?;
    let old = match flag {
        b'O' | b'K' => {
            let old_row = decode_old_tuple(buf, &info, flag == b'K')?;
            let new_flag = buf.read_u8()?;
            if new_flag != b'N' {
                bail!("unexpected update new-tuple flag: 0x{new_flag:02X}");
            }
            Some(old_row)
        }
        b'N' => None, // 'N' IS the new-tuple flag; no old row present
        other => bail!("unexpected update tuple flag: 0x{:02X}", other),
    };

    let new = decode_tuple(buf, &info.columns)?;
    Ok(Some(WalEvent::Update {
        event_id: None,
        rel_id,
        schema: info.schema,
        table: info.table,
        schema_version: Some(info.schema_version),
        old,
        new,
    }))
}

// ── Delete ─────────────────────────────────────────────────────────────────

fn decode_delete(buf: &mut Buf<'_>, rel_cache: &RelationCache) -> Result<Option<WalEvent>> {
    let rel_id = buf.read_u32()?;
    let info = relation_for(rel_cache, rel_id, "delete")?.clone();
    // The old-tuple part is optional on the wire: a table with no replica
    // identity (no PK, REPLICA IDENTITY DEFAULT) sends a bare Delete with
    // no flag byte and no tuple. That decodes to an empty `old` row —
    // consumers see that a delete happened but cannot identify the row,
    // and the Postgres applier skips it (no usable WHERE) instead of the
    // session erroring and redelivering the same transaction forever.
    let old = if buf.remaining() == 0 {
        Row::new()
    } else {
        let flag = buf.read_u8()?; // 'O' (full) or 'K' (key only)
        if flag != b'O' && flag != b'K' {
            bail!("unexpected delete tuple flag: 0x{flag:02X}");
        }
        decode_old_tuple(buf, &info, flag == b'K')?
    };
    Ok(Some(WalEvent::Delete {
        event_id: None,
        rel_id,
        schema: info.schema,
        table: info.table,
        schema_version: Some(info.schema_version),
        old,
    }))
}

// ── Truncate ───────────────────────────────────────────────────────────────

fn decode_truncate(buf: &mut Buf<'_>, rel_cache: &RelationCache) -> Result<Option<WalEvent>> {
    let nrels = buf.read_u32()?;
    let options = buf.read_u8()?;
    // Each relation id is 4 bytes on the wire. A count the buffer cannot
    // hold is malformed; checking first also keeps a hostile/corrupt count
    // (e.g. u32::MAX) from driving a giant with_capacity allocation.
    if nrels as usize > buf.remaining() / 4 {
        bail!(
            "truncate claims {nrels} relations but only {} bytes remain",
            buf.remaining()
        );
    }
    let cascade = (options & 0x01) != 0;
    let restart_seqs = (options & 0x02) != 0;

    let mut rel_ids = Vec::with_capacity(nrels as usize);
    let mut tables = Vec::with_capacity(nrels as usize);
    for _ in 0..nrels {
        let rid = buf.read_u32()?;
        rel_ids.push(rid);
        match rel_cache.get(&rid) {
            Some(info) => tables.push(qualified_name(&info.schema, &info.table)),
            None => {
                // Unlike DML, truncate is not guaranteed a preceding
                // Relation message, so forward it with a placeholder and
                // make the gap visible in the log.
                tracing::warn!(rel_id = rid, "Truncate for relation with no cached schema");
                tables.push(format!("<rel:{rid}>"))
            }
        }
    }

    Ok(Some(WalEvent::Truncate {
        event_id: None,
        rel_ids,
        tables,
        cascade,
        restart_seqs,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::event::SchemaChange;

    fn cstring(s: &str) -> Vec<u8> {
        let mut b = s.as_bytes().to_vec();
        b.push(0);
        b
    }

    /// Relation message; cols are (name, is_key, type_id, type_modifier).
    fn rel_msg(rel_id: u32, schema: &str, table: &str, cols: &[(&str, bool, u32, i32)]) -> Vec<u8> {
        let mut b = vec![b'R'];
        b.extend(rel_id.to_be_bytes());
        b.extend(cstring(schema));
        b.extend(cstring(table));
        b.push(b'd'); // replica identity default
        b.extend((cols.len() as u16).to_be_bytes());
        for (name, is_key, type_id, type_mod) in cols {
            b.push(if *is_key { 1 } else { 0 });
            b.extend(cstring(name));
            b.extend(type_id.to_be_bytes());
            b.extend(type_mod.to_be_bytes());
        }
        b
    }

    fn tuple(vals: &[Option<&str>]) -> Vec<u8> {
        let mut b = (vals.len() as u16).to_be_bytes().to_vec();
        for v in vals {
            match v {
                None => b.push(b'n'),
                Some(s) => {
                    b.push(b't');
                    b.extend((s.len() as u32).to_be_bytes());
                    b.extend(s.as_bytes());
                }
            }
        }
        b
    }

    fn insert_msg(rel_id: u32, vals: &[Option<&str>]) -> Vec<u8> {
        let mut b = vec![b'I'];
        b.extend(rel_id.to_be_bytes());
        b.push(b'N');
        b.extend(tuple(vals));
        b
    }

    fn relation_event(ev: Option<WalEvent>) -> (String, Vec<SchemaChange>) {
        match ev {
            Some(WalEvent::Relation {
                schema_version,
                changes,
                ..
            }) => (schema_version, changes),
            other => panic!("expected Relation, got {other:?}"),
        }
    }

    #[test]
    fn schema_evolution_sequence() {
        let mut cache = RelationCache::new();
        // v1: id int PK, name text
        let (v1, changes) = relation_event(
            decode_pgoutput(
                &rel_msg(
                    10,
                    "public",
                    "users",
                    &[("id", true, 23, -1), ("name", false, 25, -1)],
                ),
                &mut cache,
            )
            .unwrap(),
        );
        assert!(changes.is_empty(), "first relation has nothing to diff");

        // Insert carries v1.
        match decode_pgoutput(&insert_msg(10, &[Some("1"), Some("alice")]), &mut cache)
            .unwrap()
            .unwrap()
        {
            WalEvent::Insert {
                schema_version,
                snapshot,
                new,
                ..
            } => {
                assert_eq!(schema_version.as_deref(), Some(v1.as_str()));
                assert!(!snapshot);
                assert_eq!(new["name"].as_str(), Some("alice"));
            }
            other => panic!("expected Insert, got {other:?}"),
        }

        // v2: column added.
        let (v2, changes) = relation_event(
            decode_pgoutput(
                &rel_msg(
                    10,
                    "public",
                    "users",
                    &[
                        ("id", true, 23, -1),
                        ("name", false, 25, -1),
                        ("email", false, 25, -1),
                    ],
                ),
                &mut cache,
            )
            .unwrap(),
        );
        assert_ne!(v1, v2);
        assert_eq!(
            changes,
            vec![SchemaChange::ColumnAdded {
                column: "email".into(),
                type_id: 25
            }]
        );

        // v3: rename name -> full_name (reported as remove + add) and
        // widen id int -> bigint.
        let (v3, changes) = relation_event(
            decode_pgoutput(
                &rel_msg(
                    10,
                    "public",
                    "users",
                    &[
                        ("id", true, 20, -1),
                        ("full_name", false, 25, -1),
                        ("email", false, 25, -1),
                    ],
                ),
                &mut cache,
            )
            .unwrap(),
        );
        assert_ne!(v2, v3);
        assert!(changes.contains(&SchemaChange::ColumnRemoved {
            column: "name".into(),
            type_id: 25
        }));
        assert!(changes.contains(&SchemaChange::ColumnAdded {
            column: "full_name".into(),
            type_id: 25
        }));
        assert!(changes.contains(&SchemaChange::ColumnTypeChanged {
            column: "id".into(),
            old_type_id: 23,
            new_type_id: 20,
            old_type_modifier: -1,
            new_type_modifier: -1,
        }));

        // Insert after DDL uses new names and v3.
        match decode_pgoutput(&insert_msg(10, &[Some("2"), Some("bob"), None]), &mut cache)
            .unwrap()
            .unwrap()
        {
            WalEvent::Insert {
                schema_version,
                new,
                ..
            } => {
                assert_eq!(schema_version.as_deref(), Some(v3.as_str()));
                assert_eq!(new["full_name"].as_str(), Some("bob"));
                assert_eq!(new["email"], ColVal::Null);
                assert!(!new.contains_key("name"));
            }
            other => panic!("expected Insert, got {other:?}"),
        }

        // v4: drop email, rename table. Reverting to v1 shape restores v1 hash
        // only if name/table also revert; here table differs.
        let (_v4, changes) = relation_event(
            decode_pgoutput(
                &rel_msg(
                    10,
                    "public",
                    "people",
                    &[("id", true, 20, -1), ("full_name", false, 25, -1)],
                ),
                &mut cache,
            )
            .unwrap(),
        );
        assert!(changes.contains(&SchemaChange::ColumnRemoved {
            column: "email".into(),
            type_id: 25
        }));
        assert!(changes.contains(&SchemaChange::RelationRenamed {
            old_schema: "public".into(),
            old_table: "users".into(),
            new_schema: "public".into(),
            new_table: "people".into(),
        }));

        // Identical re-sent relation: no changes, same version.
        let (v4b, changes) = relation_event(
            decode_pgoutput(
                &rel_msg(
                    10,
                    "public",
                    "people",
                    &[("id", true, 20, -1), ("full_name", false, 25, -1)],
                ),
                &mut cache,
            )
            .unwrap(),
        );
        assert_eq!(_v4, v4b);
        assert!(changes.is_empty());
    }

    #[test]
    fn tuple_column_count_mismatch_errors() {
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(
                10,
                "public",
                "t",
                &[("id", true, 23, -1), ("v", false, 25, -1)],
            ),
            &mut cache,
        )
        .unwrap();
        // Too many values (previously forwarded under "?" placeholder).
        assert!(decode_pgoutput(
            &insert_msg(10, &[Some("1"), Some("a"), Some("extra")]),
            &mut cache
        )
        .is_err());
        // Too few values (previously silently missing a column).
        assert!(decode_pgoutput(&insert_msg(10, &[Some("1")]), &mut cache).is_err());
    }

    #[test]
    fn dml_for_unknown_relation_errors() {
        let mut cache = RelationCache::new();
        let err = decode_pgoutput(&insert_msg(99, &[Some("1")]), &mut cache).unwrap_err();
        assert!(err.to_string().contains("unknown relation id 99"), "{err}");
    }

    #[test]
    fn duplicate_column_names_error() {
        let mut cache = RelationCache::new();
        assert!(decode_pgoutput(
            &rel_msg(
                10,
                "public",
                "t",
                &[("id", true, 23, -1), ("id", false, 25, -1)]
            ),
            &mut cache,
        )
        .is_err());
    }

    #[test]
    fn unchanged_toast_column_is_not_null() {
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(
                10,
                "public",
                "t",
                &[("id", true, 23, -1), ("body", false, 25, -1)],
            ),
            &mut cache,
        )
        .unwrap();
        // Update: 'N' + tuple(id='1', body='u' unchanged TOAST)
        let mut b = vec![b'U'];
        b.extend(10u32.to_be_bytes());
        b.push(b'N');
        b.extend(2u16.to_be_bytes());
        b.push(b't');
        b.extend(1u32.to_be_bytes());
        b.extend(b"1");
        b.push(b'u');
        match decode_pgoutput(&b, &mut cache).unwrap().unwrap() {
            WalEvent::Update { new, .. } => {
                assert_eq!(new["body"], ColVal::Unchanged);
                assert_ne!(new["body"], ColVal::Null);
            }
            other => panic!("expected Update, got {other:?}"),
        }
    }

    #[test]
    fn unknown_type_oid_passes_through_as_text() {
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(10, "public", "t", &[("geo", false, 999_999, -1)]),
            &mut cache,
        )
        .unwrap();
        match decode_pgoutput(&insert_msg(10, &[Some("POINT(1 2)")]), &mut cache)
            .unwrap()
            .unwrap()
        {
            WalEvent::Insert { new, .. } => {
                assert_eq!(new["geo"].as_str(), Some("POINT(1 2)"));
            }
            other => panic!("expected Insert, got {other:?}"),
        }
    }
    #[test]
    fn key_only_old_tuple_non_key_null_becomes_unchanged() {
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(
                10,
                "public",
                "t",
                &[("id", true, 23, -1), ("v", false, 25, -1)],
            ),
            &mut cache,
        )
        .unwrap();
        // Delete, 'K' old tuple: id='2', v=NULL tag (not sent, not real NULL)
        let mut b = vec![b'D'];
        b.extend(10u32.to_be_bytes());
        b.push(b'K');
        b.extend(tuple(&[Some("2"), None]));
        match decode_pgoutput(&b, &mut cache).unwrap().unwrap() {
            WalEvent::Delete { old, .. } => {
                assert_eq!(old["id"].as_str(), Some("2"));
                assert_eq!(old["v"], ColVal::Unchanged);
            }
            other => panic!("expected Delete, got {other:?}"),
        }
        // Delete, 'O' full old tuple: v=NULL is a real NULL and stays NULL.
        let mut b = vec![b'D'];
        b.extend(10u32.to_be_bytes());
        b.push(b'O');
        b.extend(tuple(&[Some("3"), None]));
        match decode_pgoutput(&b, &mut cache).unwrap().unwrap() {
            WalEvent::Delete { old, .. } => {
                assert_eq!(old["v"], ColVal::Null);
            }
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    #[test]
    fn delete_without_replica_identity_has_empty_old() {
        // No PK + REPLICA IDENTITY DEFAULT: pgoutput sends a bare Delete
        // (tag + rel_id, no flag byte, no tuple). This used to error with
        // "unexpected end of buffer", wedging the stream on redelivery.
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(
                10,
                "public",
                "nopk",
                &[("a", false, 25, -1), ("b", false, 25, -1)],
            ),
            &mut cache,
        )
        .unwrap();
        let mut b = vec![b'D'];
        b.extend(10u32.to_be_bytes());
        match decode_pgoutput(&b, &mut cache).unwrap().unwrap() {
            WalEvent::Delete { table, old, .. } => {
                assert_eq!(table, "nopk");
                assert!(old.is_empty(), "old must be empty, got {old:?}");
            }
            other => panic!("expected Delete, got {other:?}"),
        }
        // A present-but-invalid flag byte is still a protocol error.
        let mut b = vec![b'D'];
        b.extend(10u32.to_be_bytes());
        b.push(b'X');
        assert!(decode_pgoutput(&b, &mut cache).is_err());
    }

    #[test]
    fn huge_wire_counts_error_instead_of_allocating() {
        let mut cache = RelationCache::new();
        // Truncate claiming u32::MAX relations in a 6-byte message used to
        // reach Vec::with_capacity(u32::MAX) and panic/abort.
        let mut b = vec![b'T'];
        b.extend(u32::MAX.to_be_bytes());
        b.push(0);
        assert!(decode_pgoutput(&b, &mut cache).is_err());
        // Relation claiming 65535 columns with no column bytes.
        let mut b = vec![b'R'];
        b.extend(10u32.to_be_bytes());
        b.extend(cstring("public"));
        b.extend(cstring("t"));
        b.push(b'd');
        b.extend(u16::MAX.to_be_bytes());
        assert!(decode_pgoutput(&b, &mut cache).is_err());
        // Tuple text length u32::MAX with no payload.
        decode_pgoutput(
            &rel_msg(10, "public", "t", &[("v", false, 25, -1)]),
            &mut cache,
        )
        .unwrap();
        let mut b = vec![b'I'];
        b.extend(10u32.to_be_bytes());
        b.push(b'N');
        b.extend(1u16.to_be_bytes());
        b.push(b't');
        b.extend(u32::MAX.to_be_bytes());
        assert!(decode_pgoutput(&b, &mut cache).is_err());
    }

    #[test]
    fn bad_tuple_flags_error() {
        let mut cache = RelationCache::new();
        decode_pgoutput(
            &rel_msg(10, "public", "t", &[("id", true, 23, -1)]),
            &mut cache,
        )
        .unwrap();
        // Insert flag must be 'N'.
        let mut b = insert_msg(10, &[Some("1")]);
        b[5] = b'X';
        assert!(decode_pgoutput(&b, &mut cache).is_err());
        // Delete flag must be 'O' or 'K' (was silently treated as full).
        let mut b = vec![b'D'];
        b.extend(10u32.to_be_bytes());
        b.push(b'X');
        b.extend(tuple(&[Some("1")]));
        assert!(decode_pgoutput(&b, &mut cache).is_err());
        // Update: old tuple followed by non-'N' new-tuple flag.
        let mut b = vec![b'U'];
        b.extend(10u32.to_be_bytes());
        b.push(b'K');
        b.extend(tuple(&[Some("1")]));
        b.push(b'X');
        b.extend(tuple(&[Some("2")]));
        assert!(decode_pgoutput(&b, &mut cache).is_err());
    }

    /// Deterministic mutation sweep (no fuzz dependency): every truncation
    /// of valid messages and 20k seeded byte mutations must return Ok/Err,
    /// never panic. This is the local, reproducible slice of M1 protocol
    /// fuzzing; coverage-guided fuzzing remains future work.
    #[test]
    fn malformed_input_never_panics() {
        let corpus: Vec<Vec<u8>> = vec![
            rel_msg(
                10,
                "public",
                "users",
                &[("id", true, 23, -1), ("name", false, 25, -1)],
            ),
            insert_msg(10, &[Some("1"), Some("alice")]),
            {
                let mut b = vec![b'U'];
                b.extend(10u32.to_be_bytes());
                b.push(b'K');
                b.extend(tuple(&[Some("1"), None]));
                b.push(b'N');
                b.extend(tuple(&[Some("1"), Some("bob")]));
                b
            },
            {
                let mut b = vec![b'D'];
                b.extend(10u32.to_be_bytes());
                b.push(b'O');
                b.extend(tuple(&[Some("1"), None]));
                b
            },
            {
                let mut b = vec![b'T'];
                b.extend(1u32.to_be_bytes());
                b.push(3);
                b.extend(10u32.to_be_bytes());
                b
            },
        ];
        let seeded_cache = || {
            let mut cache = RelationCache::new();
            decode_pgoutput(&corpus[0], &mut cache).unwrap();
            cache
        };
        for msg in &corpus {
            for cut in 0..msg.len() {
                let mut cache = seeded_cache();
                let _ = decode_pgoutput(&msg[..cut], &mut cache);
            }
        }
        // xorshift64* PRNG, fixed seed: failures reproduce exactly.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_F491_4F6C_DD1D)
        };
        for _ in 0..20_000 {
            let mut msg = corpus[(next() as usize) % corpus.len()].clone();
            for _ in 0..1 + (next() % 4) {
                let i = (next() as usize) % msg.len();
                msg[i] = next() as u8;
            }
            if next() % 3 == 0 && msg.len() > 1 {
                msg.truncate(1 + (next() as usize) % (msg.len() - 1));
            }
            let mut cache = seeded_cache();
            let _ = decode_pgoutput(&msg, &mut cache);
        }
        // Pure garbage of assorted lengths.
        for len in [0usize, 1, 2, 5, 17, 64, 256] {
            for _ in 0..200 {
                let msg: Vec<u8> = (0..len).map(|_| next() as u8).collect();
                let mut cache = seeded_cache();
                let _ = decode_pgoutput(&msg, &mut cache);
            }
        }
    }
}
