pub mod client;
pub mod decoder;
pub mod error;
pub mod event;
pub mod framing;
pub mod lsn;
pub mod messages;
pub mod proto;
pub mod scram;
pub mod slot;

/// Session settings pinned on every connection that produces or consumes
/// row values as text (walsender startup, snapshot/backfill COPY, and the
/// Postgres applier's apply transaction).
///
/// pgoutput and COPY render values with the source session's output
/// settings, and the applier parses them back under the target session's.
/// When either database/role carries legacy settings
/// (`ALTER DATABASE ... SET datestyle = 'SQL, DMY'`, sql_standard
/// intervals, escape bytea, truncated float digits), the same text means
/// a different value on the other side: 2026-02-01 silently landed as
/// 2026-01-02 and a -1day-2h interval as -1day+2h before this pinning.
/// Pinning both ends also keeps the event JSON text form stable across
/// source databases instead of inheriting whatever the source defaults to.
pub(crate) const CANONICAL_VALUE_SETTINGS: &[(&str, &str)] = &[
    ("datestyle", "ISO, YMD"),
    ("intervalstyle", "postgres"),
    ("bytea_output", "hex"),
    ("extra_float_digits", "1"),
    ("lc_monetary", "C"),
];

/// `SET [LOCAL] ...;` statements applying [`CANONICAL_VALUE_SETTINGS`].
pub(crate) fn canonical_value_settings_sql(local: bool) -> String {
    let scope = if local { "LOCAL " } else { "" };
    CANONICAL_VALUE_SETTINGS
        .iter()
        .map(|(name, value)| format!("SET {scope}{name} = '{value}'"))
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_settings_cover_the_ambiguous_output_formats() {
        let sql = canonical_value_settings_sql(true);
        for name in [
            "datestyle",
            "intervalstyle",
            "bytea_output",
            "extra_float_digits",
            "lc_monetary",
        ] {
            assert!(sql.contains(&format!("SET LOCAL {name} =")), "{sql}");
        }
        assert!(canonical_value_settings_sql(false).starts_with("SET datestyle"));
    }
}
