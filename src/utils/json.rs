use anyhow::{Context, Result};
use serde::ser::{SerializeSeq, Serializer};
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::utils::format::RowSet;

/// Write the rowset as a pretty-printed JSON array, streaming row by row.
///
/// The kept rows are already in memory (see docs/backpressure.md: file
/// formats hold them to build the output, `--limit 0` is an explicit
/// unbounded collect), but the output must not add two more full copies
/// on top — a `Value` tree for every row plus the whole pretty string —
/// which is what `to_string_pretty(&rowset.to_json_value())` did. Output
/// bytes are identical to that formula.
pub fn write_json(rowset: &RowSet, path: &Path) -> Result<()> {
    // Atomic publish: a failed export must not truncate the previous
    // file or leave a partial one behind (see utils::fs).
    crate::utils::fs::write_atomically(path, |tmp| {
        let file = std::fs::File::create(tmp)
            .with_context(|| format!("Cannot write JSON file: {}", path.display()))?;
        let mut writer = BufWriter::new(file);
        write_json_to(rowset, &mut writer).context("Serialize JSON")?;
        writer.flush().context("Flush JSON")?;
        Ok(())
    })
}

fn write_json_to<W: Write>(rowset: &RowSet, writer: W) -> Result<()> {
    let mut serializer =
        serde_json::Serializer::with_formatter(writer, serde_json::ser::PrettyFormatter::new());
    let mut seq = serializer.serialize_seq(Some(rowset.rows.len()))?;
    for row in &rowset.rows {
        seq.serialize_element(&rowset.row_to_json_value(row))?;
    }
    seq.end()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn streamed(rowset: &RowSet) -> String {
        let mut buf = Vec::new();
        write_json_to(rowset, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    #[test]
    fn streamed_output_matches_whole_value_pretty() {
        // Empty, numeric, NULL sentinel, and escaping-sensitive strings:
        // the streaming writer must stay byte-identical to the old
        // to_string_pretty(to_json_value()) formula.
        for rowset in [
            RowSet {
                columns: vec![],
                rows: vec![],
                col_is_numeric: vec![],
            },
            RowSet {
                columns: vec!["id".into(), "name".into(), "note".into()],
                rows: vec![
                    vec!["1".into(), "Alice \"A\"".into(), "\0NULL".into()],
                    vec!["2".into(), "line\nbreak\\tab\t".into(), "héllo".into()],
                ],
                col_is_numeric: vec![true, false, false],
            },
        ] {
            let expected = serde_json::to_string_pretty(&rowset.to_json_value()).unwrap();
            assert_eq!(streamed(&rowset), expected);
        }
    }
}
