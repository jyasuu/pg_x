use anyhow::{Context, Result};
use std::path::Path;

use crate::utils::format::RowSet;

pub fn write_csv(rowset: &RowSet, path: &Path) -> Result<()> {
    // Atomic publish: a failed export must not truncate the previous
    // file or leave a partial one behind (see utils::fs).
    crate::utils::fs::write_atomically(path, |tmp| {
        let file = std::fs::File::create(tmp)
            .with_context(|| format!("Cannot create CSV file: {}", path.display()))?;
        let mut wtr = csv::Writer::from_writer(file);

        // Header. Column names come from the first row, so a zero-row
        // result has none; writing the empty record would emit a
        // stray blank line that parsers read as a one-field row.
        if !rowset.columns.is_empty() {
            wtr.write_record(&rowset.columns)
                .context("Write CSV header")?;
        }

        // Rows
        for row in &rowset.rows {
            wtr.write_record(row).context("Write CSV row")?;
        }

        wtr.flush().context("Flush CSV")?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_and_read(rowset: &RowSet, name: &str) -> String {
        let path =
            std::env::temp_dir().join(format!("pgx-csv-test-{}-{name}.csv", std::process::id()));
        write_csv(rowset, &path).unwrap();
        let out = std::fs::read_to_string(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        out
    }

    #[test]
    fn empty_result_writes_empty_file_not_a_blank_line() {
        // Zero rows => no column names known (they come from the
        // first row): the file must be empty, not "\n".
        let empty = RowSet::empty();
        assert_eq!(write_and_read(&empty, "empty"), "");
        // Columns known but no rows: header only.
        let header_only = RowSet {
            columns: vec!["id".into(), "name".into()],
            rows: vec![],
            col_is_numeric: vec![true, false],
        };
        assert_eq!(write_and_read(&header_only, "header"), "id,name\n");
    }
}
