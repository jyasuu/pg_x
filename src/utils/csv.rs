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

        // Header
        wtr.write_record(&rowset.columns)
            .context("Write CSV header")?;

        // Rows
        for row in &rowset.rows {
            wtr.write_record(row).context("Write CSV row")?;
        }

        wtr.flush().context("Flush CSV")?;
        Ok(())
    })
}
