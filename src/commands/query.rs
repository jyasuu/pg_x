use crate::utils::pretty::Colorize;
use anyhow::{Context, Result};
use clap::Args;
#[cfg(feature = "pretty")]
use comfy_table::{
    presets::UTF8_FULL_CONDENSED, Attribute, Cell, Color, ContentArrangement, Table,
};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::utils::{
    db::connect,
    format::{query_rowset_capped, RowSet},
};

#[derive(Args, Debug)]
pub struct QueryArgs {
    /// SQL to execute
    #[arg(short = 'q', long, required_unless_present = "file")]
    pub query: Option<String>,

    /// Read SQL from a file
    #[arg(short = 'f', long, conflicts_with = "query")]
    pub file: Option<PathBuf>,

    /// Max rows to display (0 = unlimited)
    #[arg(short = 'n', long, default_value_t = 500)]
    pub limit: usize,

    /// Output as JSON instead of table
    #[arg(long, conflicts_with = "csv")]
    pub json: bool,

    /// Output as CSV instead of table
    #[arg(long)]
    pub csv: bool,

    /// Watch mode: re-run the query every N seconds (like `watch -n N`)
    #[arg(short = 'w', long, default_value_t = 0)]
    pub watch: u64,
}

pub async fn run(url: String, args: QueryArgs, use_tls: bool) -> Result<()> {
    validate_args(&args)?;
    let sql = resolve_sql(&args)?;

    let mut client = connect(&url, use_tls).await?;

    loop {
        let t0 = Instant::now();
        // Stream with the display limit enforced while reading: collecting
        // the full result first would make --limit useless as a memory
        // bound on a huge result set.
        let (rowset, truncated) = match query_rowset_capped(&client, sql.as_str(), args.limit).await
        {
            Ok(r) => r,
            Err(e) => {
                if args.watch == 0 {
                    return Err(e.into());
                }
                tracing::warn!("Query failed, reconnecting: {e}");
                // Wait the watch interval before retrying: a query
                // that keeps failing (e.g. dropped table) on a
                // connectable server would otherwise tight-loop
                // reconnect+query with no pause, hammering the
                // server and spamming the log.
                tokio::time::sleep(Duration::from_secs(args.watch)).await;
                client = connect(&url, use_tls).await?;
                continue;
            }
        };
        let elapsed = t0.elapsed();

        if args.watch > 0 {
            crate::print_or_exit!("\u{1b}[2J\u{1b}[H"); // clear screen
            std::io::stdout().flush()?;
            crate::println_or_exit!(
                "{} {}  (every {}s)  {}",
                "⟳".cyan().bold(),
                sql.dimmed(),
                args.watch,
                chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
            );
            crate::println_or_exit!();
        }

        // Machine formats must stay parseable on stdout even when the
        // result is empty: JSON renders `[]`, CSV renders just the
        // header (when column names are known). "(no rows)" and the
        // human summary would corrupt a downstream parser.
        if args.csv || args.json {
            crate::print_or_exit!("{}", render_machine(&rowset, args.csv)?);
        } else if rowset.rows.is_empty() {
            crate::println_or_exit!("{}", "(no rows)".dimmed());
        } else {
            print_table(&rowset);
        }

        if args.watch == 0 {
            let summary = format!(
                "\n{} {} {} in {:.3}s{}",
                "✔".green().bold(),
                rowset.rows.len().to_string().yellow(),
                "rows",
                elapsed.as_secs_f64(),
                if truncated {
                    format!(" (stopped at --limit {}; more rows exist)", args.limit)
                } else {
                    String::new()
                },
            );
            if args.csv || args.json {
                crate::eprintln_quiet!("{summary}");
            } else {
                crate::println_or_exit!("{summary}");
            }
        }

        if args.watch == 0 {
            return Ok(());
        }

        tokio::time::sleep(Duration::from_secs(args.watch)).await;
    }
}

/// Watch mode redraws a human screen (clear-screen escape + header
/// line) on stdout every interval, which corrupts the machine
/// formats a downstream parser expects to stay parseable. Reject
/// the combination before connecting instead of emitting output
/// that is neither a clean table nor parseable JSON/CSV.
fn validate_args(args: &QueryArgs) -> Result<()> {
    if args.watch > 0 && (args.json || args.csv) {
        let format = if args.json { "--json" } else { "--csv" };
        anyhow::bail!(
            "--watch cannot be combined with {format}: watch redraws a              human screen on stdout, which would corrupt the machine              format; drop --watch for parseable output"
        );
    }
    Ok(())
}

fn resolve_sql(args: &QueryArgs) -> Result<String> {
    let sql = if let Some(ref q) = args.query {
        q.clone()
    } else if let Some(ref path) = args.file {
        crate::utils::fs::read_text_capped(path, crate::utils::fs::OPERATOR_FILE_CAP)
            .with_context(|| format!("Cannot read SQL file: {}", path.display()))?
    } else {
        anyhow::bail!("Provide --query or --file");
    };
    crate::utils::validate_sql_not_empty(&sql)?;
    Ok(sql)
}

#[cfg(not(feature = "pretty"))]
fn print_table(rowset: &RowSet) {
    crate::println_or_exit!(
        "{}",
        crate::utils::pretty::plain_table(&rowset.columns, &rowset.rows)
    );
}

#[cfg(feature = "pretty")]
fn print_table(rowset: &RowSet) {
    let mut table = Table::new();
    table
        .load_preset(UTF8_FULL_CONDENSED)
        .set_content_arrangement(ContentArrangement::Dynamic);

    // Header row
    let header: Vec<Cell> = rowset
        .columns
        .iter()
        .map(|c| Cell::new(c).add_attribute(Attribute::Bold).fg(Color::Cyan))
        .collect();
    table.set_header(header);

    // Data rows
    for (i, row) in rowset.rows.iter().enumerate() {
        let cells: Vec<Cell> = row
            .iter()
            .map(|v| {
                let cell = Cell::new(v);
                if i % 2 == 1 {
                    cell.fg(Color::Grey)
                } else {
                    cell
                }
            })
            .collect();
        table.add_row(cells);
    }

    crate::println_or_exit!("{table}");
}

/// Render a result set in a machine format (CSV or JSON) as a single
/// stdout payload. Empty results stay parseable: JSON is `[]`, CSV is
/// the header line alone (or empty when no column names are known,
/// which happens when the query returned zero rows to take them from).
fn render_machine(rowset: &RowSet, csv: bool) -> Result<String> {
    if csv {
        let mut wtr = csv::Writer::from_writer(Vec::new());
        if !rowset.columns.is_empty() {
            wtr.write_record(&rowset.columns)
                .context("Write CSV header")?;
        }
        for row in &rowset.rows {
            wtr.write_record(row).context("Write CSV row")?;
        }
        let bytes = wtr.into_inner().context("Flush CSV")?;
        String::from_utf8(bytes).context("CSV output is not UTF-8")
    } else {
        Ok(format!(
            "{}\n",
            serde_json::to_string_pretty(&rowset.to_json_value())?
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rowset(columns: &[&str], rows: &[&[&str]]) -> RowSet {
        RowSet {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|c| c.to_string()).collect())
                .collect(),
            col_is_numeric: vec![false; columns.len()],
        }
    }

    #[test]
    fn empty_sql_fails_instead_of_reporting_no_rows() {
        for sql in ["", "  \n", "-- just a comment\n"] {
            let args = QueryArgs {
                query: Some(sql.into()),
                file: None,
                limit: 500,
                json: false,
                csv: false,
                watch: 0,
            };
            assert!(resolve_sql(&args).is_err(), "{sql:?}");
        }
        let args = QueryArgs {
            query: Some("-- c\nSELECT 1".into()),
            file: None,
            limit: 500,
            json: false,
            csv: false,
            watch: 0,
        };
        assert!(resolve_sql(&args).is_ok());
    }

    #[test]
    fn watch_with_machine_format_fails_instead_of_corrupting_stdout() {
        let base = |json, csv, watch| QueryArgs {
            query: Some("SELECT 1".into()),
            file: None,
            limit: 500,
            json,
            csv,
            watch,
        };
        for (json, csv, flag) in [(true, false, "--json"), (false, true, "--csv")] {
            let err = validate_args(&base(json, csv, 5)).unwrap_err().to_string();
            assert!(err.contains("--watch") && err.contains(flag), "{err}");
        }
        // Watch alone and machine format alone stay valid.
        assert!(validate_args(&base(false, false, 5)).is_ok());
        assert!(validate_args(&base(true, false, 0)).is_ok());
        assert!(validate_args(&base(false, true, 0)).is_ok());
    }

    #[test]
    fn machine_output_stays_parseable_when_empty() {
        // JSON: an empty array, not "(no rows)".
        let empty = rowset(&[], &[]);
        let out = render_machine(&empty, false).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&out).unwrap(),
            serde_json::json!([])
        );
        // CSV with known columns: header only.
        let header_only = rowset(&["id", "name"], &[]);
        assert_eq!(render_machine(&header_only, true).unwrap(), "id,name\n");
        // CSV with no rows to take column names from: empty, not prose.
        assert_eq!(render_machine(&empty, true).unwrap(), "");
    }

    #[test]
    fn machine_output_renders_rows() {
        let rs = rowset(&["id"], &[&["1"], &["2"]]);
        assert_eq!(render_machine(&rs, true).unwrap(), "id\n1\n2\n");
        let out = render_machine(&rs, false).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&out).unwrap(),
            serde_json::json!([{"id": "1"}, {"id": "2"}])
        );
    }
}
