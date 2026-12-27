use std::path::PathBuf;
#[cfg(feature = "iceberg")]
use std::sync::Arc;
use std::time::Instant;

use crate::utils::pretty::Colorize;
use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
#[cfg(feature = "pretty")]
use indicatif::{ProgressBar, ProgressStyle};

#[cfg(feature = "excel")]
use crate::utils::excel::write_excel;
#[cfg(feature = "iceberg")]
use crate::utils::format::query_rows_capped;
use crate::utils::{
    csv::write_csv,
    db::connect,
    format::{query_rowset_capped, RowSet},
    json::write_json,
};
#[cfg(feature = "iceberg")]
use arrow::array::{
    ArrayBuilder, ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
#[cfg(feature = "iceberg")]
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
#[cfg(feature = "iceberg")]
use arrow::record_batch::RecordBatch;

/// A parsed query block with an optional sheet name.
struct QueryBlock {
    sheet: String,
    sql: String,
}

/// Iceberg write mode
#[cfg(feature = "iceberg")]
#[derive(Clone, ValueEnum, Debug)]
pub enum IcebergMode {
    Create,
    Append,
    Replace,
}

/// Output format
#[derive(Clone, ValueEnum, Debug, Default)]
pub enum OutputFormat {
    #[cfg(feature = "excel")]
    Excel,
    #[default]
    Csv,
    Json,
    #[cfg(feature = "elasticsearch")]
    Elasticsearch,
    #[cfg(feature = "rabbitmq")]
    Rabbitmq,
    #[cfg(feature = "iceberg")]
    Iceberg,
}

#[derive(Args, Debug)]
pub struct ExportArgs {
    /// SQL query to execute (or path to a .sql file)
    #[arg(short = 'q', long, required_unless_present = "file")]
    pub query: Option<String>,

    /// Path to a .sql file to execute
    #[arg(short = 'f', long, conflicts_with = "query")]
    pub file: Option<PathBuf>,

    /// Output file path (default: ./export_<timestamp>.<format extension>)
    #[arg(short = 'o', long)]
    pub output: Option<PathBuf>,

    /// Output format
    // Excel left the default feature set, so a hard-coded
    // default_value = "excel" made every `pgx export` without -m
    // fail clap validation (exit 2) on default/minimal builds.
    #[cfg_attr(
        feature = "excel",
        arg(short = 'm', long, value_enum, default_value = "excel")
    )]
    #[cfg_attr(
        not(feature = "excel"),
        arg(short = 'm', long, value_enum, default_value = "csv")
    )]
    pub format: OutputFormat,

    /// Sheet name (Excel only; default: Query Result)
    #[arg(long)]
    pub sheet: Option<String>,

    // The Excel toggles are Option<bool> so an explicit flag for a
    // non-Excel format is distinguishable from the default (orphan
    // check in validate_export_names). A plain bool with
    // default_value_t = true is a SetTrue flag that can never be
    // turned off; `--freeze-header=false` now works, bare
    // `--freeze-header` still means true, absent defaults to true.
    /// Freeze the header row (Excel only; default: true)
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub freeze_header: Option<bool>,

    /// Auto-fit column widths (Excel only; default: true)
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub autofit: Option<bool>,

    /// Apply alternating row colours (Excel only; default: true)
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub stripe: Option<bool>,

    /// Max rows to export (0 = unlimited)
    #[arg(long, default_value_t = 0)]
    pub limit: usize,

    /// Print progress bar (default: true; --progress=false disables)
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_value_t = true,
        default_missing_value = "true"
    )]
    pub progress: bool,

    #[cfg(feature = "iceberg")]
    #[arg(long)]
    pub iceberg_table: Option<String>,

    /// Iceberg warehouse path (default: ./iceberg_warehouse)
    #[cfg(feature = "iceberg")]
    #[arg(long)]
    pub warehouse_path: Option<String>,

    /// Iceberg namespace (default: default)
    #[cfg(feature = "iceberg")]
    #[arg(long)]
    pub namespace: Option<String>,

    /// Iceberg write mode (default: create)
    #[cfg(feature = "iceberg")]
    #[arg(long, value_enum)]
    pub iceberg_mode: Option<IcebergMode>,

    /// Iceberg compression (default: snappy)
    #[cfg(feature = "iceberg")]
    #[arg(long)]
    pub compression: Option<String>,

    // ── Sink: Elasticsearch ──
    #[cfg(feature = "elasticsearch")]
    #[arg(long, env = "ES_URL")]
    pub es_url: Option<String>,
    #[cfg(feature = "elasticsearch")]
    #[arg(long)]
    pub index: Option<String>,
    #[cfg(feature = "elasticsearch")]
    #[arg(long)]
    pub id_field: Option<String>,
    /// Elasticsearch bulk batch size (default: 500)
    #[cfg(feature = "elasticsearch")]
    #[arg(long)]
    pub es_batch_size: Option<usize>,

    // ── Sink: RabbitMQ ──
    #[cfg(feature = "rabbitmq")]
    #[arg(long, env = "AMQP_URL")]
    pub amqp_url: Option<String>,
    /// RabbitMQ exchange (default: pgx)
    #[cfg(feature = "rabbitmq")]
    #[arg(long)]
    pub exchange: Option<String>,
    /// RabbitMQ routing key (default: pgx.notify)
    #[cfg(feature = "rabbitmq")]
    #[arg(long)]
    pub routing_key: Option<String>,
    #[cfg(feature = "rabbitmq")]
    #[arg(long)]
    pub event_type: Option<String>,
}

pub async fn run(url: String, args: ExportArgs, use_tls: bool) -> Result<()> {
    // ── 1. Read query blocks ─────────────────────────────────────────────────
    let blocks = read_queries(&args)?;
    ensure_blocks(&blocks)?;
    validate_export_names(&args)?;
    let multi = blocks.len() > 1;
    // CSV/JSON have no sheet concept: writing only results[0] would
    // silently drop every later query in a multi-sheet .sql file.
    // Fail before connecting, like the ES/RabbitMQ/Iceberg paths do.
    if multi && matches!(args.format, OutputFormat::Csv | OutputFormat::Json) {
        anyhow::bail!(
            "CSV/JSON export supports only a single query ({} found); use Excel for multi-sheet files or split the .sql file",
            blocks.len()
        );
    }

    for (i, block) in blocks.iter().enumerate() {
        if multi {
            crate::println_or_exit!("{} {} «{}»", "▶ Query".cyan().bold(), i + 1, block.sheet);
        }
        crate::println_or_exit!("{} {}", "▶ SQL:".cyan().bold(), block.sql.trim().dimmed());
    }

    // ── 2. Connect ───────────────────────────────────────────────────────────
    let client = connect(&url, use_tls).await?;

    // ── 3. Iceberg export path (early return) ─────────────────────────────────
    #[cfg(feature = "iceberg")]
    if matches!(args.format, OutputFormat::Iceberg) {
        if blocks.len() > 1 {
            anyhow::bail!("Iceberg export supports only a single query; use --query or a .sql file with one statement");
        }
        let table_name = args
            .iceberg_table
            .as_deref()
            .context("--iceberg-table is required for iceberg format")?;
        let block = &blocks[0];
        // --limit used to be silently ignored on this path (and the ES /
        // RabbitMQ paths below); the capped stream stops reading at it.
        let (rows, truncated) = query_rows_capped(&client, block.sql.as_str(), args.limit)
            .await
            .with_context(|| format!("Query «{}» failed", block.sheet))?;
        if truncated {
            crate::println_or_exit!(
                "  {} stopped at --limit {}; more rows exist",
                "⚠".yellow(),
                args.limit
            );
        }
        if rows.is_empty() {
            match args.iceberg_mode.clone().unwrap_or(IcebergMode::Create) {
                IcebergMode::Append => {
                    crate::println_or_exit!(
                        "  {} Query returned no rows — nothing to append",
                        "ℹ".yellow()
                    );
                    return Ok(());
                }
                _ => anyhow::bail!("Query returned no rows — cannot create empty Iceberg table"),
            }
        }
        let row_count = rows.len();
        let col_count = rows[0].columns().len();
        crate::println_or_exit!(
            "  {} {} rows, {} columns",
            "✔ Fetched".green().bold(),
            row_count,
            col_count
        );
        export_to_iceberg(
            &rows,
            table_name,
            args.namespace.as_deref().unwrap_or("default"),
            args.warehouse_path
                .as_deref()
                .unwrap_or("./iceberg_warehouse"),
            &args.iceberg_mode.clone().unwrap_or(IcebergMode::Create),
            args.compression.as_deref().unwrap_or("snappy"),
        )
        .await?;
        crate::println_or_exit!(
            "  {} Written to Iceberg table «{}»",
            "✔".green().bold(),
            table_name
        );
        return Ok(());
    }

    // ── 3b. Elasticsearch export path (early return) ──────────────────────────
    #[cfg(feature = "elasticsearch")]
    if matches!(args.format, OutputFormat::Elasticsearch) {
        if blocks.len() > 1 {
            anyhow::bail!("Elasticsearch export supports only a single query; use --query or a .sql file with one statement");
        }
        let block = &blocks[0];
        export_to_elasticsearch(&client, &block.sql, &args).await?;
        return Ok(());
    }

    // ── 3c. RabbitMQ export path (early return) ───────────────────────────────
    #[cfg(feature = "rabbitmq")]
    if matches!(args.format, OutputFormat::Rabbitmq) {
        if blocks.len() > 1 {
            anyhow::bail!("RabbitMQ export supports only a single query; use --query or a .sql file with one statement");
        }
        let block = &blocks[0];
        export_to_rabbitmq(&client, &block.sql, &args).await?;
        return Ok(());
    }

    // ── 4. Execute all queries (file formats) ─────────────────────────────────
    let mut results: Vec<(String, RowSet)> = Vec::with_capacity(blocks.len());

    for block in &blocks {
        #[cfg(feature = "pretty")]
        let spinner = if args.progress {
            let pb = ProgressBar::new_spinner();
            pb.set_style(
                ProgressStyle::with_template("{spinner:.cyan} {msg}")
                    .expect("static template string always valid")
                    .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]),
            );
            pb.set_message(format!("Executing «{}»…", block.sheet));
            pb.enable_steady_tick(std::time::Duration::from_millis(80));
            Some(pb)
        } else {
            None
        };
        #[cfg(not(feature = "pretty"))]
        if args.progress {
            crate::eprintln_quiet!("Executing «{}»…", block.sheet);
        }

        let t0 = Instant::now();
        // Stream into the RowSet with --limit enforced while reading, not
        // after collecting the whole result into memory.
        let (rowset, truncated) = query_rowset_capped(&client, block.sql.as_str(), args.limit)
            .await
            .with_context(|| format!("Query «{}» failed", block.sheet))?;

        let elapsed = t0.elapsed();

        #[cfg(feature = "pretty")]
        if let Some(pb) = &spinner {
            pb.finish_and_clear();
        }

        if rowset.rows.is_empty() {
            // Keep the empty result: skipping it made a zero-row export
            // exit 0 with no file at all (a script then reads yesterday's
            // stale output as today's), and silently dropped the sheet
            // from multi-sheet Excel files. The writers render it as
            // `[]` (JSON), an empty/header-only file (CSV), or an empty
            // sheet (Excel).
            crate::println_or_exit!("  {} «{}» — no rows returned", "⚠".yellow(), block.sheet);
            results.push((block.sheet.clone(), rowset));
            continue;
        }

        crate::println_or_exit!(
            "  {} {} rows in {:.3}s  columns: {}{}",
            "✔ Fetched".green().bold(),
            rowset.rows.len().to_string().yellow(),
            elapsed.as_secs_f64(),
            rowset.columns.len().to_string().cyan(),
            if truncated {
                format!(" (stopped at --limit {}; more rows exist)", args.limit)
            } else {
                String::new()
            },
        );

        results.push((block.sheet.clone(), rowset));
    }

    // ── 4. Output ────────────────────────────────────────────────────────────
    let out_path = resolve_output_path(&args)?;

    match args.format {
        #[cfg(feature = "excel")]
        OutputFormat::Excel => {
            let refs: Vec<(&str, &RowSet)> = results.iter().map(|(n, r)| (n.as_str(), r)).collect();
            write_excel(
                &refs,
                &out_path,
                args.freeze_header.unwrap_or(true),
                args.autofit.unwrap_or(true),
                args.stripe.unwrap_or(true),
            )?;
        }
        OutputFormat::Csv => {
            let (_, rowset) = &results[0];
            write_csv(rowset, &out_path)?;
        }
        OutputFormat::Json => {
            let (_, rowset) = &results[0];
            write_json(rowset, &out_path)?;
        }
        #[cfg(feature = "elasticsearch")]
        OutputFormat::Elasticsearch => unreachable!(), // handled before output
        #[cfg(feature = "rabbitmq")]
        OutputFormat::Rabbitmq => unreachable!(), // handled before output
        #[cfg(feature = "iceberg")]
        OutputFormat::Iceberg => unreachable!(), // handled before output
    }

    if multi && results.len() > 1 {
        crate::println_or_exit!(
            "{} {} queries, {} sheets",
            "✔ Saved:".green().bold(),
            results.len(),
            results.len(),
        );
    }
    crate::println_or_exit!("  {}", out_path.display().to_string().underline());

    Ok(())
}

// ── Helpers ──────────────────────────────────────────────────────────────────

/// An empty/comment-only .sql file parses to zero blocks; exporting
/// that used to print "nothing to export" and exit 0 with no file.
fn ensure_blocks(blocks: &[QueryBlock]) -> Result<()> {
    if blocks.is_empty() {
        anyhow::bail!("No queries found — the SQL input is empty");
    }
    // `--query ''` parses as one block with empty SQL, which
    // PostgreSQL answers with no error and no rows: the export then
    // wrote an empty file and exited 0.
    for block in blocks {
        crate::utils::validate_sql_not_empty(&block.sql)?;
    }
    Ok(())
}

/// Reject empty destination names for the chosen format before
/// connecting: `--exchange ''` is AMQP's default exchange (publishes
/// reroute to the queue named by the routing key), `--index ''` /
/// `--iceberg-table ''` fail only after the query has run, and
/// `--id-field ''` silently falls back to generated ids. Names for
/// other formats are ignored, as before.
fn validate_export_names(args: &ExportArgs) -> Result<()> {
    // Format-specific flags for a format that was not selected used to
    // be silently ignored: `export -m csv --index orders` wrote a CSV
    // file while the operator believed rows went to Elasticsearch.
    // Only flags with no env source are checked — ES_URL/AMQP_URL may
    // be set globally for other commands and must not break file
    // exports. Format-specific flags are Option (defaults live in
    // help and at the use points) so an explicit value for an
    // unselected format is distinguishable from the default:
    // `export -m csv --exchange prod` wrote a CSV while the operator
    // believed rows were published to that exchange.
    // Excel-only flags likewise: `--sheet`/`--freeze-header` with
    // -m csv named a worksheet that never exists. On builds without
    // the excel feature there is no Excel format at all, so these
    // flags are always orphans there.
    #[cfg(feature = "excel")]
    let excel_selected = matches!(args.format, OutputFormat::Excel);
    #[cfg(not(feature = "excel"))]
    let excel_selected = false;
    if !excel_selected {
        for (flag, set) in [
            ("--sheet", args.sheet.is_some()),
            ("--freeze-header", args.freeze_header.is_some()),
            ("--autofit", args.autofit.is_some()),
            ("--stripe", args.stripe.is_some()),
        ] {
            if set {
                anyhow::bail!("{flag} only applies to -m excel; remove it or select that format");
            }
        }
    }
    #[cfg(feature = "elasticsearch")]
    if !matches!(args.format, OutputFormat::Elasticsearch) {
        for (flag, set) in [
            ("--index", args.index.is_some()),
            ("--id-field", args.id_field.is_some()),
            ("--es-batch-size", args.es_batch_size.is_some()),
        ] {
            if set {
                anyhow::bail!(
                    "{flag} only applies to -m elasticsearch; remove it or select that format"
                );
            }
        }
    }
    #[cfg(feature = "rabbitmq")]
    if !matches!(args.format, OutputFormat::Rabbitmq) {
        for (flag, set) in [
            ("--event-type", args.event_type.is_some()),
            ("--exchange", args.exchange.is_some()),
            ("--routing-key", args.routing_key.is_some()),
        ] {
            if set {
                anyhow::bail!(
                    "{flag} only applies to -m rabbitmq; remove it or select that format"
                );
            }
        }
    }
    #[cfg(feature = "iceberg")]
    if !matches!(args.format, OutputFormat::Iceberg) {
        for (flag, set) in [
            ("--iceberg-table", args.iceberg_table.is_some()),
            ("--warehouse-path", args.warehouse_path.is_some()),
            ("--namespace", args.namespace.is_some()),
            ("--iceberg-mode", args.iceberg_mode.is_some()),
            ("--compression", args.compression.is_some()),
        ] {
            if set {
                anyhow::bail!("{flag} only applies to -m iceberg; remove it or select that format");
            }
        }
    }
    // -o names a file; the sink formats never write one, so the path
    // was silently dropped and no file appeared where expected.
    let file_format = match args.format {
        #[cfg(feature = "excel")]
        OutputFormat::Excel => true,
        OutputFormat::Csv | OutputFormat::Json => true,
        #[cfg(feature = "elasticsearch")]
        OutputFormat::Elasticsearch => false,
        #[cfg(feature = "rabbitmq")]
        OutputFormat::Rabbitmq => false,
        #[cfg(feature = "iceberg")]
        OutputFormat::Iceberg => false,
    };
    if !file_format && args.output.is_some() {
        anyhow::bail!("-o/--output only applies to file formats (excel/csv/json); this format writes to its sink, not a file");
    }
    match args.format {
        #[cfg(feature = "excel")]
        OutputFormat::Excel => {
            crate::utils::validate_destination_name("--sheet", args.sheet.as_deref())?
        }
        #[cfg(feature = "elasticsearch")]
        OutputFormat::Elasticsearch => {
            crate::utils::validate_destination_name("--index", args.index.as_deref())?;
            crate::utils::validate_id_field(args.id_field.as_deref())?;
            crate::utils::validate_batch_threshold(
                "--es-batch-size",
                args.es_batch_size.unwrap_or(500) as u64,
            )?;
        }
        #[cfg(feature = "rabbitmq")]
        OutputFormat::Rabbitmq => {
            crate::utils::validate_destination_name("--exchange", args.exchange.as_deref())?;
            crate::utils::validate_destination_name("--routing-key", args.routing_key.as_deref())?
        }
        #[cfg(feature = "iceberg")]
        OutputFormat::Iceberg => {
            crate::utils::validate_destination_name(
                "--iceberg-table",
                args.iceberg_table.as_deref(),
            )?;
            crate::utils::validate_destination_name("--namespace", args.namespace.as_deref())?;
            crate::utils::validate_destination_name(
                "--warehouse-path",
                args.warehouse_path.as_deref(),
            )?;
            crate::utils::validate_destination_name("--compression", args.compression.as_deref())?;
        }
        OutputFormat::Csv | OutputFormat::Json => {}
    }
    Ok(())
}

/// Parse `--query` or `--file` into a list of `(sheet_name, sql)` blocks.
fn read_queries(args: &ExportArgs) -> Result<Vec<QueryBlock>> {
    let sheet = args.sheet.as_deref().unwrap_or("Query Result");
    if let Some(ref q) = args.query {
        return Ok(vec![QueryBlock {
            sheet: sheet.to_owned(),
            sql: q.clone(),
        }]);
    }
    if let Some(ref path) = args.file {
        let content = crate::utils::fs::read_text_capped(path, crate::utils::fs::OPERATOR_FILE_CAP)
            .with_context(|| format!("Cannot read SQL file: {}", path.display()))?;
        return Ok(parse_sql_file(&content, sheet));
    }
    anyhow::bail!("Provide --query or --file");
}

/// Split SQL file content by `-- sheet:` annotation lines.
/// Lines matching `-- sheet: Name` start a new query block.
/// Content before the first annotation uses the default sheet name.
fn parse_sql_file(content: &str, default_sheet: &str) -> Vec<QueryBlock> {
    let mut blocks: Vec<QueryBlock> = Vec::new();

    for line in content.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("-- sheet:") {
            let name = rest.trim();
            let sheet = if name.is_empty() {
                default_sheet.to_owned()
            } else {
                name.to_owned()
            };
            blocks.push(QueryBlock {
                sheet,
                sql: String::new(),
            });
        } else if let Some(last) = blocks.last_mut() {
            if !last.sql.is_empty() {
                last.sql.push('\n');
            }
            last.sql.push_str(line);
        }
    }

    // If no annotation was found, treat the whole file as one block
    if blocks.is_empty() {
        blocks.push(QueryBlock {
            sheet: default_sheet.to_owned(),
            sql: content.to_owned(),
        });
    }

    // Discard empty blocks
    blocks.retain(|b| !b.sql.trim().is_empty());

    blocks
}

// ── Elasticsearch export ─────────────────────────────────────────────────────

/// Run the query and bulk-index every row into Elasticsearch.
#[cfg(feature = "elasticsearch")]
async fn export_to_elasticsearch(
    pg_client: &tokio_postgres::Client,
    sql: &str,
    args: &ExportArgs,
) -> Result<()> {
    use crate::downstream::bulk::BulkBuffer;
    use crate::utils::format::pg_cell_to_json;
    use futures::TryStreamExt;

    // Stream row by row (honouring --limit) instead of collecting the
    // whole result before indexing the first document.
    let params: [&(dyn tokio_postgres::types::ToSql + Sync); 0] = [];
    let stream = pg_client
        .query_raw(sql, params)
        .await
        .with_context(|| "Query failed")?;
    futures::pin_mut!(stream);

    let es_url = args
        .es_url
        .as_deref()
        .unwrap_or("http://localhost:9200")
        .trim_end_matches('/')
        .to_string();
    let index = args.index.as_deref().unwrap_or("pgx");
    let client = crate::utils::tls::http_client(std::time::Duration::from_secs(30))?;
    let bulk_buffer = BulkBuffer::new(client, es_url, args.es_batch_size.unwrap_or(500));

    let mut indexed = 0usize;
    let mut truncated = false;
    while let Some(row) = stream.try_next().await.with_context(|| "Query failed")? {
        if args.limit != 0 && indexed >= args.limit {
            truncated = true;
            break;
        }
        let col_count = row.columns().len();
        let doc: serde_json::Map<String, serde_json::Value> = (0..col_count)
            .map(|i| (row.columns()[i].name().to_owned(), pg_cell_to_json(&row, i)))
            .collect();
        let doc = serde_json::Value::Object(doc);

        let doc_id = args.id_field.as_deref().and_then(|idf| {
            doc.get(idf).and_then(|v| match v {
                serde_json::Value::String(s) => Some(s.clone()),
                serde_json::Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
        });

        bulk_buffer.push(index, doc_id.as_deref(), &doc).await?;
        indexed += 1;
    }

    bulk_buffer.flush().await?;

    if indexed == 0 {
        crate::println_or_exit!(
            "  {} Query returned no rows — nothing to index",
            "ℹ".yellow()
        );
        return Ok(());
    }
    crate::println_or_exit!(
        "  {} {} documents indexed into «{}»{}",
        "✔ Indexed".green().bold(),
        indexed.to_string().yellow(),
        index,
        if truncated {
            format!(" (stopped at --limit {}; more rows exist)", args.limit)
        } else {
            String::new()
        }
    );
    Ok(())
}

// ── RabbitMQ export ──────────────────────────────────────────────────────────

/// Run the query and publish every row as an AMQP message.
/// With `--event-type` each message is wrapped as a ContractMessage
/// (`{meta:{event_type},data:{row}}`) so the `consume` pipeline can run in
/// contract mode against the exact same queue as the incremental trigger path.
#[cfg(feature = "rabbitmq")]
async fn export_to_rabbitmq(
    pg_client: &tokio_postgres::Client,
    sql: &str,
    args: &ExportArgs,
) -> Result<()> {
    use crate::downstream::delivery::rabbitmq::Rabbitmq;
    use crate::utils::format::pg_cell_to_json;
    use futures::TryStreamExt;
    use serde_json::{json, Value};

    let params: [&(dyn tokio_postgres::types::ToSql + Sync); 0] = [];
    let stream = pg_client
        .query_raw(sql, params)
        .await
        .with_context(|| "Query failed")?;
    futures::pin_mut!(stream);

    let amqp_url = args
        .amqp_url
        .as_deref()
        .unwrap_or("amqp://guest:guest@localhost:5672/%2F");
    let rabbitmq = Rabbitmq::connect(amqp_url).await?;
    let exchange = args.exchange.as_deref().unwrap_or("pgx");
    let routing_key = args.routing_key.as_deref().unwrap_or("pgx.notify");
    rabbitmq.declare_exchange(exchange).await?;

    let mut published = 0usize;
    let mut truncated = false;
    while let Some(row) = stream.try_next().await.with_context(|| "Query failed")? {
        if args.limit != 0 && published >= args.limit {
            truncated = true;
            break;
        }
        let col_count = row.columns().len();
        let doc: serde_json::Map<String, Value> = (0..col_count)
            .map(|i| (row.columns()[i].name().to_owned(), pg_cell_to_json(&row, i)))
            .collect();

        let body = match &args.event_type {
            Some(event_type) => serde_json::to_vec(&json!({
                "meta": { "event_type": event_type, "schema_version": "1" },
                "data": Value::Object(doc),
            }))?,
            None => serde_json::to_vec(&Value::Object(doc))?,
        };

        rabbitmq.publish(exchange, routing_key, &[], &body).await?;
        published += 1;
    }

    if published == 0 {
        crate::println_or_exit!(
            "  {} Query returned no rows — nothing to publish",
            "ℹ".yellow()
        );
        return Ok(());
    }
    crate::println_or_exit!(
        "  {} {} messages published to «{}» / {}{}",
        "✔ Published".green().bold(),
        published.to_string().yellow(),
        exchange,
        routing_key,
        if truncated {
            format!(" (stopped at --limit {}; more rows exist)", args.limit)
        } else {
            String::new()
        }
    );
    Ok(())
}

// ── Iceberg export ───────────────────────────────────────────────────────────

#[cfg(feature = "iceberg")]
fn pg_type_to_arrow(col_type: &str) -> DataType {
    match col_type {
        "bool" => DataType::Boolean,
        "int2" => DataType::Int16,
        "int4" => DataType::Int32,
        "int8" | "oid" => DataType::Int64,
        "float4" => DataType::Float32,
        "float8" => DataType::Float64,
        "numeric" => DataType::Utf8,
        "date" => DataType::Date32,
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        _ => DataType::Utf8,
    }
}

#[cfg(feature = "iceberg")]
fn make_builder(dt: &DataType, num_rows: usize) -> Box<dyn ArrayBuilder> {
    let capacity = num_rows.max(1);
    match dt {
        DataType::Boolean => Box::new(BooleanBuilder::with_capacity(capacity)),
        DataType::Int16 => Box::new(Int16Builder::with_capacity(capacity)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(capacity)),
        DataType::Float32 => Box::new(Float32Builder::with_capacity(capacity)),
        DataType::Float64 => Box::new(Float64Builder::with_capacity(capacity)),
        DataType::Date32 => Box::new(Date32Builder::with_capacity(capacity)),
        DataType::Timestamp(..) => Box::new(TimestampMicrosecondBuilder::with_capacity(capacity)),
        DataType::Binary => Box::new(BinaryBuilder::with_capacity(capacity, capacity * 32)),
        _ => Box::new(StringBuilder::with_capacity(capacity, capacity * 32)),
    }
}

#[cfg(feature = "iceberg")]
fn append_cell(
    builder: &mut Box<dyn ArrayBuilder>,
    col_type: &str,
    row: &tokio_postgres::Row,
    idx: usize,
) {
    use chrono::Datelike;

    macro_rules! get {
        ($builder:ident, $rust:ty, $arrow:ty) => {{
            let b = builder
                .as_any_mut()
                .downcast_mut::<$arrow>()
                .expect("builder type matches pg_type_to_arrow");
            match row.try_get::<_, Option<$rust>>(idx) {
                Ok(Some(v)) => b.append_value(v),
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type, idx, error = %e, "Column decode failed — storing null");
                    b.append_null();
                }
            }
        }};
    }

    match col_type {
        "bool" => get!(builder, bool, BooleanBuilder),
        "int2" => get!(builder, i16, Int16Builder),
        "int4" => get!(builder, i32, Int32Builder),
        "int8" => get!(builder, i64, Int64Builder),
        "oid" => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .expect("oid maps to Int64 in pg_type_to_arrow");
            match row.try_get::<_, Option<u32>>(idx) {
                Ok(Some(v)) => b.append_value(v as i64),
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type = "oid", idx, error = %e, "Column decode failed — storing null");
                    b.append_null();
                }
            }
        }
        "float4" => get!(builder, f32, Float32Builder),
        "float8" => get!(builder, f64, Float64Builder),
        "numeric" => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .expect("numeric maps to Utf8 in pg_type_to_arrow");
            match row.try_get::<_, Option<String>>(idx) {
                Ok(Some(v)) => b.append_value(&v),
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type = "numeric", idx, error = %e, "Failed to decode numeric — storing null");
                    b.append_null();
                }
            }
        }
        "date" => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<Date32Builder>()
                .expect("date maps to Date32 in pg_type_to_arrow");
            match row.try_get::<_, Option<chrono::NaiveDate>>(idx) {
                Ok(Some(v)) => {
                    let days = v.num_days_from_ce() - 719_163;
                    b.append_value(days);
                }
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type = "date", idx, error = %e, "Column decode failed — storing null");
                    b.append_null();
                }
            }
        }
        "timestamp" => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<TimestampMicrosecondBuilder>()
                .expect("timestamp maps to TimestampMicrosecond in pg_type_to_arrow");
            match row.try_get::<_, Option<chrono::NaiveDateTime>>(idx) {
                Ok(Some(v)) => {
                    let micros = v.and_utc().timestamp_micros();
                    b.append_value(micros);
                }
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::debug!(col_type = "timestamp", idx, error = %e, "NaiveDateTime failed, trying timestamptz fallback");
                    match row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(idx) {
                        Ok(Some(v)) => b.append_value(v.timestamp_micros()),
                        Ok(None) => b.append_null(),
                        Err(e2) => {
                            tracing::warn!(col_type = "timestamp", idx, error = %e2, "Both timestamp decodings failed — storing null");
                            b.append_null();
                        }
                    }
                }
            }
        }
        "timestamptz" => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<TimestampMicrosecondBuilder>()
                .expect("timestamptz maps to TimestampMicrosecond in pg_type_to_arrow");
            match row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(idx) {
                Ok(Some(v)) => b.append_value(v.timestamp_micros()),
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type = "timestamptz", idx, error = %e, "Column decode failed — storing null");
                    b.append_null();
                }
            }
        }
        _ => {
            let b = builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .expect("fallback type maps to Utf8 in pg_type_to_arrow");
            match row.try_get::<_, Option<String>>(idx) {
                Ok(Some(v)) => b.append_value(&v),
                Ok(None) => b.append_null(),
                Err(e) => {
                    tracing::warn!(col_type, idx, error = %e, "Column decode failed — storing null");
                    b.append_null();
                }
            }
        }
    }
}

#[cfg(feature = "iceberg")]
async fn export_to_iceberg(
    rows: &[tokio_postgres::Row],
    table_name: &str,
    namespace: &str,
    warehouse_path: &str,
    mode: &IcebergMode,
    compression: &str,
) -> Result<()> {
    use iceberg::arrow::{arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema};
    use iceberg::spec::{DataFileFormat, FormatVersion};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, TableCreation, TableIdent};
    use parquet::basic::{Compression as ParquetCompression, ZstdLevel};
    use parquet::file::properties::WriterProperties;

    crate::utils::validate_parquet_compression(compression)?;
    let num_rows = rows.len();

    // 1. Extract column names and PG types from the first row.
    let columns: Vec<(String, String)> = rows[0]
        .columns()
        .iter()
        .map(|c| (c.name().to_owned(), c.type_().name().to_owned()))
        .collect();

    // 2. Build Arrow schema.
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, pg_type)| Field::new(name, pg_type_to_arrow(pg_type), true))
        .collect();
    let arrow_schema = Schema::new(fields);

    // 3. Convert to Iceberg schema (auto-assigns field IDs) and back,
    //    which embeds PARQUET:field_id metadata required by the writer pipeline.
    let iceberg_schema = arrow_schema_to_schema_auto_assign_ids(&arrow_schema)
        .context("Failed to convert Arrow schema to Iceberg schema")?;
    let id_arrow_schema = Arc::new(
        schema_to_arrow_schema(&iceberg_schema)
            .context("Failed to convert Iceberg schema back to Arrow schema")?,
    );

    // 4. Build typed Arrow arrays from rows.
    let mut builders: Vec<Box<dyn ArrayBuilder>> = columns
        .iter()
        .map(|(_, pg_type)| make_builder(&pg_type_to_arrow(pg_type), num_rows))
        .collect();

    for row in rows {
        for (i, (_, pg_type)) in columns.iter().enumerate() {
            append_cell(&mut builders[i], pg_type, row, i);
        }
    }

    let arrays: Vec<ArrayRef> = builders.into_iter().map(|mut b| b.finish()).collect();

    let batch = RecordBatch::try_new(Arc::clone(&id_arrow_schema), arrays)
        .context("Failed to create RecordBatch")?;

    // 5. Iceberg catalog via the shared builder, which guarantees
    // files land on disk (see utils::iceberg_catalog).
    let catalog = crate::utils::iceberg_catalog::local_catalog(warehouse_path).await?;

    let table_ident = TableIdent::from_strs([namespace, table_name])?;
    // Serialize with any replicate sink writing the same table.
    let _table_lock =
        crate::utils::iceberg_catalog::lock_table(warehouse_path, &table_ident).await?;
    let ns_ident = table_ident.namespace().clone();

    // 6. Create or load table based on mode.
    if !catalog.namespace_exists(&ns_ident).await? {
        catalog
            .create_namespace(&ns_ident, std::collections::HashMap::new())
            .await
            .context("Failed to create namespace")?;
    }

    // Fresh catalog over an existing warehouse: re-register the table
    // a previous run wrote, or Create/Append/Replace all decide on a
    // table_exists that is always false.
    crate::utils::iceberg_catalog::register_existing(&catalog, warehouse_path, &table_ident)
        .await?;
    let table_exists = catalog.table_exists(&table_ident).await?;

    let iceberg_table = match mode {
        IcebergMode::Create => {
            if table_exists {
                anyhow::bail!("Iceberg table «{namespace}.{table_name}» already exists");
            }
            let table_creation = TableCreation {
                name: table_name.to_string(),
                location: None,
                schema: iceberg_schema,
                partition_spec: None,
                sort_order: None,
                properties: std::collections::HashMap::new(),
                format_version: FormatVersion::V2,
            };
            catalog
                .create_table(&ns_ident, table_creation)
                .await
                .context("Failed to create Iceberg table")?
        }
        IcebergMode::Append => {
            if table_exists {
                catalog.load_table(&table_ident).await?
            } else {
                let table_creation = TableCreation {
                    name: table_name.to_string(),
                    location: None,
                    schema: iceberg_schema,
                    partition_spec: None,
                    sort_order: None,
                    properties: std::collections::HashMap::new(),
                    format_version: FormatVersion::V2,
                };
                catalog
                    .create_table(&ns_ident, table_creation)
                    .await
                    .context("Failed to create Iceberg table")?
            }
        }
        IcebergMode::Replace => {
            let table_creation = TableCreation {
                name: table_name.to_string(),
                location: None,
                schema: iceberg_schema,
                partition_spec: None,
                sort_order: None,
                properties: std::collections::HashMap::new(),
                format_version: FormatVersion::V2,
            };
            // drop_table alone only forgets the registry entry; the
            // old metadata files would resurrect the old table on
            // the next register_existing. replace_table deletes the
            // table directory too (lock held above).
            crate::utils::iceberg_catalog::replace_table(
                &catalog,
                warehouse_path,
                &table_ident,
                table_creation,
            )
            .await?
        }
    };

    // 7. Build writer pipeline.
    let location_generator = DefaultLocationGenerator::new(iceberg_table.metadata().clone())
        .context("Failed to create location generator")?;
    // Unique suffix per run: the generator sequence restarts at 00000,
    // colliding with files an earlier append already committed.
    let file_name_generator = DefaultFileNameGenerator::new(
        table_name.to_string(),
        Some(uuid::Uuid::new_v4().to_string()),
        DataFileFormat::Parquet,
    );

    let writer_props = match compression {
        "zstd" => WriterProperties::builder()
            .set_compression(ParquetCompression::ZSTD(
                ZstdLevel::try_new(3).unwrap_or_default(),
            ))
            .build(),
        "none" | "uncompressed" => WriterProperties::builder()
            .set_compression(ParquetCompression::UNCOMPRESSED)
            .build(),
        _ => WriterProperties::builder()
            .set_compression(ParquetCompression::SNAPPY)
            .build(),
    };

    let parquet_writer_builder = ParquetWriterBuilder::new(
        writer_props,
        iceberg_table.metadata().current_schema().clone(),
    );

    let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer_builder,
        iceberg_table.file_io().clone(),
        location_generator.clone(),
        file_name_generator.clone(),
    );

    let data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder);

    let mut writer = data_file_writer_builder.build(None).await?;
    writer.write(batch).await?;
    let data_files = writer.close().await?;

    // 8. Commit.
    let tx = Transaction::new(&iceberg_table);
    let action = tx.fast_append().add_data_files(data_files);
    let tx = action.apply(tx)?;
    let _ = tx.commit(&catalog).await?;
    // Same durability gap as the replicate sink: the crate does not
    // fsync the metadata JSON or directories.
    crate::utils::iceberg_catalog::sync_table(warehouse_path, &table_ident)?;

    Ok(())
}

fn resolve_output_path(args: &ExportArgs) -> Result<PathBuf> {
    if let Some(ref p) = args.output {
        return Ok(p.clone());
    }

    let ext = match args.format {
        #[cfg(feature = "excel")]
        OutputFormat::Excel => "xlsx",
        OutputFormat::Csv => "csv",
        OutputFormat::Json => "json",
        #[cfg(feature = "elasticsearch")]
        OutputFormat::Elasticsearch => unreachable!(), // handled before output
        #[cfg(feature = "rabbitmq")]
        OutputFormat::Rabbitmq => unreachable!(), // handled before output
        #[cfg(feature = "iceberg")]
        OutputFormat::Iceberg => unreachable!(), // handled before output
    };

    let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    Ok(PathBuf::from(format!("export_{ts}.{ext}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_sheet_sql_file_parses_all_blocks() {
        // The CSV/JSON guard in run() keys off this count: a two-sheet
        // file must be seen as multi so the second query is not
        // silently dropped by the results[0] file writers.
        let blocks = parse_sql_file(
            "-- sheet: Users\nSELECT 1;\n-- sheet: Orders\nSELECT 2;\n",
            "Query Result",
        );
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].sheet, "Users");
        assert_eq!(blocks[1].sheet, "Orders");
    }

    #[test]
    fn empty_sql_input_is_an_error_not_a_silent_noop() {
        // Zero blocks (empty/comment-only file) must fail loudly;
        // a zero-row *result* is different — it is kept and written
        // as an empty file/sheet by the writers.
        assert!(ensure_blocks(&parse_sql_file("", "Sheet")).is_err());
        assert!(ensure_blocks(&parse_sql_file("-- sheet: Empty\n", "Sheet")).is_err());
        assert!(ensure_blocks(&parse_sql_file("SELECT 1;", "Sheet")).is_ok());
        // `--query ''` is one block with empty SQL, not zero blocks.
        let empty_query = vec![QueryBlock {
            sheet: "Sheet".into(),
            sql: "  ".into(),
        }];
        assert!(ensure_blocks(&empty_query).is_err());
    }

    #[test]
    fn empty_export_destination_names_fail_before_connecting() {
        use clap::Parser;
        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            args: ExportArgs,
        }
        let parse = |argv: &[&str]| Wrapper::try_parse_from(argv).unwrap().args;
        // Default (file) format with no format-specific flags: fine.
        assert!(validate_export_names(&parse(&["pgx-export", "-q", "SELECT 1"])).is_ok());
        #[cfg(feature = "rabbitmq")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "rabbitmq",
                "--exchange",
                "",
            ]);
            let err = validate_export_names(&args).unwrap_err().to_string();
            assert!(err.contains("--exchange"), "{err}");
        }
        #[cfg(feature = "elasticsearch")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "elasticsearch",
                "--index",
                "",
            ]);
            assert!(validate_export_names(&args).is_err());
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "elasticsearch",
                "--id-field",
                "",
            ]);
            assert!(validate_export_names(&args).is_err());
            // Zero batch size flushes one _bulk request per document.
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "elasticsearch",
                "--es-batch-size",
                "0",
            ]);
            let err = validate_export_names(&args).unwrap_err().to_string();
            assert!(err.contains("--es-batch-size"), "{err}");
        }
        #[cfg(feature = "iceberg")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "iceberg",
                "--iceberg-table",
                "",
            ]);
            assert!(validate_export_names(&args).is_err());
        }
    }

    #[test]
    fn orphaned_format_flags_fail_instead_of_being_ignored() {
        use clap::Parser;
        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            args: ExportArgs,
        }
        let parse = |argv: &[&str]| Wrapper::try_parse_from(argv).unwrap().args;
        // Sink-format flag with a file format: rows would go to the
        // file, not the sink the flag names.
        #[cfg(feature = "elasticsearch")]
        for flag in ["--index", "--id-field"] {
            let args = parse(&["pgx-export", "-q", "SELECT 1", "-m", "csv", flag, "x"]);
            let err = validate_export_names(&args).unwrap_err().to_string();
            assert!(err.contains(flag), "{err}");
            // Same flag with its own format: fine.
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "elasticsearch",
                flag,
                "x",
            ]);
            assert!(validate_export_names(&args).is_ok());
        }
        #[cfg(feature = "rabbitmq")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "csv",
                "--event-type",
                "x",
            ]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains("--event-type"));
        }
        #[cfg(feature = "iceberg")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "csv",
                "--iceberg-table",
                "x",
            ]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains("--iceberg-table"));
        }
        // Default-valued destination flags are Option now, so an
        // explicit value for an unselected format is an orphan too.
        #[cfg(feature = "elasticsearch")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "csv",
                "--es-batch-size",
                "10",
            ]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains("--es-batch-size"));
        }
        #[cfg(feature = "rabbitmq")]
        for flag in ["--exchange", "--routing-key"] {
            let args = parse(&["pgx-export", "-q", "SELECT 1", "-m", "csv", flag, "prod"]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains(flag));
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "rabbitmq",
                flag,
                "prod",
            ]);
            assert!(validate_export_names(&args).is_ok());
        }
        #[cfg(feature = "iceberg")]
        for (flag, value) in [
            ("--warehouse-path", "./wh"),
            ("--namespace", "prod"),
            ("--iceberg-mode", "append"),
            ("--compression", "zstd"),
        ] {
            let args = parse(&["pgx-export", "-q", "SELECT 1", "-m", "csv", flag, value]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains(flag));
        }
        // Excel-only flags with a non-Excel format name a worksheet
        // that never exists; the toggles also used to be impossible
        // to turn off (SetTrue with default true).
        for argv_flag in [
            vec!["--sheet", "Orders"],
            vec!["--freeze-header=false"],
            vec!["--autofit"],
            vec!["--stripe=false"],
        ] {
            let flag = argv_flag[0].split('=').next().unwrap();
            let mut argv = vec!["pgx-export", "-q", "SELECT 1", "-m", "csv"];
            argv.extend(argv_flag);
            let args = parse(&argv);
            assert!(
                validate_export_names(&args)
                    .unwrap_err()
                    .to_string()
                    .contains(flag),
                "{flag}"
            );
        }
        #[cfg(feature = "excel")]
        {
            // Same flags with Excel: fine, and =false really parses.
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "excel",
                "--sheet",
                "Orders",
                "--freeze-header=false",
                "--autofit",
            ]);
            assert!(validate_export_names(&args).is_ok());
            assert_eq!(args.freeze_header, Some(false));
            assert_eq!(args.autofit, Some(true));
            assert_eq!(args.stripe, None);
        }
        // --progress defaults on but can finally be turned off.
        let args = parse(&["pgx-export", "-q", "SELECT 1", "-m", "csv"]);
        assert!(args.progress);
        let args = parse(&[
            "pgx-export",
            "-q",
            "SELECT 1",
            "-m",
            "csv",
            "--progress=false",
        ]);
        assert!(!args.progress);
        // -o with a sink format: no file is ever written there.
        #[cfg(feature = "elasticsearch")]
        {
            let args = parse(&[
                "pgx-export",
                "-q",
                "SELECT 1",
                "-m",
                "elasticsearch",
                "-o",
                "out.csv",
            ]);
            assert!(validate_export_names(&args)
                .unwrap_err()
                .to_string()
                .contains("--output"));
        }
        // -o with a file format: fine.
        let args = parse(&["pgx-export", "-q", "SELECT 1", "-m", "csv", "-o", "out.csv"]);
        assert!(validate_export_names(&args).is_ok());
    }

    #[test]
    fn export_without_format_flag_parses() {
        // Regression: the default format must be a value this build
        // actually offers. With excel out of the default features,
        // default_value = "excel" made bare `pgx export -q ...`
        // exit 2 before doing anything.
        use clap::Parser;
        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            args: ExportArgs,
        }
        let parsed = Wrapper::try_parse_from(["pgx-export", "-q", "SELECT 1"])
            .expect("export without -m must parse on every feature set");
        #[cfg(feature = "excel")]
        assert!(matches!(parsed.args.format, OutputFormat::Excel));
        #[cfg(not(feature = "excel"))]
        assert!(matches!(parsed.args.format, OutputFormat::Csv));
    }
}
