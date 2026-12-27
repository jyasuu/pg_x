use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use std::collections::HashMap;
use std::path::PathBuf;

use crate::graphql::{executor, pool::QueryConn, query::QueryLoader, schema::SchemaRegistry};
use crate::utils::config::{Config, ResolverConfig};
use crate::utils::db::connect;

#[derive(Args)]
pub struct GraphqlArgs {
    #[command(subcommand)]
    pub command: GraphqlCommand,
}

#[derive(Subcommand)]
pub enum GraphqlCommand {
    /// Dry-run validation of schema, resolvers, and query files
    Validate(ValidateArgs),
    /// Execute a named query and print the assembled JSON
    Run(RunArgs),
}

#[derive(Args)]
pub struct ValidateArgs {
    /// Path to a directory with .graphql type definition files
    #[arg(long, default_value = "~/.pgx/schema")]
    pub schema_dir: Option<String>,
}

#[derive(Args)]
pub struct RunArgs {
    /// Name of the query to run (without .graphql extension)
    pub query_name: String,
    /// Variables in KEY=VALUE format
    #[arg(short = 'V', long = "var", value_parser = parse_var)]
    pub vars: Vec<(String, String)>,
    /// Max resolver recursion depth (default 8)
    #[arg(long, default_value_t = 8)]
    pub max_depth: u32,
    /// Print compact JSON (no pretty-print)
    #[arg(long, default_value_t = false)]
    pub compact: bool,
    /// Output JSON to file instead of stdout
    #[arg(short = 'o', long)]
    pub output: Option<PathBuf>,
}

fn parse_var(s: &str) -> Result<(String, String)> {
    let pos = s
        .find('=')
        .filter(|&pos| pos > 0)
        .ok_or_else(|| anyhow::anyhow!("Invalid variable format: use KEY=VALUE"))?;
    let key = &s[..pos];
    // A key with whitespace can never match a `$name` reference, so it
    // would be silently ignored while the query runs without it.
    if key.trim() != key || key.chars().any(char::is_whitespace) {
        anyhow::bail!("Invalid variable name '{key}': use KEY=VALUE without spaces");
    }
    Ok((key.to_string(), s[pos + 1..].to_string()))
}

/// Duplicate `--var` keys used to silently keep the last value, so a
/// typo'd second assignment changed the query inputs with no signal.
/// Fail naming the key (never the value, which may be a secret).
fn build_variables(vars: &[(String, String)]) -> Result<HashMap<String, serde_json::Value>> {
    let mut variables = HashMap::new();
    for (k, v) in vars {
        if variables
            .insert(k.clone(), serde_json::Value::String(v.clone()))
            .is_some()
        {
            anyhow::bail!("duplicate --var '{k}': pass each variable once");
        }
    }
    Ok(variables)
}

pub async fn run(
    url: String,
    args: GraphqlArgs,
    conn_name: Option<&str>,
    use_tls: bool,
) -> Result<()> {
    match args.command {
        GraphqlCommand::Validate(a) => validate(url, a, conn_name, use_tls).await,
        GraphqlCommand::Run(a) => run_query(url, a, conn_name, use_tls).await,
    }
}

async fn validate(
    url: String,
    args: ValidateArgs,
    _conn_name: Option<&str>,
    use_tls: bool,
) -> Result<()> {
    let schema_dir = resolve_schema_dir(args.schema_dir.as_deref())?;
    let config = Config::load()?;

    // 1. Load schema type definitions
    crate::println_or_exit!("Loading schema from: {}", schema_dir.display());
    let schema = SchemaRegistry::load_from_dir(&schema_dir)?;
    ensure_schema_present(&schema_dir, schema.types.len())?;
    crate::println_or_exit!("  Found {} type definitions", schema.types.len());

    // 2. Load resolver config
    let resolvers = &config.resolvers;
    crate::println_or_exit!("  Found {} resolver configurations", resolvers.len());

    // 3. Load query files
    let queries = QueryLoader::load(&schema)?;
    crate::println_or_exit!("  Found {} named query files", queries.queries.len());
    ensure_something_to_validate(queries.queries.len(), resolvers.len())?;

    // 4. Verify every selected field has a resolver
    for (qname, query) in &queries.queries {
        crate::println_or_exit!("  Validating query '{}'...", qname);
        validate_selection(&query.selection, resolvers, qname)?;
    }

    // 5. Verify resolver SQL is valid by connecting
    let _client = connect(&url, use_tls).await?;
    for (rname, resolver) in resolvers {
        // PREPARE validates SQL syntax without needing parameter bindings
        let prep_name = format!("pgx_val_{}", rname);
        match _client
            .query(&format!("PREPARE {} AS {}", prep_name, resolver.sql), &[])
            .await
        {
            Ok(_) => {
                // Clean up the prepared statement
                let _ = _client
                    .query(&format!("DEALLOCATE {}", prep_name), &[])
                    .await;
            }
            Err(e) => {
                anyhow::bail!(
                    "Resolver '{}' has invalid SQL: {}\n  SQL: {}",
                    rname,
                    e,
                    resolver.sql
                );
            }
        }
    }

    crate::println_or_exit!("✓ All validations passed");
    Ok(())
}

/// `load_from_dir` treats a missing directory as an empty registry
/// (listen/consume use it optionally), so without this check
/// `graphql validate --schema-dir /typo` validated nothing and still
/// printed "All validations passed" with exit 0.
fn ensure_schema_present(schema_dir: &std::path::Path, type_count: usize) -> Result<()> {
    if !schema_dir.exists() {
        anyhow::bail!(
            "Schema directory does not exist: {} (nothing was validated)",
            schema_dir.display()
        );
    }
    if type_count == 0 {
        anyhow::bail!(
            "No GraphQL type definitions found in {} (nothing was validated)",
            schema_dir.display()
        );
    }
    Ok(())
}

/// A schema alone is not a validation: with no queries and no
/// resolvers there is nothing whose correctness was checked.
fn ensure_something_to_validate(query_count: usize, resolver_count: usize) -> Result<()> {
    if query_count == 0 && resolver_count == 0 {
        anyhow::bail!("No named queries and no resolvers configured (nothing was validated)");
    }
    Ok(())
}

fn validate_selection(
    selection: &crate::graphql::query::FieldSelection,
    resolvers: &HashMap<String, ResolverConfig>,
    qname: &str,
) -> Result<()> {
    // Determine which schema type this selection targets based on the resolver config.
    // We use the first resolvable field name to infer the parent type.
    for field in &selection.children {
        let field_name = field
            .field_name
            .split('(')
            .next()
            .unwrap_or(&field.field_name);

        if field.is_leaf || field.children.is_empty() {
            continue;
        }

        if !resolvers.contains_key(field_name) {
            anyhow::bail!(
                "Query '{}' selects field '{}' which has no resolver configured",
                qname,
                field_name
            );
        }

        // If this field has a resolver with batch_by, verify the column exists
        // by checking the resolver points to a known type with that field
        if let Some(resolver) = resolvers.get(field_name) {
            if let Some(batch_by) = &resolver.batch_by {
                // batch_by columns are validated at runtime since we may not
                // have the SQL result schema available without executing.
                // Log a warning that the user should verify this manually.
                tracing::info!(
                    "Resolver '{}' uses batch_by='{}' — ensure this column exists in the SQL result",
                    field_name,
                    batch_by
                );
            }
        }

        // Check child fields against schema if we can determine the type
        if !field.children.is_empty() {
            validate_selection(field, resolvers, qname)?;
        }
    }
    Ok(())
}

async fn run_query(
    url: String,
    args: RunArgs,
    _conn_name: Option<&str>,
    use_tls: bool,
) -> Result<()> {
    // Depth 0 rejects every nested field with a misleading circular-
    // reference error; name the typo before connecting.
    if args.max_depth == 0 {
        anyhow::bail!("invalid --max-depth: must be at least 1 (0 rejects every nested field)");
    }
    if args.query_name.trim().is_empty() {
        anyhow::bail!("invalid query name: must not be empty");
    }
    let variables = build_variables(&args.vars)?;
    let config = Config::load()?;

    // Load schema
    let schema_dir = resolve_schema_dir(None)?;
    let schema = SchemaRegistry::load_from_dir(&schema_dir)?;
    ensure_schema_present(&schema_dir, schema.types.len())?;

    // Load queries
    let queries = QueryLoader::load(&schema)?;
    let query = queries
        .get(&args.query_name)
        .with_context(|| format!("No query named '{}' found", args.query_name))?;

    // Connect and execute
    let pool: QueryConn = QueryConn::connect(&url, use_tls).await?;
    let resolvers: &HashMap<String, crate::utils::config::ResolverConfig> = &config.resolvers;

    let result: serde_json::Value =
        executor::execute(query, &variables, resolvers, &pool, args.max_depth).await?;

    // Output
    let json_str = if args.compact {
        serde_json::to_string(&result)?
    } else {
        serde_json::to_string_pretty(&result)?
    };

    if let Some(path) = &args.output {
        write_output(path, &json_str)
            .with_context(|| format!("Cannot write output to: {}", path.display()))?;
        crate::println_or_exit!("Wrote {} to {}", human_size(json_str.len()), path.display());
    } else {
        crate::println_or_exit!("{}", json_str);
    }

    Ok(())
}

fn resolve_schema_dir(override_dir: Option<&str>) -> Result<PathBuf> {
    let home = dirs::home_dir().context("Cannot determine home directory")?;
    if let Some(dir) = override_dir {
        let expanded = dir.replace('~', &home.to_string_lossy());
        return Ok(PathBuf::from(expanded));
    }
    Ok(home.join(".pgx").join("schema"))
}

fn human_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{} B", bytes)
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

/// Publish `--output` atomically, like the export writers: a direct
/// `fs::write` truncates the previous result up front, so a failure
/// mid-write destroys it and leaves a partial file readers treat as
/// the complete result.
fn write_output(path: &std::path::Path, contents: &str) -> Result<()> {
    Ok(crate::utils::fs::write_atomically(path, |tmp| {
        std::fs::write(tmp, contents)
    })?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_missing_or_empty_schema_and_vacuous_input() {
        let missing = std::path::Path::new("/nonexistent-pgx-schema-dir");
        assert!(ensure_schema_present(missing, 0).is_err());
        let dir = std::env::temp_dir();
        assert!(ensure_schema_present(&dir, 0).is_err());
        assert!(ensure_schema_present(&dir, 1).is_ok());
        assert!(ensure_something_to_validate(0, 0).is_err());
        assert!(ensure_something_to_validate(1, 0).is_ok());
        assert!(ensure_something_to_validate(0, 1).is_ok());
    }

    #[test]
    fn duplicate_and_whitespace_vars_fail_instead_of_silently_winning() {
        let dup = vec![
            ("id".to_string(), "1".to_string()),
            ("id".to_string(), "2".to_string()),
        ];
        let err = build_variables(&dup).unwrap_err().to_string();
        assert!(err.contains("duplicate --var 'id'"), "{err}");
        assert!(!err.contains('2'), "value must not leak: {err}");
        let ok = vec![("id".to_string(), "1".to_string())];
        assert_eq!(build_variables(&ok).unwrap().len(), 1);
        assert!(parse_var("id=1").is_ok());
        assert!(parse_var(" id=1").is_err());
        assert!(parse_var("i d=1").is_err());
        assert!(parse_var("=1").is_err());
    }

    #[test]
    fn output_write_replaces_atomically_without_temp_files() {
        let dir = std::env::temp_dir().join(format!("pgx-graphql-out-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("result.json");
        std::fs::write(&path, "previous").unwrap();
        write_output(&path, "{\"ok\":true}").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\"ok\":true}");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("pgx-tmp"))
            .collect();
        assert!(leftovers.is_empty(), "temp files left: {leftovers:?}");
        std::fs::remove_dir_all(&dir).ok();
    }
}
