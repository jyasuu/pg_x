use crate::utils::pretty::Colorize;
use anyhow::Result;
use clap::Args;

use crate::replication::slot::list_slots;
use crate::utils::db::connect;

#[derive(Args, Debug, Default)]
pub struct InfoArgs {
    /// Show active connections
    #[arg(long)]
    pub connections: bool,

    /// Show all databases
    #[arg(long)]
    pub databases: bool,

    /// Show tables in current database
    #[arg(long)]
    pub tables: bool,

    /// Show server version (also shown when no section flag is given)
    #[arg(long)]
    pub version: bool,

    /// Show logical replication slots
    #[arg(long)]
    pub slots: bool,

    /// Show publications and their tables
    #[arg(long)]
    pub publications: bool,

    /// Show installed extensions
    #[arg(long)]
    pub extensions: bool,

    /// Show indexes in current database
    #[arg(long)]
    pub indexes: bool,

    /// Show user-defined functions/procedures
    #[arg(long)]
    pub functions: bool,

    /// Show PostgreSQL configuration settings
    #[arg(long)]
    pub settings: bool,
}

/// Size by OID, never by reconstructed name: `pg_indexes` has no
/// `indexrelid` column (only schemaname/tablename/indexname/
/// tablespace/indexdef), so the previous `pg_relation_size(indexrelid)`
/// query failed on every server, and `pg_total_relation_size(
/// schemaname||'.'||tablename)` misresolves names that need quoting
/// (mixed case, spaces, dots). Joining pg_class gives the OID directly.
const TABLES_SQL: &str = "SELECT n.nspname, c.relname, \
     pg_size_pretty(pg_total_relation_size(c.oid)) \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE c.relkind IN ('r', 'p') \
       AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
     ORDER BY n.nspname, c.relname";

const INDEXES_SQL: &str = "SELECT n.nspname, t.relname, i.relname, \
     pg_size_pretty(pg_relation_size(i.oid)) \
     FROM pg_index ix \
     JOIN pg_class i ON i.oid = ix.indexrelid \
     JOIN pg_class t ON t.oid = ix.indrelid \
     JOIN pg_namespace n ON n.oid = t.relnamespace \
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') \
     ORDER BY n.nspname, t.relname, i.relname";

impl InfoArgs {
    /// The version line is opt-in like every other section, except
    /// that a bare `pgx info` (no section flags) still shows it
    /// instead of printing nothing and exiting 0.
    fn show_version(&self) -> bool {
        self.version
            || !(self.connections
                || self.databases
                || self.tables
                || self.slots
                || self.publications
                || self.extensions
                || self.indexes
                || self.functions
                || self.settings)
    }
}

pub async fn run(url: String, args: InfoArgs, use_tls: bool) -> Result<()> {
    let client = connect(&url, use_tls).await?;

    if args.show_version() {
        let row = client.query_one("SELECT version()", &[]).await?;
        let v: String = row.get(0);
        crate::println_or_exit!("{} {}", "PostgreSQL:".cyan().bold(), v);
    }

    if args.databases {
        crate::println_or_exit!("\n{}", "── Databases ──".cyan().bold());
        let rows = client
            .query(
                "SELECT datname, pg_size_pretty(pg_database_size(datname)) AS size \
                 FROM pg_database WHERE datistemplate = false ORDER BY datname",
                &[],
            )
            .await?;
        for r in &rows {
            let name: String = r.get(0);
            let size: String = r.get(1);
            crate::println_or_exit!("  {:<30} {}", name.yellow(), size.dimmed());
        }
    }

    if args.tables {
        crate::println_or_exit!("\n{}", "── Tables ──".cyan().bold());
        let rows = client.query(TABLES_SQL, &[]).await?;
        for r in &rows {
            let schema: String = r.get(0);
            let table: String = r.get(1);
            let size: String = r.get(2);
            crate::println_or_exit!(
                "  {}.{:<40} {}",
                schema.dimmed(),
                table.yellow(),
                size.dimmed()
            );
        }
    }

    if args.connections {
        crate::println_or_exit!("\n{}", "── Active Connections ──".cyan().bold());
        let rows = client
            .query(
                "SELECT pid, usename, application_name, client_addr, state, query_start \
                 FROM pg_stat_activity WHERE state IS NOT NULL ORDER BY query_start DESC NULLS LAST",
                &[],
            )
            .await?;
        for r in &rows {
            let pid: i32 = r.get(0);
            let user: Option<String> = r.get(1);
            let app: Option<String> = r.get(2);
            let state: Option<String> = r.get(4);
            crate::println_or_exit!(
                "  pid={} user={} app={} state={}",
                pid.to_string().yellow(),
                user.unwrap_or_default().cyan(),
                app.unwrap_or_default().dimmed(),
                state.unwrap_or_default().green(),
            );
        }
    }

    if args.slots {
        crate::println_or_exit!("\n{}", "── Replication Slots ──".cyan().bold());
        let slots = list_slots(&client).await?;
        if slots.is_empty() {
            crate::println_or_exit!("  {}", "(no logical replication slots)".dimmed());
        } else {
            for s in &slots {
                let status = if s.active {
                    "active".green()
                } else {
                    "inactive".dimmed()
                };
                crate::println_or_exit!(
                    "  {:<30}  plugin={:<12}  db={:<12}  {}  flush={}  restart={}",
                    s.name.yellow(),
                    s.plugin,
                    s.database.as_deref().unwrap_or("-"),
                    status,
                    s.confirmed_flush_lsn.as_deref().unwrap_or("-").dimmed(),
                    s.restart_lsn.as_deref().unwrap_or("-").dimmed(),
                );
            }
        }
    }

    if args.publications {
        crate::println_or_exit!("\n{}", "── Publications ──".cyan().bold());
        let rows = client
            .query(
                "SELECT p.pubname, COALESCE(puballtables, false), \
                 (SELECT string_agg(n.nspname || '.' || c.relname, ', ' ORDER BY n.nspname, c.relname) \
                  FROM pg_publication_rel pr \
                  JOIN pg_class c ON c.oid = pr.prrelid \
                  JOIN pg_namespace n ON n.oid = c.relnamespace \
                  WHERE pr.prpubid = p.oid) AS tables \
                 FROM pg_publication p ORDER BY p.pubname",
                &[],
            )
            .await?;
        if rows.is_empty() {
            crate::println_or_exit!("  {}", "(no publications)".dimmed());
        } else {
            for r in &rows {
                let name: String = r.get(0);
                let all_tables: bool = r.get(1);
                let tables: Option<String> = r.get(2);
                let info = if all_tables {
                    "ALL TABLES".green().to_string()
                } else if let Some(t) = tables {
                    t.dimmed().to_string()
                } else {
                    "(no tables)".dimmed().to_string()
                };
                crate::println_or_exit!("  {:<30}  {}", name.yellow(), info);
            }
        }
    }

    if args.extensions {
        crate::println_or_exit!("\n{}", "── Extensions ──".cyan().bold());
        let rows = client
            .query(
                "SELECT extname, extversion, n.nspname \
                 FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace \
                 ORDER BY extname",
                &[],
            )
            .await?;
        if rows.is_empty() {
            crate::println_or_exit!("  {}", "(no extensions)".dimmed());
        } else {
            for r in &rows {
                let name: String = r.get(0);
                let version: String = r.get(1);
                let schema: String = r.get(2);
                crate::println_or_exit!(
                    "  {:<30}  v{:<12}  schema: {}",
                    name.yellow(),
                    version,
                    schema.dimmed(),
                );
            }
        }
    }

    if args.settings {
        crate::println_or_exit!("\n{}", "── Settings ──".cyan().bold());
        let rows = client
            .query(
                "SELECT name, setting, unit, context \
                 FROM pg_settings ORDER BY name",
                &[],
            )
            .await?;
        for r in &rows {
            let name: String = r.get(0);
            let setting: String = r.get(1);
            let unit: Option<String> = r.get(2);
            let context: String = r.get(3);
            let val = match unit {
                Some(u) => format!("{} {}", setting, u),
                None => setting,
            };
            crate::println_or_exit!(
                "  {:<40} {}  [{}]",
                name.yellow(),
                val.cyan(),
                context.dimmed()
            );
        }
    }

    if args.indexes {
        crate::println_or_exit!("\n{}", "── Indexes ──".cyan().bold());
        let rows = client.query(INDEXES_SQL, &[]).await?;
        if rows.is_empty() {
            crate::println_or_exit!("  {}", "(no indexes)".dimmed());
        } else {
            for r in &rows {
                let schema: String = r.get(0);
                let table: String = r.get(1);
                let index: String = r.get(2);
                let size: String = r.get(3);
                crate::println_or_exit!(
                    "  {}.{}  →  {}  [{}]",
                    schema.dimmed(),
                    table,
                    index.yellow(),
                    size.dimmed(),
                );
            }
        }
    }

    if args.functions {
        crate::println_or_exit!("\n{}", "── Functions ──".cyan().bold());
        let rows = client
            .query(
                "SELECT n.nspname, p.proname, pg_get_function_arguments(p.oid), \
                        CASE WHEN p.prorettype = 0 THEN 'trigger' \
                             ELSE format_type(p.prorettype, NULL) END AS return_type \
                 FROM pg_proc p \
                 JOIN pg_namespace n ON n.oid = p.pronamespace \
                 WHERE n.nspname NOT IN ('pg_catalog','information_schema') \
                   AND p.prokind IN ('f', 'p') \
                 ORDER BY n.nspname, p.proname",
                &[],
            )
            .await?;
        if rows.is_empty() {
            crate::println_or_exit!("  {}", "(no user functions)".dimmed());
        } else {
            for r in &rows {
                let schema: String = r.get(0);
                let name: String = r.get(1);
                let args: String = r.get(2);
                let ret: String = r.get(3);
                crate::println_or_exit!(
                    "  {}.{}({})  → {}",
                    schema.dimmed(),
                    name.yellow(),
                    args.dimmed(),
                    ret,
                );
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_size_queries_use_oids_not_reconstructed_names() {
        // pg_indexes has no indexrelid column; that query errored on
        // every server. Sizes must come from pg_class OIDs so names
        // needing quoting cannot misresolve either.
        assert!(!INDEXES_SQL.contains("pg_indexes"));
        assert!(INDEXES_SQL.contains("pg_relation_size(i.oid)"));
        assert!(TABLES_SQL.contains("pg_total_relation_size(c.oid)"));
        assert!(!TABLES_SQL.contains("||"));
    }

    #[test]
    fn info_version_is_opt_in_but_bare_info_still_shows_it() {
        // Bare `pgx info`: version only, not a silent no-op.
        assert!(InfoArgs::default().show_version());
        // Explicit section without --version: no forced version line
        // (previously `default_value_t = true` on a SetTrue flag made
        // it impossible to turn off).
        let tables_only = InfoArgs {
            tables: true,
            ..Default::default()
        };
        assert!(!tables_only.show_version());
        // Explicit --version alongside a section: shown.
        let both = InfoArgs {
            version: true,
            tables: true,
            ..Default::default()
        };
        assert!(both.show_version());
    }
}
