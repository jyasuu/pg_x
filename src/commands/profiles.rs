use crate::utils::pretty::Colorize;
use anyhow::Result;
use clap::{Args, Subcommand};

use crate::utils::config::{Config, Connection, DownstreamSinkKind};
use crate::utils::db::redact_url;

/// Manage pgx connection profiles
#[derive(Args, Debug)]
pub struct ProfilesArgs {
    #[command(subcommand)]
    pub command: ProfilesCommands,
}

#[derive(Subcommand, Debug)]
pub enum ProfilesCommands {
    /// List all configured connection profiles
    List,

    /// Show details of a specific connection profile
    Show {
        /// Connection profile name
        name: String,
    },

    /// Add a new connection profile
    Add {
        /// Connection profile name
        name: String,
        /// PostgreSQL connection URL
        url: String,
        /// Optional description
        #[arg(long)]
        description: Option<String>,
        /// Set as default connection
        #[arg(long)]
        default: bool,
    },

    /// Update an existing connection profile
    Edit {
        /// Connection profile name
        name: String,
        /// New PostgreSQL connection URL
        #[arg(long)]
        url: Option<String>,
        /// New description
        #[arg(long)]
        description: Option<String>,
        /// Set as default connection
        #[arg(long)]
        default: Option<bool>,
    },

    /// Delete a connection profile
    Delete {
        /// Connection profile name
        name: String,
    },
}

pub fn run(args: &ProfilesArgs) -> Result<()> {
    match &args.command {
        ProfilesCommands::List => cmd_list(),
        ProfilesCommands::Show { name } => cmd_show(name),
        ProfilesCommands::Add {
            name,
            url,
            description,
            default,
        } => cmd_add(name, url, description.as_deref(), *default),
        ProfilesCommands::Edit {
            name,
            url,
            description,
            default,
        } => cmd_edit(name, url.as_deref(), description.as_deref(), *default),
        ProfilesCommands::Delete { name } => cmd_delete(name),
    }
}

fn cmd_list() -> Result<()> {
    let cfg = Config::load()?;
    let path = Config::path()?;
    let exists = if path.exists() {
        path.display().to_string()
    } else {
        "(not found, using defaults)".to_string()
    };

    crate::println_or_exit!("{}", "── Connection Profiles ──".cyan().bold());
    crate::println_or_exit!("  Config: {}", exists.dimmed());
    crate::println_or_exit!();

    if cfg.connections.is_empty() {
        crate::println_or_exit!("  {}", "(no profiles configured)".dimmed());
        crate::println_or_exit!();
        crate::println_or_exit!("  Add profiles:");
        crate::println_or_exit!("    pgx profiles add <name> <url> [--description \"...\"]");
        return Ok(());
    }

    for (name, conn) in &cfg.connections {
        let is_default = cfg.default.as_deref() == Some(name);
        let default_tag = if is_default {
            " (default)".green().to_string()
        } else {
            String::new()
        };
        let desc = conn
            .description
            .as_deref()
            .map(|d| format!("  {}", d.dimmed()))
            .unwrap_or_default();
        let has_listen = if conn.listen.is_some() {
            " listen".cyan()
        } else {
            "".dimmed()
        };
        let has_replicate = if conn.replicate.is_some() {
            " replicate".cyan()
        } else {
            "".dimmed()
        };
        crate::println_or_exit!(
            "  {}{}  {}{}{}",
            name.yellow().bold(),
            default_tag,
            redact_url(&conn.url).dimmed(),
            has_listen,
            has_replicate,
        );
        if !desc.is_empty() {
            crate::println_or_exit!("    {desc}");
        }
    }

    Ok(())
}

fn cmd_show(name: &str) -> Result<()> {
    let cfg = Config::load()?;
    let conn = cfg
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("No connection profile named '{}'", name))?;

    let is_default = cfg.default.as_deref() == Some(name);

    crate::println_or_exit!("{}", format!("── Profile: {name} ──").cyan().bold());
    if is_default {
        crate::println_or_exit!("  {} (default)", "★".green().bold());
    }
    crate::println_or_exit!();
    crate::println_or_exit!("  URL:   {}", redact_url(&conn.url).yellow());
    if let Some(ref desc) = conn.description {
        crate::println_or_exit!("  Desc:  {desc}");
    }
    crate::println_or_exit!();

    if let Some(ref listen) = conn.listen {
        crate::println_or_exit!("  {}", "Listen:".cyan().bold());
        if !listen.channels.is_empty() {
            crate::println_or_exit!("    channels:      {}", listen.channels.join(", "));
        }
        if let Some(n) = listen.max_reconnect_attempts {
            crate::println_or_exit!("    max_reconn:    {n}");
        }
        if let Some(ms) = listen.reconnect_base_ms {
            crate::println_or_exit!("    reconnect_ms:  {ms}");
        }
        if let Some(ms) = listen.reconnect_max_ms {
            crate::println_or_exit!("    reconnect_max: {ms}");
        }
        if let Some(ref sink) = listen.sink {
            crate::println_or_exit!("    sink:          {}", sink_kind_name(sink));
        }
        crate::println_or_exit!();
    }

    if let Some(ref repl) = conn.replicate {
        crate::println_or_exit!("  {}", "Replicate:".cyan().bold());
        if let Some(ref slot) = repl.slot {
            crate::println_or_exit!("    slot:          {slot}");
        }
        if !repl.publications.is_empty() {
            crate::println_or_exit!("    publications:  {}", repl.publications.join(", "));
        }
        if !repl.tables.is_empty() {
            crate::println_or_exit!("    tables:        {}", repl.tables.join(", "));
        }
        if !repl.ops.is_empty() {
            crate::println_or_exit!("    ops:           {}", repl.ops.join(", "));
        }
        if let Some(v) = repl.temporary {
            crate::println_or_exit!("    temporary:     {v}");
        }
        if let Some(ref sink) = repl.sink {
            crate::println_or_exit!("    sink:          {}", sink_kind_name(sink));
        }
    }

    Ok(())
}

fn cmd_add(name: &str, url: &str, description: Option<&str>, set_default: bool) -> Result<()> {
    let mut cfg = Config::load()?;

    if cfg.connections.contains_key(name) {
        anyhow::bail!("Connection profile '{}' already exists", name);
    }

    cfg.connections.insert(
        name.to_string(),
        Connection {
            url: url.to_string(),
            description: description.map(|d| d.to_string()),
            listen: None,
            replicate: None,
            consume: None,
        },
    );

    if set_default {
        cfg.default = Some(name.to_string());
    }

    cfg.save()?;
    crate::println_or_exit!("{}", format!("Added profile '{name}'").green().bold());
    Ok(())
}

fn cmd_edit(
    name: &str,
    url: Option<&str>,
    description: Option<&str>,
    set_default: Option<bool>,
) -> Result<()> {
    let mut cfg = Config::load()?;

    let conn = cfg
        .connections
        .get_mut(name)
        .ok_or_else(|| anyhow::anyhow!("No connection profile named '{}'", name))?;

    if let Some(u) = url {
        conn.url = u.to_string();
    }
    if let Some(d) = description {
        conn.description = Some(d.to_string());
    }
    if let Some(true) = set_default {
        cfg.default = Some(name.to_string());
    } else if let Some(false) = set_default {
        if cfg.default.as_deref() == Some(name) {
            cfg.default = None;
        }
    }

    cfg.save()?;
    crate::println_or_exit!("{}", format!("Updated profile '{name}'").green().bold());
    Ok(())
}

fn cmd_delete(name: &str) -> Result<()> {
    let mut cfg = Config::load()?;

    if !cfg.connections.contains_key(name) {
        anyhow::bail!("No connection profile named '{}'", name);
    }

    cfg.connections.remove(name);
    if cfg.default.as_deref() == Some(name) {
        cfg.default = None;
    }

    cfg.save()?;
    crate::println_or_exit!("{}", format!("Deleted profile '{name}'").green().bold());
    Ok(())
}

/// Sink settings carry credentials (webhook Authorization headers,
/// amqp/target URLs with passwords, shell envs), so `profiles show`
/// prints only the kind, never a Debug dump of the settings.
fn sink_kind_name(sink: &DownstreamSinkKind) -> &'static str {
    match sink {
        DownstreamSinkKind::Stdout { .. } => "stdout",
        DownstreamSinkKind::Shell { .. } => "shell",
        DownstreamSinkKind::Webhook { .. } => "webhook",
        DownstreamSinkKind::Rabbitmq { .. } => "rabbitmq",
        DownstreamSinkKind::Kafka { .. } => "kafka",
        DownstreamSinkKind::Nats { .. } => "nats",
        DownstreamSinkKind::Elasticsearch { .. } => "elasticsearch",
        DownstreamSinkKind::Postgres { .. } => "postgres",
        DownstreamSinkKind::Parquet { .. } => "parquet",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sink_kind_name_never_includes_credentials() {
        let sink = DownstreamSinkKind::Webhook {
            url: "https://hooks.example/x?token=s3cret".to_string(),
            headers: Some(vec!["Authorization=Bearer s3cret".to_string()]),
            mode: None,
        };
        assert_eq!(sink_kind_name(&sink), "webhook");
    }
}
