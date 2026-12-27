use crate::utils::pretty::Colorize;
use anyhow::Result;
use clap::{Args, Subcommand};

use crate::utils::config::{
    Config, Connection, ConsumeConfig, ConsumeSinkKind, ConsumeSourceKind, DownstreamSinkKind,
};
use crate::utils::db::{redact_url, validate_connection_string};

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
        let has_consume = if conn.consume.is_some() {
            " consume".cyan()
        } else {
            "".dimmed()
        };
        crate::println_or_exit!(
            "  {}{}  {}{}{}{}",
            name.yellow().bold(),
            default_tag,
            redact_url(&conn.url).dimmed(),
            has_listen,
            has_replicate,
            has_consume,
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
        crate::println_or_exit!();
    }

    if let Some(ref consume) = conn.consume {
        crate::println_or_exit!("  {}", "Consume:".cyan().bold());
        for line in consume_lines(consume) {
            crate::println_or_exit!("    {line}");
        }
    }

    Ok(())
}

/// Lines describing a profile's consume section. Source/sink settings
/// carry credentials (amqp/NATS/KV URLs with passwords, webhook
/// Authorization headers, mutate target URLs), so only the kind and
/// non-credential fields are shown — same rule as `sink_kind_name`.
fn consume_lines(consume: &ConsumeConfig) -> Vec<String> {
    let mut lines = Vec::new();
    match &consume.source {
        ConsumeSourceKind::Rabbitmq {
            queue,
            exchange,
            routing_key,
            prefetch_count,
            ..
        } => {
            lines.push("source:        rabbitmq".to_string());
            if let Some(queue) = queue {
                lines.push(format!("queue:         {queue}"));
            }
            if let Some(exchange) = exchange {
                lines.push(format!("exchange:      {exchange}"));
            }
            if let Some(routing_key) = routing_key {
                lines.push(format!("routing_key:   {routing_key}"));
            }
            if let Some(prefetch) = prefetch_count {
                lines.push(format!("prefetch:      {prefetch}"));
            }
        }
        ConsumeSourceKind::Kafka {
            topic, group_id, ..
        } => {
            lines.push("source:        kafka".to_string());
            if let Some(topic) = topic {
                lines.push(format!("topic:         {topic}"));
            }
            if let Some(group_id) = group_id {
                lines.push(format!("group_id:      {group_id}"));
            }
        }
        ConsumeSourceKind::Nats {
            stream,
            subject,
            consumer,
            create_stream,
            ..
        } => {
            lines.push("source:        nats".to_string());
            if let Some(stream) = stream {
                lines.push(format!("stream:        {stream}"));
            }
            if let Some(subject) = subject {
                lines.push(format!("subject:       {subject}"));
            }
            if let Some(consumer) = consumer {
                lines.push(format!("consumer:      {consumer}"));
            }
            if let Some(create_stream) = create_stream {
                lines.push(format!("create_stream: {create_stream}"));
            }
        }
    }
    lines.push(format!(
        "sink:          {}",
        consume_sink_kind_name(&consume.sink)
    ));
    if !consume.additional_sinks.is_empty() {
        let kinds: Vec<&str> = consume
            .additional_sinks
            .iter()
            .map(consume_sink_kind_name)
            .collect();
        lines.push(format!("extra_sinks:   {}", kinds.join(", ")));
    }
    if let Some(query_mode) = &consume.query_mode {
        lines.push(format!("query_mode:    {query_mode}"));
    }
    if let Some(query) = &consume.query {
        lines.push(format!("query:         {query}"));
    }
    if let Some(max_depth) = consume.max_depth {
        lines.push(format!("max_depth:     {max_depth}"));
    }
    if let Some(schema_dir) = &consume.schema_dir {
        lines.push(format!("schema_dir:    {schema_dir}"));
    }
    if let Some(on_error) = &consume.on_error {
        lines.push(format!("on_error:      {on_error}"));
    }
    if let Some(idempotent) = consume.idempotent {
        lines.push(format!("idempotent:    {idempotent}"));
    }
    if let Some(dedup_ttl) = consume.dedup_ttl {
        lines.push(format!("dedup_ttl:     {dedup_ttl}"));
    }
    if let Some(embed) = &consume.embed {
        // embed.url can carry credentials; api/model identify the setup.
        let api = embed.api.as_deref().unwrap_or("ollama");
        match &embed.model {
            Some(model) => lines.push(format!("embed:         {api}/{model}")),
            None => lines.push(format!("embed:         {api}")),
        }
    }
    if let Some(vector_table) = &consume.vector_table {
        lines.push(format!("vector_table:  {vector_table}"));
    }
    lines
}

fn consume_sink_kind_name(sink: &ConsumeSinkKind) -> &'static str {
    match sink {
        ConsumeSinkKind::Stdout => "stdout",
        ConsumeSinkKind::Elasticsearch { .. } => "elasticsearch",
        ConsumeSinkKind::Webhook { .. } => "webhook",
        ConsumeSinkKind::Kv { .. } => "kv",
        ConsumeSinkKind::PostgresVector { .. } => "postgres-vector",
        ConsumeSinkKind::GraphqlMutate { .. } => "graphql-mutate",
    }
}

/// A profile name that is empty or padded with whitespace can never be
/// addressed the way the operator typed it (`show prod` misses
/// `" prod"`), and a URL that does not parse only fails at connect
/// time. Reject both at write time instead of storing them silently.
fn validate_profile_input(name: &str, url: Option<&str>) -> Result<()> {
    if name.trim().is_empty() || name != name.trim() {
        anyhow::bail!("profile name must not be empty or padded with whitespace");
    }
    if let Some(url) = url {
        validate_connection_string(url)?;
    }
    Ok(())
}

fn cmd_add(name: &str, url: &str, description: Option<&str>, set_default: bool) -> Result<()> {
    validate_profile_input(name, Some(url))?;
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
    validate_profile_input(name, url)?;
    let mut cfg = Config::load()?;

    if !apply_profile_edit(&mut cfg, name, url, description, set_default)? {
        anyhow::bail!(
            "nothing to update for profile '{name}': pass --url, --description, or --default with a value different from the current one"
        );
    }

    cfg.save()?;
    crate::println_or_exit!("{}", format!("Updated profile '{name}'").green().bold());
    Ok(())
}

/// Apply a profile edit, returning whether anything actually changed.
/// An edit with no flags — or flags restating the current values, e.g.
/// `--default=false` on a profile that is not the default — used to
/// print "Updated profile" and exit 0, so a script whose variable
/// expanded empty believed the change landed.
fn apply_profile_edit(
    cfg: &mut Config,
    name: &str,
    url: Option<&str>,
    description: Option<&str>,
    set_default: Option<bool>,
) -> Result<bool> {
    let conn = cfg
        .connections
        .get_mut(name)
        .ok_or_else(|| anyhow::anyhow!("No connection profile named '{}'", name))?;

    let mut changed = false;
    if let Some(u) = url {
        if conn.url != u {
            conn.url = u.to_string();
            changed = true;
        }
    }
    if let Some(d) = description {
        if conn.description.as_deref() != Some(d) {
            conn.description = Some(d.to_string());
            changed = true;
        }
    }
    match set_default {
        Some(true) if cfg.default.as_deref() != Some(name) => {
            cfg.default = Some(name.to_string());
            changed = true;
        }
        Some(false) if cfg.default.as_deref() == Some(name) => {
            cfg.default = None;
            changed = true;
        }
        _ => {}
    }
    Ok(changed)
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
    fn profile_input_rejects_empty_name_and_unparseable_url() {
        assert!(validate_profile_input("prod", Some("postgres://u@db/app")).is_ok());
        // Key=value connection strings are accepted, same as connect time.
        assert!(validate_profile_input("prod", Some("host=db dbname=app")).is_ok());
        assert!(validate_profile_input("", Some("postgres://u@db/app")).is_err());
        assert!(validate_profile_input("  ", Some("postgres://u@db/app")).is_err());
        assert!(validate_profile_input(" prod", Some("postgres://u@db/app")).is_err());
        assert!(validate_profile_input("prod", Some("")).is_err());
        assert!(validate_profile_input("prod", Some("not a url at all")).is_err());
        // The parse error must not echo a password from the bad URL.
        let err = validate_profile_input("prod", Some("postgres://u:s3cret@db:badport/app"))
            .unwrap_err()
            .to_string();
        assert!(!err.contains("s3cret"), "{err}");
    }

    #[test]
    fn noop_profile_edit_reports_no_change() {
        let mut cfg = Config::default();
        cfg.connections.insert(
            "prod".to_string(),
            Connection {
                url: "postgres://u@db/app".to_string(),
                description: Some("main".to_string()),
                listen: None,
                replicate: None,
                consume: None,
            },
        );
        // No flags, restated values, and --default=false on a
        // non-default profile all change nothing.
        assert!(!apply_profile_edit(&mut cfg, "prod", None, None, None).unwrap());
        assert!(!apply_profile_edit(
            &mut cfg,
            "prod",
            Some("postgres://u@db/app"),
            Some("main"),
            Some(false)
        )
        .unwrap());
        // Real changes still apply.
        assert!(apply_profile_edit(&mut cfg, "prod", None, None, Some(true)).unwrap());
        assert_eq!(cfg.default.as_deref(), Some("prod"));
        assert!(!apply_profile_edit(&mut cfg, "prod", None, None, Some(true)).unwrap());
        assert!(
            apply_profile_edit(&mut cfg, "prod", Some("postgres://u@db2/app"), None, None).unwrap()
        );
        assert!(apply_profile_edit(&mut cfg, "missing", None, None, None).is_err());
    }

    #[test]
    fn sink_kind_name_never_includes_credentials() {
        let sink = DownstreamSinkKind::Webhook {
            url: "https://hooks.example/x?token=s3cret".to_string(),
            headers: Some(vec!["Authorization=Bearer s3cret".to_string()]),
            mode: None,
        };
        assert_eq!(sink_kind_name(&sink), "webhook");
    }

    #[test]
    fn consume_lines_show_settings_without_credentials() {
        let consume = ConsumeConfig {
            source: ConsumeSourceKind::Rabbitmq {
                amqp_url: Some("amqp://user:s3cret@broker:5672".to_string()),
                queue: Some("orders".to_string()),
                exchange: None,
                routing_key: Some("order.created".to_string()),
                prefetch_count: Some(50),
            },
            sink: ConsumeSinkKind::Webhook {
                url: "https://hooks.example/x?token=s3cret".to_string(),
                headers: Some(vec!["Authorization=Bearer s3cret".to_string()]),
            },
            query_mode: Some("simple".to_string()),
            query: Some("order_doc".to_string()),
            max_depth: None,
            schema_dir: None,
            on_error: Some("strict".to_string()),
            idempotent: Some(true),
            dedup_ttl: None,
            embed: None,
            additional_sinks: vec![ConsumeSinkKind::Kv {
                url: "redis://:s3cret@cache:6379".to_string(),
                key_field: None,
                key_prefix: None,
                ttl: None,
            }],
            vector_table: None,
        };
        let text = consume_lines(&consume).join("\n");
        assert!(text.contains("source:        rabbitmq"), "{text}");
        assert!(text.contains("queue:         orders"), "{text}");
        assert!(text.contains("sink:          webhook"), "{text}");
        assert!(text.contains("extra_sinks:   kv"), "{text}");
        assert!(text.contains("query:         order_doc"), "{text}");
        assert!(!text.contains("s3cret"), "credential leaked:\n{text}");
    }
}
