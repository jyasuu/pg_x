use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware,
    response::Response,
    routing::get,
    Router,
};
use clap::Args;
use futures::TryStreamExt;
use jsonwebtoken::{decode_header, jwk::Jwk, jwk::JwkSet, Algorithm, DecodingKey, Validation};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, Content},
    schemars, tool, tool_router,
    transport::stdio,
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ErrorData as McpError, ServiceExt,
};
use serde::Deserialize;

use crate::dlq::{default_dlq_path, DlqDepth, DlqStore};
use crate::replication::slot::{slot_health, SlotHealth};
use crate::utils::config::Config;
use crate::utils::db;
use crate::utils::format::pg_cell_to_string;

#[derive(Args, Clone, Debug)]
pub struct McpArgs {
    /// Transport type (stdio or sse)
    #[arg(long, default_value = "stdio")]
    pub transport: String,

    /// Host to bind (SSE transport only, default 127.0.0.1)
    #[arg(long)]
    pub host: Option<String>,

    /// Port to bind (SSE transport only, default 3100)
    #[arg(long)]
    pub port: Option<u16>,

    /// Bearer token for authorization (SSE transport only)
    #[arg(long)]
    pub token: Option<String>,

    /// OIDC issuer URL for JWT validation via JWKS (SSE transport only).
    /// Example: https://keycloak.example.com/realms/myrealm
    #[arg(long)]
    pub oauth_issuer: Option<String>,

    /// Required token audience (`aud`). Recommended with --oauth-issuer so a
    /// token minted for another service cannot be replayed here.
    #[arg(long)]
    pub oauth_audience: Option<String>,

    /// Let the `query` tool run statements that modify data. By default
    /// `query` runs in a READ ONLY transaction with a statement timeout.
    #[arg(long)]
    pub allow_write: bool,
}

/// Cap on rows returned by the `query` tool, so a stray `SELECT *` cannot
/// flood the model's context or this process's memory.
const MAX_ROWS: usize = 1000;
/// Byte budget for rows retained by the `query` tool. The row cap alone
/// does not bound memory: 1000 rows of large text/TOAST values are
/// unbounded. Rows are counted by raw wire size and the stream stops
/// (truncated) once the budget would be exceeded. A single row larger
/// than the budget is still received once (tokio-postgres allocates it
/// before we can measure) but is not retained, and cell display is
/// separately capped by `MAX_CELL_BYTES`.
const MAX_RESULT_BYTES: usize = 8 * 1024 * 1024;
/// Per-cell display cap in formatted `query` output, so one huge value
/// cannot flood the model's context even when it fits the byte budget.
const MAX_CELL_BYTES: usize = 8 * 1024;

/// Truncate a formatted cell to `MAX_CELL_BYTES` on a char boundary,
/// marking how many bytes were omitted.
fn truncate_cell(cell: &str) -> std::borrow::Cow<'_, str> {
    if cell.len() <= MAX_CELL_BYTES {
        return std::borrow::Cow::Borrowed(cell);
    }
    let mut end = MAX_CELL_BYTES;
    while !cell.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!(
        "{}…[truncated {} bytes]",
        &cell[..end],
        cell.len() - end
    ))
}
const STATEMENT_TIMEOUT: &str = "30s";
const JWKS_REFRESH_COOLDOWN: Duration = Duration::from_secs(30);
const JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Only asymmetric algorithms are accepted; the token header must not be able
/// to select `none` or a shared-secret scheme.
const ALLOWED_ALGS: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// Constant-time byte comparison so the static token cannot be recovered by
/// timing the comparison.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = (a.len() != b.len()) as u8;
    for i in 0..a.len().max(b.len()) {
        diff |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    diff == 0
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false)
}

#[derive(Deserialize)]
struct OidcConfig {
    jwks_uri: String,
    issuer: String,
}

struct OAuthValidator {
    jwks: tokio::sync::RwLock<JwkSet>,
    jwks_uri: String,
    issuer: String,
    audience: Option<String>,
    last_refresh: tokio::sync::Mutex<Instant>,
}

async fn fetch_jwks(uri: &str) -> Result<JwkSet> {
    let client = crate::utils::tls::http_client(JWKS_FETCH_TIMEOUT)?;
    let body = tokio::time::timeout(JWKS_FETCH_TIMEOUT, async {
        let response = client.get(uri).send().await?.error_for_status()?;
        let bytes = crate::utils::tls::read_body_capped(response, 1024 * 1024).await?;
        Ok::<_, anyhow::Error>(String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
    .map_err(|_| anyhow::anyhow!("JWKS fetch timed out"))??;
    Ok(serde_json::from_str(&body)?)
}

impl OAuthValidator {
    async fn discover(issuer: &str, audience: Option<String>) -> Result<Self> {
        let issuer = issuer.trim_end_matches('/').to_string();
        let config_url = format!("{}/.well-known/openid-configuration", issuer);
        // Same bound as the JWKS fetch: a blackholed issuer must not
        // wedge MCP startup forever (reqwest::get has no timeout).
        let client = crate::utils::tls::http_client(JWKS_FETCH_TIMEOUT)?;
        let oidc: OidcConfig = tokio::time::timeout(JWKS_FETCH_TIMEOUT, async {
            let response = client.get(&config_url).send().await?.error_for_status()?;
            let bytes = crate::utils::tls::read_body_capped(response, 1024 * 1024).await?;
            Ok::<OidcConfig, anyhow::Error>(serde_json::from_slice(&bytes)?)
        })
        .await
        .map_err(|_| anyhow::anyhow!("OIDC discovery fetch timed out"))??;
        if oidc.issuer.trim_end_matches('/') != issuer {
            anyhow::bail!(
                "OIDC issuer mismatch: provider reports '{}', expected '{}'",
                crate::dlq::redact_secrets_full(&oidc.issuer),
                crate::dlq::redact_secrets_full(&issuer)
            );
        }
        let jwks = fetch_jwks(&oidc.jwks_uri).await?;
        // Direct stderr prints bypass the central redacting log writer,
        // so operator/provider URLs and library errors redact here.
        crate::eprintln_quiet!(
            "Loaded {} JWK(s) from {}",
            jwks.keys.len(),
            crate::dlq::redact_secrets_full(&oidc.jwks_uri)
        );
        Ok(Self {
            jwks: tokio::sync::RwLock::new(jwks),
            jwks_uri: oidc.jwks_uri,
            issuer,
            audience,
            last_refresh: tokio::sync::Mutex::new(Instant::now()),
        })
    }

    /// Look a key up by `kid`. Without a `kid` the only acceptable key is the
    /// sole one in the set; guessing the first of several is not safe.
    async fn lookup(&self, kid: Option<&str>) -> Option<Jwk> {
        let jwks = self.jwks.read().await;
        match kid {
            Some(k) => jwks.find(k).cloned(),
            None if jwks.keys.len() == 1 => jwks.keys.first().cloned(),
            None => None,
        }
    }

    /// Re-fetch the JWKS after an unknown `kid` (key rotation), at most once
    /// per cooldown so a flood of bad tokens cannot hammer the issuer.
    async fn refresh(&self) -> bool {
        let mut last = self.last_refresh.lock().await;
        if last.elapsed() < JWKS_REFRESH_COOLDOWN {
            return false;
        }
        *last = Instant::now();
        match fetch_jwks(&self.jwks_uri).await {
            Ok(fresh) => {
                *self.jwks.write().await = fresh;
                true
            }
            Err(e) => {
                crate::eprintln_quiet!(
                    "JWKS refresh failed: {}",
                    crate::dlq::redact_secrets_full(&format!("{e:#}"))
                );
                false
            }
        }
    }

    async fn validate(&self, token: &str) -> Result<(), StatusCode> {
        let header = decode_header(token).map_err(|_| StatusCode::UNAUTHORIZED)?;
        if !ALLOWED_ALGS.contains(&header.alg) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        let kid = header.kid.as_deref();
        let jwk = match self.lookup(kid).await {
            Some(k) => k,
            None => {
                if !self.refresh().await {
                    return Err(StatusCode::UNAUTHORIZED);
                }
                self.lookup(kid).await.ok_or(StatusCode::UNAUTHORIZED)?
            }
        };
        let key = DecodingKey::from_jwk(&jwk).map_err(|_| StatusCode::UNAUTHORIZED)?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.issuer]);
        if let Some(aud) = &self.audience {
            validation.set_audience(&[aud]);
        }
        jsonwebtoken::decode::<serde_json::Value>(token, &key, &validation)
            .map_err(|_| StatusCode::UNAUTHORIZED)?;
        Ok(())
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct QueryParams {
    pub sql: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ListTablesParams {
    pub schema: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct DescribeTableParams {
    pub table: String,
    pub schema: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SlotStatusParams {
    /// Replication slot name; omit to report every slot on the server.
    pub slot_name: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct DlqStatusParams {
    /// DLQ JSONL file; omit for [dlq].path from config, else ~/.pgx/dlq.jsonl.
    pub path: Option<String>,
}

/// One slot's health as agent-readable text. `lag_bytes` is how far the
/// consumer's acknowledged position trails the WAL head; `retained_wal_bytes`
/// is the WAL the slot pins on the primary's disk.
fn fmt_slot_health(h: &SlotHealth) -> String {
    let opt = |v: Option<i64>| v.map(|n| n.to_string()).unwrap_or_else(|| "-".into());
    format!(
        "slot={} active={} wal_status={} lag_bytes={} retained_wal_bytes={} \
         confirmed_flush_lsn={} restart_lsn={}",
        h.name,
        h.active,
        h.wal_status.as_deref().unwrap_or("-"),
        opt(h.lag_bytes),
        opt(h.retained_wal_bytes),
        h.confirmed_flush_lsn
            .map(|l| l.to_string())
            .unwrap_or_else(|| "-".into()),
        h.restart_lsn
            .map(|l| l.to_string())
            .unwrap_or_else(|| "-".into()),
    )
}

/// `[dlq].path` from a loaded config; a load failure is an error, not
/// "no path configured" (see dlq_status).
fn config_dlq_path(cfg: Result<Config>) -> Result<Option<String>, McpError> {
    let cfg = cfg.map_err(|e| {
        McpError::internal_error(
            "config_load_failed",
            Some(serde_json::json!({
                "error": crate::dlq::redact_secrets_full(&format!("{e:#}"))
            })),
        )
    })?;
    Ok(cfg.dlq.and_then(|d| d.path))
}

/// DLQ depth as agent-readable text; counts only, never record payloads.
fn fmt_dlq_status(path: &std::path::Path, depth: &DlqDepth, now_epoch: i64) -> String {
    let oldest_age = depth
        .oldest_created_at_epoch
        .map(|t| (now_epoch - t).max(0).to_string())
        .unwrap_or_else(|| "-".into());
    format!(
        "path={} live={} corrupt_lines={} oldest_age_seconds={}",
        path.display(),
        depth.live,
        depth.corrupt_lines,
        oldest_age
    )
}

#[derive(Clone)]
struct PgxMcpHandler {
    url: String,
    tls: bool,
    allow_write: bool,
}

impl PgxMcpHandler {
    async fn connect(&self) -> Result<tokio_postgres::Client, McpError> {
        db::connect(&self.url, self.tls).await.map_err(|e| {
            McpError::internal_error(
                "connection_failed",
                Some(serde_json::json!({ "error": e.to_string() })),
            )
        })
    }

    /// Run user SQL. Unless writes are allowed, it runs inside a READ ONLY
    /// transaction with a statement timeout and is always rolled back. This is
    /// defense in depth: the database role should also be read-only.
    /// Returns the rows (capped at MAX_ROWS and MAX_RESULT_BYTES) and,
    /// when truncated, which cap stopped the stream.
    async fn run_query(
        &self,
        client: &tokio_postgres::Client,
        sql: &str,
    ) -> Result<(Vec<tokio_postgres::Row>, Option<&'static str>), tokio_postgres::Error> {
        if !self.allow_write {
            client
                .batch_execute(&format!(
                    "BEGIN READ ONLY; SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"
                ))
                .await?;
        }

        let params: [&(dyn tokio_postgres::types::ToSql + Sync); 0] = [];
        let result = async {
            let stream = client.query_raw(sql, params).await?;
            futures::pin_mut!(stream);
            let mut rows = Vec::new();
            let mut retained_bytes = 0usize;
            while let Some(row) = stream.try_next().await? {
                if rows.len() == MAX_ROWS {
                    return Ok((rows, Some("rows")));
                }
                let row_bytes = row.raw_size_bytes();
                if retained_bytes.saturating_add(row_bytes) > MAX_RESULT_BYTES {
                    return Ok((rows, Some("bytes")));
                }
                retained_bytes += row_bytes;
                rows.push(row);
            }
            Ok((rows, None))
        }
        .await;

        if !self.allow_write {
            let _ = client.batch_execute("ROLLBACK").await;
        }
        result
    }

    fn fmt_rows(rows: &[tokio_postgres::Row]) -> String {
        if rows.is_empty() {
            return "(0 rows)".to_string();
        }

        let columns = rows[0].columns();
        let col_count = columns.len();
        let mut out = String::new();

        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                out.push_str(" | ");
            }
            out.push_str(col.name());
        }
        out.push('\n');

        for row in rows {
            for i in 0..col_count {
                if i > 0 {
                    out.push_str(" | ");
                }
                let cell = pg_cell_to_string(row, i);
                if cell == "\0NULL" {
                    out.push_str("NULL");
                } else {
                    out.push_str(&truncate_cell(&cell));
                }
            }
            out.push('\n');
        }

        out
    }
}

#[tool_router(server_handler)]
impl PgxMcpHandler {
    #[tool(
        description = "Execute a SQL query against the connected database and return formatted results (read-only unless the server was started with --allow-write; capped at 1000 rows / 8 MiB, cells truncated at 8 KiB)"
    )]
    async fn query(
        &self,
        Parameters(params): Parameters<QueryParams>,
    ) -> Result<CallToolResult, McpError> {
        let client = self.connect().await?;
        let (rows, truncated) = self.run_query(&client, &params.sql).await.map_err(|e| {
            McpError::internal_error(
                "query_failed",
                Some(serde_json::json!({ "error": e.to_string(), "sql": params.sql })),
            )
        })?;

        let mut result = Self::fmt_rows(&rows);
        match truncated {
            Some("rows") => {
                result.push_str(&format!("(truncated at {MAX_ROWS} rows)\n"));
            }
            Some(_) => {
                result.push_str(&format!(
                    "(truncated at {} MiB result budget; {} rows shown)\n",
                    MAX_RESULT_BYTES / (1024 * 1024),
                    rows.len()
                ));
            }
            None => {}
        }
        Ok(CallToolResult::success(vec![Content::text(result)]))
    }

    #[tool(description = "List tables in the database, optionally filtered by schema")]
    async fn list_tables(
        &self,
        Parameters(params): Parameters<ListTablesParams>,
    ) -> Result<CallToolResult, McpError> {
        let client = self.connect().await?;
        let rows = client
            .query(
                "SELECT schemaname, tablename \
                 FROM pg_tables \
                 WHERE schemaname NOT IN ('pg_catalog', 'information_schema') \
                   AND ($1 = '' OR schemaname = $1) \
                 ORDER BY schemaname, tablename",
                &[&params.schema.as_deref().unwrap_or("")],
            )
            .await
            .map_err(|e| {
                McpError::internal_error(
                    "query_failed",
                    Some(serde_json::json!({ "error": e.to_string() })),
                )
            })?;

        if rows.is_empty() {
            return Ok(CallToolResult::success(vec![Content::text(
                "(no tables found)",
            )]));
        }

        let mut result = String::new();
        for row in &rows {
            let schema: String = row.get(0);
            let table: String = row.get(1);
            result.push_str(&format!("{}.{}\n", schema, table));
        }

        Ok(CallToolResult::success(vec![Content::text(result)]))
    }

    #[tool(description = "Describe columns of a database table")]
    async fn describe_table(
        &self,
        Parameters(params): Parameters<DescribeTableParams>,
    ) -> Result<CallToolResult, McpError> {
        let client = self.connect().await?;
        let schema = params.schema.as_deref().unwrap_or("public");

        let rows = client
            .query(
                "SELECT column_name, data_type, is_nullable, column_default, \
                        character_maximum_length \
                 FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 \
                 ORDER BY ordinal_position",
                &[&schema, &params.table],
            )
            .await
            .map_err(|e| {
                McpError::internal_error(
                    "query_failed",
                    Some(serde_json::json!({ "error": e.to_string() })),
                )
            })?;

        if rows.is_empty() {
            return Ok(CallToolResult::success(vec![Content::text(format!(
                "Table {}.{} not found",
                schema, params.table
            ))]));
        }

        let mut result = format!("Table: {}.{}\n\n", schema, params.table);
        result.push_str("Column            Type           Nullable  Default\n");
        result.push_str("----------------- ------------- --------- -------\n");
        for row in &rows {
            let col: String = row.get(0);
            let dtype: String = row.get(1);
            let nullable: String = row.get(2);
            let default: Option<String> = row.get(3);
            let max_len: Option<i32> = row.get(4);
            let type_str = match max_len {
                Some(n) => format!("{}({})", dtype, n),
                None => dtype,
            };
            result.push_str(&format!(
                "{:<18} {:<14} {:<9} {}\n",
                col,
                type_str,
                nullable,
                default.as_deref().unwrap_or(""),
            ));
        }

        Ok(CallToolResult::success(vec![Content::text(result)]))
    }

    #[tool(description = "Show database server information including version and current database")]
    async fn db_info(&self) -> Result<CallToolResult, McpError> {
        let client = self.connect().await?;
        let row = client
            .query_one("SELECT version(), current_database()", &[])
            .await
            .map_err(|e| {
                McpError::internal_error(
                    "query_failed",
                    Some(serde_json::json!({ "error": e.to_string() })),
                )
            })?;

        let version: String = row.get(0);
        let db: String = row.get(1);

        let result = format!("Version: {}\nDatabase: {}", version, db);

        Ok(CallToolResult::success(vec![Content::text(result)]))
    }

    #[tool(description = "List available connection profiles from pgx config")]
    async fn list_profiles(&self) -> Result<CallToolResult, McpError> {
        // A missing config file loads as defaults, so an error here
        // means the file exists but is unreadable/invalid — reporting
        // "(no profiles configured)" would send the operator hunting
        // for profiles that are actually there.
        let cfg = Config::load().map_err(|e| {
            McpError::internal_error(
                "config_load_failed",
                Some(serde_json::json!({
                    "error": crate::dlq::redact_secrets_full(&format!("{e:#}"))
                })),
            )
        })?;
        if cfg.connections.is_empty() {
            return Ok(CallToolResult::success(vec![Content::text(
                "(no profiles configured)",
            )]));
        }

        let mut result = String::new();
        for (name, conn) in &cfg.connections {
            let desc = conn.description.as_deref().unwrap_or("");
            let is_default = cfg.default.as_ref().map(|d| d == name).unwrap_or(false);
            let marker = if is_default { " (default)" } else { "" };
            result.push_str(&format!("{}{}: {}\n", name, marker, desc));
        }

        Ok(CallToolResult::success(vec![Content::text(result)]))
    }

    #[tool(
        description = "Replication slot health for pgx replicate: active, wal_status, lag_bytes (acknowledged position behind WAL head) and retained_wal_bytes (WAL pinned on disk). Omit slot_name to report every slot."
    )]
    async fn slot_status(
        &self,
        Parameters(params): Parameters<SlotStatusParams>,
    ) -> Result<CallToolResult, McpError> {
        let client = self.connect().await?;
        let names: Vec<String> = match &params.slot_name {
            Some(name) => vec![name.clone()],
            None => client
                .query(
                    "SELECT slot_name FROM pg_replication_slots ORDER BY slot_name",
                    &[],
                )
                .await
                .map_err(|e| {
                    McpError::internal_error(
                        "query_failed",
                        Some(serde_json::json!({ "error": e.to_string() })),
                    )
                })?
                .iter()
                .map(|r| r.get(0))
                .collect(),
        };
        if names.is_empty() {
            return Ok(CallToolResult::success(vec![Content::text(
                "(no replication slots)",
            )]));
        }
        let mut lines = Vec::new();
        for name in &names {
            match slot_health(&client, name).await {
                Ok(Some(health)) => lines.push(fmt_slot_health(&health)),
                Ok(None) => lines.push(format!("slot={name} (not found)")),
                Err(e) => {
                    return Err(McpError::internal_error(
                        "query_failed",
                        Some(serde_json::json!({ "error": e.to_string() })),
                    ))
                }
            }
        }
        Ok(CallToolResult::success(vec![Content::text(
            lines.join("\n"),
        )]))
    }

    #[tool(
        description = "Dead-letter queue depth for pgx replicate/listen/consume: live record count, corrupt lines, and age of the oldest record. Counts only; payloads are never returned. Omit path for [dlq].path from config, else ~/.pgx/dlq.jsonl."
    )]
    async fn dlq_status(
        &self,
        Parameters(params): Parameters<DlqStatusParams>,
    ) -> Result<CallToolResult, McpError> {
        let expand = |p: &str| match p.strip_prefix("~/") {
            Some(rest) => dirs::home_dir()
                .map(|h| h.join(rest))
                .unwrap_or_else(|| std::path::PathBuf::from(p)),
            None => std::path::PathBuf::from(p),
        };
        let path = match params.path {
            Some(p) => expand(&p),
            // A corrupt config must not silently fall back to the
            // default DLQ file: depth of the wrong file (often empty)
            // reads as "no dead letters" while the real queue grows.
            None => config_dlq_path(Config::load())?
                .map(|p| expand(&p))
                .or_else(default_dlq_path)
                .ok_or_else(|| {
                    McpError::internal_error(
                        "dlq_path_unresolved",
                        Some(serde_json::json!({
                            "error": "no DLQ path given, none in config, and no home directory"
                        })),
                    )
                })?,
        };
        // depth() streams the file; keep it off the runtime worker.
        let store = DlqStore::new(path.clone());
        let depth = tokio::task::spawn_blocking(move || store.depth())
            .await
            .map_err(|e| {
                McpError::internal_error(
                    "dlq_read_failed",
                    Some(serde_json::json!({ "error": e.to_string() })),
                )
            })?
            .map_err(|e| {
                McpError::internal_error(
                    "dlq_read_failed",
                    Some(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
        let now = chrono::Utc::now().timestamp();
        Ok(CallToolResult::success(vec![Content::text(
            fmt_dlq_status(&path, &depth, now),
        )]))
    }
}

async fn static_token_middleware(
    State(expected_token): State<String>,
    headers: HeaderMap,
    request: Request,
    next: middleware::Next,
) -> Result<Response, StatusCode> {
    match headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    {
        Some(token) if ct_eq(token.as_bytes(), expected_token.as_bytes()) => {
            Ok(next.run(request).await)
        }
        _ => Err(StatusCode::UNAUTHORIZED),
    }
}

async fn oauth_middleware(
    State(validator): State<Arc<OAuthValidator>>,
    headers: HeaderMap,
    request: Request,
    next: middleware::Next,
) -> Result<Response, StatusCode> {
    let token = headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    validator.validate(token).await?;
    Ok(next.run(request).await)
}

/// `host:port` for binding, bracketing IPv6 literals (`::1` is an
/// accepted loopback host but `::1:3100` does not parse as a socket
/// address).
fn bind_addr(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// An empty `--token ''` (unset env var expanded into the flag) used
/// to count as authentication: it satisfied the non-loopback guard
/// below while no `Authorization: Bearer ` header can ever present an
/// empty token (HTTP strips the trailing whitespace), so the server
/// looked protected and every real client was locked out — or, read
/// the other way, the guard's promise was fake. Empty issuer/audience
/// are the same fake-setting shape. Reject all three by name, on any
/// transport (stdio silently ignoring an auth flag is the same trap).
fn validate_auth_args(args: &McpArgs) -> Result<()> {
    for (flag, value) in [
        ("--token", &args.token),
        ("--oauth-issuer", &args.oauth_issuer),
        ("--oauth-audience", &args.oauth_audience),
    ] {
        if value.as_deref().is_some_and(|v| v.trim().is_empty()) {
            anyhow::bail!(
                "invalid {flag} value: must not be empty (an empty value does not configure authentication; check for an unset env var)"
            );
        }
    }
    // Orphaned/conflicting auth settings are the same fake-setting
    // shape: stdio ignores --token/--oauth-* entirely (the operator
    // believes the endpoint is authenticated; nothing checks it),
    // --oauth-audience without --oauth-issuer validates nothing, and
    // --token alongside --oauth-issuer is silently dropped in favour
    // of OAuth. Fail at startup naming the flags instead.
    if args.transport != "sse"
        && (args.token.is_some() || args.oauth_issuer.is_some() || args.oauth_audience.is_some())
    {
        anyhow::bail!(
            "invalid --token/--oauth-issuer/--oauth-audience with --transport {}: authentication only applies to the sse transport",
            args.transport
        );
    }
    // Same shape for the bind address: `--port 9999` without
    // `--transport sse` used to start a stdio server while the
    // operator waited for a listener that never opens. The flags
    // are Option so an explicit value is distinguishable from the
    // sse defaults (127.0.0.1:3100, applied in `run`).
    if args.transport != "sse" && (args.host.is_some() || args.port.is_some()) {
        anyhow::bail!(
            "invalid --host/--port with --transport {}: the bind address only applies to the sse transport (pass --transport sse)",
            args.transport
        );
    }
    if args.host.as_deref().is_some_and(|h| h.trim().is_empty()) {
        anyhow::bail!("invalid --host value: must not be empty (check for an unset env var)");
    }
    if args.oauth_audience.is_some() && args.oauth_issuer.is_none() {
        anyhow::bail!(
            "invalid --oauth-audience without --oauth-issuer: the audience is only validated for OAuth tokens"
        );
    }
    if args.token.is_some() && args.oauth_issuer.is_some() {
        anyhow::bail!(
            "invalid --token with --oauth-issuer: pass only one authentication method (the token would be ignored)"
        );
    }
    Ok(())
}

pub async fn run(url: String, args: McpArgs, use_tls: bool) -> Result<()> {
    validate_auth_args(&args)?;
    match args.transport.as_str() {
        "stdio" => {
            let handler = PgxMcpHandler {
                url,
                tls: use_tls,
                allow_write: args.allow_write,
            };
            let service = handler.serve(stdio()).await?;
            crate::eprintln_quiet!("pgx MCP server ready (stdio transport)");
            service.waiting().await?;
        }
        "sse" => {
            let host = args.host.as_deref().unwrap_or("127.0.0.1");
            let addr = bind_addr(host, args.port.unwrap_or(3100));

            // Never expose an unauthenticated SQL endpoint beyond this machine.
            if args.oauth_issuer.is_none() && args.token.is_none() && !is_loopback_host(host) {
                anyhow::bail!(
                    "Refusing to listen on {} without authentication: pass --token or \
                     --oauth-issuer, or bind to 127.0.0.1",
                    host
                );
            }
            let allow_write = args.allow_write;

            let mcp_service = StreamableHttpService::new(
                move || {
                    Ok(PgxMcpHandler {
                        url: url.clone(),
                        tls: use_tls,
                        allow_write,
                    })
                },
                LocalSessionManager::default().into(),
                StreamableHttpServerConfig::default(),
            );

            let mut app = Router::new().route("/health", get(|| async { "OK" }));

            // Auth: --oauth-issuer > --token > no auth
            if let Some(issuer) = args.oauth_issuer {
                let validator =
                    Arc::new(OAuthValidator::discover(&issuer, args.oauth_audience.clone()).await?);
                crate::eprintln_quiet!("OIDC issuer: {}", crate::dlq::redact_secrets_full(&issuer));
                let protected = Router::new()
                    .nest_service("/mcp", mcp_service)
                    .layer(middleware::from_fn_with_state(validator, oauth_middleware));
                app = app.merge(protected);
            } else if let Some(bearer_token) = args.token {
                let protected = Router::new().nest_service("/mcp", mcp_service).layer(
                    middleware::from_fn_with_state(bearer_token, static_token_middleware),
                );
                app = app.merge(protected);
            } else {
                app = app.nest_service("/mcp", mcp_service);
            }

            let listener = tokio::net::TcpListener::bind(&addr).await?;
            // Report the address actually bound: with `--port 0` the
            // requested address names no reachable port, so echoing it
            // would leave the operator with nothing to connect to.
            let bound = listener
                .local_addr()
                .map(|a| a.to_string())
                .unwrap_or_else(|_| addr.clone());
            crate::eprintln_quiet!(
                "pgx MCP server ready (SSE transport, listening on {})",
                bound
            );

            axum::serve(listener, app)
                .with_graceful_shutdown(crate::utils::signal::shutdown_signal())
                .await?;
        }
        other => anyhow::bail!("Unsupported transport: {other}. Supported: stdio, sse"),
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_addr_brackets_ipv6_literals() {
        assert_eq!(bind_addr("127.0.0.1", 3100), "127.0.0.1:3100");
        assert_eq!(bind_addr("::1", 3100), "[::1]:3100");
        assert_eq!(bind_addr("[::1]", 3100), "[::1]:3100");
        assert_eq!(bind_addr("localhost", 0), "localhost:0");
        // The bracketed form must actually parse as a socket address.
        assert!(bind_addr("::1", 3100)
            .parse::<std::net::SocketAddr>()
            .is_ok());
    }

    #[test]
    fn empty_auth_values_fail_instead_of_faking_authentication() {
        let base = McpArgs {
            transport: "sse".into(),
            host: Some("0.0.0.0".into()),
            port: Some(3100),
            token: None,
            oauth_issuer: None,
            oauth_audience: None,
            allow_write: false,
        };
        assert!(validate_auth_args(&base).is_ok());
        for (flag, args) in [
            (
                "--token",
                McpArgs {
                    token: Some(String::new()),
                    ..base.clone()
                },
            ),
            (
                "--token",
                McpArgs {
                    token: Some("  ".into()),
                    ..base.clone()
                },
            ),
            (
                "--oauth-issuer",
                McpArgs {
                    oauth_issuer: Some(String::new()),
                    ..base.clone()
                },
            ),
            (
                "--oauth-audience",
                McpArgs {
                    oauth_audience: Some(String::new()),
                    ..base.clone()
                },
            ),
        ] {
            let err = validate_auth_args(&args).unwrap_err().to_string();
            assert!(
                err.contains(flag) && err.contains("must not be empty"),
                "{err}"
            );
        }
        assert!(validate_auth_args(&McpArgs {
            token: Some("s3cret".into()),
            ..base
        })
        .is_ok());
    }

    #[test]
    fn orphaned_or_conflicting_auth_flags_fail_instead_of_being_ignored() {
        let base = McpArgs {
            transport: "sse".into(),
            host: Some("127.0.0.1".into()),
            port: Some(3100),
            token: None,
            oauth_issuer: None,
            oauth_audience: None,
            allow_write: false,
        };
        // stdio + any auth flag: silently unauthenticated before.
        for args in [
            McpArgs {
                transport: "stdio".into(),
                token: Some("secret".into()),
                ..base.clone()
            },
            McpArgs {
                transport: "stdio".into(),
                oauth_issuer: Some("https://issuer.example".into()),
                ..base.clone()
            },
        ] {
            let err = validate_auth_args(&args).unwrap_err().to_string();
            assert!(err.contains("sse transport"), "{err}");
        }
        // Audience without issuer validates nothing.
        let err = validate_auth_args(&McpArgs {
            oauth_audience: Some("pgx".into()),
            ..base.clone()
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("--oauth-audience"), "{err}");
        // Token + OAuth: token silently dropped before.
        let err = validate_auth_args(&McpArgs {
            token: Some("secret".into()),
            oauth_issuer: Some("https://issuer.example".into()),
            ..base.clone()
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("--token"), "{err}");
        // stdio + explicit bind address: no listener ever opens.
        for args in [
            McpArgs {
                transport: "stdio".into(),
                host: None,
                port: Some(9999),
                ..base.clone()
            },
            McpArgs {
                transport: "stdio".into(),
                host: Some("0.0.0.0".into()),
                port: None,
                ..base.clone()
            },
        ] {
            let err = validate_auth_args(&args).unwrap_err().to_string();
            assert!(err.contains("--host/--port"), "{err}");
        }
        // Empty host is a fake setting, not a bind address.
        let err = validate_auth_args(&McpArgs {
            host: Some("  ".into()),
            ..base.clone()
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("--host"), "{err}");
        // Bare stdio (no bind flags) and sse defaults still pass.
        assert!(validate_auth_args(&McpArgs {
            transport: "stdio".into(),
            host: None,
            port: None,
            ..base.clone()
        })
        .is_ok());
        // Legit combinations still pass.
        assert!(validate_auth_args(&McpArgs {
            token: Some("secret".into()),
            ..base.clone()
        })
        .is_ok());
        assert!(validate_auth_args(&McpArgs {
            oauth_issuer: Some("https://issuer.example".into()),
            oauth_audience: Some("pgx".into()),
            ..base
        })
        .is_ok());
    }

    #[test]
    fn ct_eq_matches_only_equal_bytes() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"abcd"));
        assert!(!ct_eq(b"", b"a"));
        assert!(ct_eq(b"", b""));
    }

    #[test]
    fn loopback_detection() {
        assert!(is_loopback_host("127.0.0.1"));
        assert!(is_loopback_host("::1"));
        assert!(is_loopback_host("localhost"));
        assert!(!is_loopback_host("0.0.0.0"));
        assert!(!is_loopback_host("10.1.2.3"));
        assert!(!is_loopback_host("example.com"));
    }

    #[test]
    fn only_asymmetric_algorithms_are_allowed() {
        assert!(ALLOWED_ALGS.contains(&Algorithm::RS256));
        assert!(!ALLOWED_ALGS.contains(&Algorithm::HS256));
    }

    #[test]
    fn slot_health_format_reports_lag_and_retained() {
        let health = SlotHealth {
            name: "pgx_slot".into(),
            active: true,
            wal_status: Some("reserved".into()),
            confirmed_flush_lsn: Some(crate::replication::lsn::Lsn::parse("0/16B3748").unwrap()),
            restart_lsn: Some(crate::replication::lsn::Lsn::parse("0/16B3700").unwrap()),
            retained_wal_bytes: Some(8192),
            lag_bytes: Some(72),
        };
        let text = fmt_slot_health(&health);
        assert!(text.contains("slot=pgx_slot active=true wal_status=reserved"));
        assert!(text.contains("lag_bytes=72"));
        assert!(text.contains("retained_wal_bytes=8192"));
        assert!(text.contains("confirmed_flush_lsn=0/16B3748"));
    }

    #[test]
    fn slot_health_format_marks_unknown_values() {
        let health = SlotHealth {
            name: "fresh".into(),
            active: false,
            wal_status: None,
            confirmed_flush_lsn: None,
            restart_lsn: None,
            retained_wal_bytes: None,
            lag_bytes: None,
        };
        let text = fmt_slot_health(&health);
        assert!(text.contains("wal_status=- lag_bytes=- retained_wal_bytes=-"));
    }

    #[test]
    fn truncate_cell_caps_display_on_char_boundary() {
        assert_eq!(truncate_cell("abc"), "abc");
        let exact = "x".repeat(MAX_CELL_BYTES);
        assert_eq!(truncate_cell(&exact), exact.as_str());
        let over = "x".repeat(MAX_CELL_BYTES + 5);
        let out = truncate_cell(&over);
        assert!(out.starts_with(&"x".repeat(MAX_CELL_BYTES)));
        assert!(out.ends_with("[truncated 5 bytes]"), "{out}");
        // Multi-byte chars straddling the cap must not panic or split.
        let wide = "é".repeat(MAX_CELL_BYTES); // 2 bytes each
        let out = truncate_cell(&wide);
        assert!(out.contains("[truncated"), "{out}");
        assert!(out.len() <= MAX_CELL_BYTES + 32);
    }

    /// Real-PG proof (PGX_TEST_SOURCE_URL): the byte budget stops the
    /// stream well before MAX_ROWS when rows are large, a single row
    /// larger than the budget is not retained, and small results are
    /// unaffected. Note: this module is behind the `mcp` feature, so
    /// the CI env-gated step (default features) does not run it.
    #[tokio::test]
    async fn query_byte_budget_env_gated() {
        let Ok(url) = std::env::var("PGX_TEST_SOURCE_URL") else {
            return;
        };
        let handler = PgxMcpHandler {
            url: url.clone(),
            tls: false,
            allow_write: false,
        };
        let client = handler.connect().await.expect("connect");

        // 100 rows x 1 MiB: byte budget (8 MiB) stops at 8 rows.
        let (rows, truncated) = handler
            .run_query(
                &client,
                "SELECT repeat('x', 1048576) FROM generate_series(1, 100)",
            )
            .await
            .unwrap();
        assert_eq!(truncated, Some("bytes"));
        assert!(rows.len() <= 8, "retained {} rows", rows.len());
        assert!(!rows.is_empty());

        // One row larger than the whole budget: nothing retained.
        let (rows, truncated) = handler
            .run_query(&client, "SELECT repeat('x', 16777216)")
            .await
            .unwrap();
        assert_eq!(truncated, Some("bytes"));
        assert!(rows.is_empty());

        // Small result: no truncation, connection reusable after stops.
        let (rows, truncated) = handler.run_query(&client, "SELECT 1").await.unwrap();
        assert_eq!(truncated, None);
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn dlq_status_format_counts_only() {
        let depth = DlqDepth {
            live: 3,
            corrupt_lines: 1,
            oldest_created_at_epoch: Some(1_000),
        };
        let text = fmt_dlq_status(std::path::Path::new("/tmp/dlq.jsonl"), &depth, 1_600);
        assert_eq!(
            text,
            "path=/tmp/dlq.jsonl live=3 corrupt_lines=1 oldest_age_seconds=600"
        );
        let empty = fmt_dlq_status(
            std::path::Path::new("/tmp/dlq.jsonl"),
            &DlqDepth::default(),
            1_600,
        );
        assert!(empty.contains("live=0 corrupt_lines=0 oldest_age_seconds=-"));
    }

    #[test]
    fn dlq_status_corrupt_config_errors_instead_of_default_path() {
        // Corrupt config: error, never a silent default-path fallback.
        let err = config_dlq_path(Err(anyhow::anyhow!("bad toml"))).unwrap_err();
        assert!(format!("{err:?}").contains("config_load_failed"), "{err:?}");
        // No [dlq] section: legitimately no configured path.
        assert_eq!(config_dlq_path(Ok(Config::default())).unwrap(), None);
        // Configured path passes through.
        let cfg = Config {
            dlq: Some(crate::utils::config::DlqConfig {
                path: Some("/tmp/custom-dlq.jsonl".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            config_dlq_path(Ok(cfg)).unwrap().as_deref(),
            Some("/tmp/custom-dlq.jsonl")
        );
    }

    #[test]
    fn readme_tool_table_matches_registered_tools() {
        // README's "Available tools" table is what operators wire
        // their MCP client against; a renamed tool or parameter
        // would leave the docs naming a tool the server rejects
        // ("tool not found") or a parameter it silently ignores.
        // Compare both directions against the router's own list:
        // tool names, parameter names (input-schema properties),
        // and which parameters are required.
        let readme = include_str!("../../../README.md");
        let section = readme
            .split("### Available tools")
            .nth(1)
            .expect("README must keep the Available tools section");
        // name -> (documented params, documented required params)
        let mut documented: std::collections::BTreeMap<
            String,
            (
                std::collections::BTreeSet<String>,
                std::collections::BTreeSet<String>,
            ),
        > = Default::default();
        for line in section.lines() {
            let Some(row) = line.strip_prefix("| `") else {
                if !documented.is_empty() && !line.starts_with('|') {
                    break;
                }
                continue;
            };
            let Some((name, rest)) = row.split_once('`') else {
                continue;
            };
            let cells: Vec<&str> = rest.split('|').collect();
            let params_cell = cells.get(2).copied().unwrap_or("");
            let mut params = std::collections::BTreeSet::new();
            let mut required = std::collections::BTreeSet::new();
            let mut rest = params_cell;
            while let Some(open) = rest.find('`') {
                let after = &rest[open + 1..];
                let Some(close) = after.find('`') else { break };
                let token = &after[..close];
                // Only plain identifiers are parameter names; the
                // dlq_status row also backticks `[dlq].path` and a
                // filesystem path, which are not parameters.
                if !token.is_empty() && token.chars().all(|c| c.is_ascii_lowercase() || c == '_') {
                    params.insert(token.to_string());
                    if after[close + 1..].starts_with(" (required)") {
                        required.insert(token.to_string());
                    }
                }
                rest = &after[close + 1..];
            }
            documented.insert(name.to_string(), (params, required));
        }
        assert!(
            documented.len() >= 5,
            "parsed too few README tool rows: {documented:?}"
        );

        let registered = PgxMcpHandler::tool_router().list_all();
        let registered_names: std::collections::BTreeSet<String> =
            registered.iter().map(|t| t.name.to_string()).collect();
        let documented_names: std::collections::BTreeSet<String> =
            documented.keys().cloned().collect();
        assert_eq!(
            documented_names, registered_names,
            "README MCP tool table and registered tools diverge"
        );
        for tool in &registered {
            let (doc_params, doc_required) = &documented[tool.name.as_ref()];
            let schema_params: std::collections::BTreeSet<String> = tool
                .input_schema
                .get("properties")
                .and_then(|p| p.as_object())
                .map(|props| props.keys().cloned().collect())
                .unwrap_or_default();
            assert_eq!(
                doc_params, &schema_params,
                "README parameters for MCP tool {} diverge from its input schema",
                tool.name
            );
            let schema_required: std::collections::BTreeSet<String> = tool
                .input_schema
                .get("required")
                .and_then(|r| r.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            assert_eq!(
                doc_required, &schema_required,
                "README required parameters for MCP tool {} diverge from its input schema",
                tool.name
            );
        }
    }
}
