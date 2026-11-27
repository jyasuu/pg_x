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

use crate::utils::config::Config;
use crate::utils::db;
use crate::utils::format::pg_cell_to_string;

#[derive(Args, Clone, Debug)]
pub struct McpArgs {
    /// Transport type (stdio or sse)
    #[arg(long, default_value = "stdio")]
    pub transport: String,

    /// Host to bind (SSE transport only)
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Port to bind (SSE transport only)
    #[arg(long, default_value_t = 3100)]
    pub port: u16,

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
    let body = tokio::time::timeout(JWKS_FETCH_TIMEOUT, async {
        reqwest::get(uri).await?.error_for_status()?.text().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("JWKS fetch timed out"))??;
    Ok(serde_json::from_str(&body)?)
}

impl OAuthValidator {
    async fn discover(issuer: &str, audience: Option<String>) -> Result<Self> {
        let issuer = issuer.trim_end_matches('/').to_string();
        let config_url = format!("{}/.well-known/openid-configuration", issuer);
        let oidc: OidcConfig = reqwest::get(&config_url).await?.json().await?;
        if oidc.issuer.trim_end_matches('/') != issuer {
            anyhow::bail!(
                "OIDC issuer mismatch: provider reports '{}', expected '{}'",
                oidc.issuer,
                issuer
            );
        }
        let jwks = fetch_jwks(&oidc.jwks_uri).await?;
        eprintln!("Loaded {} JWK(s) from {}", jwks.keys.len(), oidc.jwks_uri);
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
                eprintln!("JWKS refresh failed: {e}");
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
    /// Returns the rows (capped at MAX_ROWS) and whether more were available.
    async fn run_query(
        &self,
        client: &tokio_postgres::Client,
        sql: &str,
    ) -> Result<(Vec<tokio_postgres::Row>, bool), tokio_postgres::Error> {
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
            while let Some(row) = stream.try_next().await? {
                if rows.len() == MAX_ROWS {
                    return Ok((rows, true));
                }
                rows.push(row);
            }
            Ok((rows, false))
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
                    out.push_str(&cell);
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
        description = "Execute a SQL query against the connected database and return formatted results (read-only unless the server was started with --allow-write; capped at 1000 rows)"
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
        if truncated {
            result.push_str(&format!("(truncated at {MAX_ROWS} rows)\n"));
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
        let cfg = Config::load().unwrap_or_default();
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

pub async fn run(url: String, args: McpArgs, use_tls: bool) -> Result<()> {
    match args.transport.as_str() {
        "stdio" => {
            let handler = PgxMcpHandler {
                url,
                tls: use_tls,
                allow_write: args.allow_write,
            };
            let service = handler.serve(stdio()).await?;
            eprintln!("pgx MCP server ready (stdio transport)");
            service.waiting().await?;
        }
        "sse" => {
            let addr = format!("{}:{}", args.host, args.port);

            // Never expose an unauthenticated SQL endpoint beyond this machine.
            if args.oauth_issuer.is_none() && args.token.is_none() && !is_loopback_host(&args.host)
            {
                anyhow::bail!(
                    "Refusing to listen on {} without authentication: pass --token or \
                     --oauth-issuer, or bind to 127.0.0.1",
                    args.host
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
                eprintln!("OIDC issuer: {}", issuer);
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
            eprintln!(
                "pgx MCP server ready (SSE transport, listening on {})",
                addr
            );

            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    tokio::signal::ctrl_c().await.ok();
                })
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
}
