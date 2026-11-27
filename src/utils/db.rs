use anyhow::{Context, Result};
use tokio_postgres::Client;

use super::tls;

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Connect to Postgres using a URL, optionally with TLS.
/// Returns a connected `tokio_postgres::Client`.
/// The connection task is spawned on the Tokio runtime and runs in the background.
pub async fn connect(url: &str, use_tls: bool) -> Result<Client> {
    let connector = tls::build_tls(use_tls)?;
    let (client, connection) =
        tokio::time::timeout(CONNECT_TIMEOUT, tokio_postgres::connect(url, connector))
            .await
            .map_err(|_| {
                anyhow::anyhow!("Connection timed out after {}s", CONNECT_TIMEOUT.as_secs())
            })?
            .with_context(|| format!("Failed to connect to: {}", redact_url(url)))?;

    // Spawn the connection driver; it will log errors via tracing
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::error!(error = %e, "postgres connection error");
        }
    });

    Ok(client)
}

/// Mask any password in a connection string so it is safe to put in error
/// messages, logs, and MCP tool responses. Handles URL form
/// (`postgres://user:pw@host/db`, `?password=pw`) and key/value form
/// (`host=h password=pw`).
pub fn redact_url(raw: &str) -> String {
    if let Ok(mut u) = url::Url::parse(raw) {
        if u.password().is_some() {
            let _ = u.set_password(Some("***"));
        }
        let pairs: Vec<(String, String)> = u
            .query_pairs()
            .map(|(k, v)| {
                let v = if k.eq_ignore_ascii_case("password") {
                    "***".to_string()
                } else {
                    v.into_owned()
                };
                (k.into_owned(), v)
            })
            .collect();
        if !pairs.is_empty() {
            u.query_pairs_mut().clear().extend_pairs(pairs);
        }
        return u.to_string();
    }
    raw.split_whitespace()
        .map(|kv| {
            if kv.to_ascii_lowercase().starts_with("password=") {
                "password=***".to_string()
            } else {
                kv.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod redact_tests {
    use super::redact_url;

    #[test]
    fn masks_url_password() {
        let out = redact_url("postgres://alice:s3cret@db:5432/app");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("alice"), "{out}");
    }

    #[test]
    fn masks_query_password() {
        let out = redact_url("postgres://alice@db/app?password=s3cret&sslmode=require");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("sslmode=require"), "{out}");
    }

    #[test]
    fn masks_keyvalue_password() {
        let out = redact_url("host=db user=alice password=s3cret dbname=app");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("dbname=app"), "{out}");
    }

    #[test]
    fn leaves_passwordless_url_intact() {
        assert_eq!(redact_url("postgres://db/app"), "postgres://db/app");
    }
}
