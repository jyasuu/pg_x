use anyhow::{bail, Context, Result};
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::{Client, Connection, Socket};

use super::tls;

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Connect to Postgres using a URL, optionally with TLS.
/// Returns a connected `tokio_postgres::Client`.
/// The connection task is spawned on the Tokio runtime and runs in the background.
pub async fn connect(url: &str, use_tls: bool) -> Result<Client> {
    let connector = tls::build_tls(use_tls)?;
    let (client, connection) = connect_bounded(url, connector).await?;

    // Spawn the connection driver; it will log errors via tracing
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::error!(error = %e, "postgres connection error");
        }
    });

    Ok(client)
}

/// `tokio_postgres::connect` with a hard deadline. The bare call waits
/// forever on a blackholed peer (accepts TCP, never speaks, or stalls
/// auth), wedging startup/reconnect loops that hold a slot; every
/// production connect path goes through here so the bound cannot drift.
pub async fn connect_bounded<T>(
    url: &str,
    connector: T,
) -> Result<(Client, Connection<Socket, T::Stream>)>
where
    T: MakeTlsConnect<Socket>,
{
    connect_bounded_within(url, connector, CONNECT_TIMEOUT).await
}

/// Parse a connection string, tightening TCP keepalive unless the
/// operator set any `keepalives*` option themselves.
///
/// tokio-postgres defaults to keepalive idle of 2 hours, so a connection
/// that blackholes *after* connecting (partition, dead host, no FIN) is
/// only detected hours later on paths with no application-level deadline
/// of their own — notably the snapshot/backfill copy, where a stalled
/// row stream otherwise wedges the copy (and slot WAL retention) while
/// the process looks alive, and a legitimately slow scan makes a
/// per-row stall deadline unsafe. Kernel keepalive probes distinguish a
/// dead peer from a slow query: idle 30 s, probe every 10 s, 3 retries
/// declares the peer dead within ~60 s of silence. An explicit
/// `keepalives*` in the connection string (URL query or key=value form)
/// is respected as-is, including `keepalives=0`.
fn parse_config(url: &str) -> Result<tokio_postgres::Config> {
    let mut config: tokio_postgres::Config = url
        .parse()
        .with_context(|| format!("Failed to parse connection string: {}", redact_url(url)))?;
    if !url.to_ascii_lowercase().contains("keepalives") {
        config.keepalives(true);
        config.keepalives_idle(std::time::Duration::from_secs(30));
        config.keepalives_interval(std::time::Duration::from_secs(10));
        config.keepalives_retries(3);
    }
    Ok(config)
}

/// Check a connection string parses, without connecting. Used where a
/// URL is stored for later (`profiles add`/`edit`): a typo saved
/// silently only surfaces at connect time, far from the mistake. An
/// empty string parses as an all-defaults config, so reject it
/// explicitly — a stored profile with no URL is never intended. The
/// parse error carries the redacted URL only.
pub fn validate_connection_string(url: &str) -> Result<()> {
    if url.trim().is_empty() {
        anyhow::bail!("connection URL must not be empty");
    }
    parse_config(url).map(|_| ())
}

/// True when the connection string demands TLS (`sslmode=require`).
/// Paths with no `--tls` flag of their own (the Postgres sink applier,
/// shared by `dlq replay postgres`) use this to decide whether a build
/// without the `tls` feature must fail loudly instead of silently
/// connecting in plain text the operator explicitly forbade. With the
/// feature built, the rustls connector is always offered and the
/// parsed `ssl_mode` governs: `prefer` (the default) attempts TLS and
/// falls back only when the server refuses it, `disable` stays plain.
pub fn sslmode_requires_tls(url: &str) -> Result<bool> {
    let config = parse_config(url)?;
    Ok(config.get_ssl_mode() == tokio_postgres::config::SslMode::Require)
}

/// Connection parts for the raw replication-protocol client, derived
/// from the same parsed `Config` the management connection uses.
///
/// `pgx replicate` previously hand-parsed the URL with `url::Url`, so
/// the two planes could silently disagree about where they were
/// connecting: a Unix-socket host (`?host=/var/run/postgresql`) sent
/// the management connection to the socket and the replication stream
/// to 127.0.0.1:5432; percent-encoded credentials
/// (`postgres://u:p%40ss@h/db`) authenticated on one plane and failed
/// on the other; a missing user/database became empty strings instead
/// of the OS user / username defaults; and the key=value form every
/// other command accepts was rejected outright. Deriving both planes
/// from one parse removes the divergence; shapes the single-TCP-host
/// replication client cannot honour (Unix socket, multiple hosts,
/// `hostaddr`) fail loudly here instead of connecting somewhere else.
pub struct ReplicationParts {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
}

pub fn replication_parts(url: &str) -> Result<ReplicationParts> {
    let config = parse_config(url)?;
    if !config.get_hostaddrs().is_empty() {
        bail!(
            "connection string uses hostaddr, which pgx replicate does not support; \
             name the host directly: {}",
            redact_url(url)
        );
    }
    let host = match config.get_hosts() {
        [tokio_postgres::config::Host::Tcp(host)] => host.clone(),
        [tokio_postgres::config::Host::Unix(dir)] => bail!(
            "connection string uses the Unix socket in {}, which pgx replicate \
             does not support; use a TCP host (host=127.0.0.1) instead",
            dir.display()
        ),
        [] => bail!("connection string names no host: {}", redact_url(url)),
        hosts => bail!(
            "connection string names {} hosts, which pgx replicate does not \
             support; name exactly one: {}",
            hosts.len(),
            redact_url(url)
        ),
    };
    let port = match config.get_ports() {
        [] => 5432,
        [port] => *port,
        ports => bail!(
            "connection string names {} ports for one host: {}",
            ports.len(),
            redact_url(url)
        ),
    };
    let user = config
        .get_user()
        .filter(|u| !u.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "connection string names no user, which pgx replicate requires \
                 explicitly: {}",
                redact_url(url)
            )
        })?
        .to_string();
    let password = match config.get_password() {
        Some(bytes) => std::str::from_utf8(bytes)
            .context("password in connection string is not valid UTF-8")?
            .to_string(),
        None => String::new(),
    };
    // Mirror the server-side default tokio-postgres relies on: no
    // dbname means the database named after the user.
    let database = config
        .get_dbname()
        .filter(|d| !d.is_empty())
        .unwrap_or(&user)
        .to_string();
    Ok(ReplicationParts {
        host,
        port,
        user,
        password,
        database,
    })
}

async fn connect_bounded_within<T>(
    url: &str,
    connector: T,
    bound: std::time::Duration,
) -> Result<(Client, Connection<Socket, T::Stream>)>
where
    T: MakeTlsConnect<Socket>,
{
    let config = parse_config(url)?;
    tokio::time::timeout(bound, config.connect(connector))
        .await
        .map_err(|_| anyhow::anyhow!("Connection timed out after {}s", bound.as_secs()))?
        .with_context(|| format!("Failed to connect to: {}", redact_url(url)))
}

/// True when a tokio-postgres failure means the connection itself is
/// gone (server restart, terminated backend, dropped network), as
/// opposed to the server answering with a SQL error. Only the former
/// is worth a reconnect-and-retry: a SQL error would fail identically
/// on a fresh connection.
///
/// The SQLSTATE check matters: a query issued in the window between
/// `pg_terminate_backend` and the socket closing comes back as a
/// FATAL error *with* a code (57P01 admin_shutdown), so "has a code"
/// alone does not mean the connection is usable. Class 08 is
/// connection_exception; 57P01/57P02/57P03 are admin shutdown, crash
/// shutdown, and cannot-connect-now.
pub fn is_connection_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<tokio_postgres::Error>()
            .is_some_and(|e| {
                e.is_closed()
                    || match e.code() {
                        None => true,
                        Some(code) => {
                            let code = code.code();
                            code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03")
                        }
                    }
            })
    })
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
                let lk = k.to_ascii_lowercase();
                let v = if lk.contains("password")
                    || lk.contains("token")
                    || lk.contains("secret")
                    || lk.contains("api_key")
                    || lk.contains("apikey")
                {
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
                mask_unparseable_url(kv)
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Mask credentials in a token `url::Url` refused (bad port, bad
/// percent-encoding, ...). This is exactly the string that lands in
/// the "failed to parse" error, so returning it raw leaks the
/// password the operator just mistyped around. Userinfo password:
/// between the first `:` after `://` and the last `@` of the
/// authority (passwords may contain `@`). Sensitive query params
/// are masked by key, value running to the next `&`.
fn mask_unparseable_url(token: &str) -> String {
    let mut out = token.to_string();
    if let Some(scheme_end) = out.find("://") {
        let rest = &out[scheme_end + 3..];
        let authority_len = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        if let Some(at) = rest[..authority_len].rfind('@') {
            if let Some(colon) = rest[..at].find(':') {
                let start = scheme_end + 3 + colon + 1;
                let end = scheme_end + 3 + at;
                out.replace_range(start..end, "***");
            }
        }
    }
    for key in ["password=", "token=", "secret=", "api_key=", "apikey="] {
        let mut search_from = 0;
        // Recompute the lowercase copy each round: masking changes
        // lengths, so positions from a stale copy would drift.
        while let Some(pos) = out.to_ascii_lowercase()[search_from..].find(key) {
            let value_start = search_from + pos + key.len();
            // Only mask in query position, not a path segment that
            // happens to contain the key text.
            let before = &out[..search_from + pos];
            if before.contains('?') || before.contains('&') {
                let value_end = out[value_start..]
                    .find('&')
                    .map(|i| value_start + i)
                    .unwrap_or(out.len());
                out.replace_range(value_start..value_end, "***");
                search_from = value_start + 3;
            } else {
                search_from = value_start;
            }
        }
    }
    out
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
    fn masks_password_containing_at_sign() {
        // The old first-'@' masker leaked the fragment after the '@'
        // inside the password ("p@ss" -> "****@ss@host").
        let out = redact_url("postgres://alice:p@ss@db:5432/app");
        assert!(!out.contains("ss@db"), "{out}");
        assert!(!out.contains("p@ss"), "{out}");
    }

    #[test]
    fn masks_sensitive_query_keys() {
        let out = redact_url(
            "https://hooks.example.com/x?api_key=s3cret&access_token=t0ken&sslmode=require",
        );
        assert!(!out.contains("s3cret"), "{out}");
        assert!(!out.contains("t0ken"), "{out}");
        assert!(out.contains("sslmode=require"), "{out}");
    }

    #[test]
    fn masks_password_in_unparseable_url() {
        // Bad port: url::Url refuses, and this string is what the
        // "failed to parse" error prints — it must not carry the
        // password raw.
        let out =
            redact_url("postgres://alice:s3cret@db:badport/app?password=hunter2&sslmode=require");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        assert!(out.contains("alice"), "{out}");
        assert!(out.contains("sslmode=require"), "{out}");
    }

    #[test]
    fn leaves_passwordless_url_intact() {
        assert_eq!(redact_url("postgres://db/app"), "postgres://db/app");
    }
}

#[cfg(test)]
mod connect_tests {
    use super::{connect_bounded_within, parse_config, replication_parts, sslmode_requires_tls};

    /// The replication plane must derive host/credentials from the same
    /// parse as the management connection: percent-decoding applied,
    /// key=value form accepted, dbname defaulting to the user, and
    /// shapes the raw client cannot honour (Unix socket, multiple
    /// hosts, no user) failing loudly instead of silently connecting
    /// to 127.0.0.1 with empty credentials.
    #[test]
    fn replication_parts_match_management_parse() {
        let p = replication_parts("postgres://u%40corp:p%40ss@db.example:5433/app").unwrap();
        assert_eq!(
            (
                p.host.as_str(),
                p.port,
                p.user.as_str(),
                p.password.as_str(),
                p.database.as_str()
            ),
            ("db.example", 5433, "u@corp", "p@ss", "app")
        );
        let p = replication_parts("host=db.example user=alice").unwrap();
        assert_eq!(
            (p.host.as_str(), p.port, p.database.as_str()),
            ("db.example", 5432, "alice")
        );
        for bad in [
            "postgres://alice@/app?host=/var/run/postgresql",
            "host=/var/run/postgresql user=alice dbname=app",
            "host=a,b user=alice dbname=app",
            "postgres://db.example/app",
            "user=alice dbname=app",
        ] {
            assert!(replication_parts(bad).is_err(), "{bad}");
        }
    }

    /// `sslmode=require` in a target URL must be visible to paths with
    /// no `--tls` flag, in both URL and key=value forms; absent/prefer/
    /// disable must not be misread as a demand.
    #[test]
    fn sslmode_require_detected() {
        assert!(sslmode_requires_tls("postgres://u@h/db?sslmode=require").unwrap());
        assert!(sslmode_requires_tls("host=h dbname=db sslmode=require").unwrap());
        assert!(!sslmode_requires_tls("postgres://u@h/db").unwrap());
        assert!(!sslmode_requires_tls("postgres://u@h/db?sslmode=prefer").unwrap());
        assert!(!sslmode_requires_tls("postgres://u@h/db?sslmode=disable").unwrap());
        assert!(sslmode_requires_tls("postgres://u@h/db?sslmode=bogus").is_err());
    }
    use std::time::Duration;

    /// Default keepalive idle (2 h in tokio-postgres) would leave a
    /// blackholed snapshot/backfill copy undetected for hours; the shared
    /// connect path tightens it to ~60 s dead-peer detection.
    #[test]
    fn keepalive_tightened_by_default() {
        let config = parse_config("postgres://u@127.0.0.1:5432/db").unwrap();
        assert!(config.get_keepalives());
        assert_eq!(config.get_keepalives_idle(), Duration::from_secs(30));
        assert_eq!(
            config.get_keepalives_interval(),
            Some(Duration::from_secs(10))
        );
        assert_eq!(config.get_keepalives_retries(), Some(3));
    }

    /// An operator who set any keepalives* option keeps their setting,
    /// including disabling keepalive entirely.
    #[test]
    fn explicit_keepalive_settings_respected() {
        let config = parse_config("postgres://u@127.0.0.1/db?keepalives=0").unwrap();
        assert!(!config.get_keepalives());

        let config = parse_config("host=127.0.0.1 dbname=db keepalives_idle=600").unwrap();
        assert_eq!(config.get_keepalives_idle(), Duration::from_secs(600));
        assert_eq!(config.get_keepalives_interval(), None);
    }

    /// A peer that accepts TCP and never speaks must fail at the bound,
    /// not hang startup/reconnect forever.
    #[tokio::test]
    async fn blackhole_peer_times_out_at_bound() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let url = format!("postgres://u@127.0.0.1:{}/db", addr.port());
        let started = std::time::Instant::now();
        let err =
            match connect_bounded_within(&url, tokio_postgres::NoTls, Duration::from_millis(200))
                .await
            {
                Ok(_) => panic!("blackhole peer must not connect"),
                Err(e) => e,
            };
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
