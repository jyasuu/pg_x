use anyhow::{Context, Result};
#[cfg(unix)]
use async_memcached::AsciiProtocol;
use async_trait::async_trait;
use redis::AsyncCommands;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

use super::r#trait::ConsumeSink;

/// Per-attempt bound for KV connect and writes. A cache write that has
/// not answered in 10 s (same budget as the RabbitMQ publish path) is
/// a hung/blackholed server, not a slow one: without a bound the
/// consume loop wedges on it forever — no retry, no DLQ, the source
/// message never acked or nacked.
const KV_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolve a `memcached://` URL to a socket address, loudly.
///
/// The previous hand-parse silently substituted 127.0.0.1 when the
/// host was missing (connecting to possibly the wrong server) and
/// silently dropped userinfo, path, and query — an operator who
/// wrote credentials or options into the URL believed they applied.
#[cfg(unix)]
fn memcached_addr(parsed: &url::Url) -> Result<String> {
    if !parsed.username().is_empty() || parsed.password().is_some() {
        anyhow::bail!(
            "memcached:// URLs do not support credentials; \
             remove the userinfo (the connection is unauthenticated)"
        );
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        anyhow::bail!("memcached:// URLs do not support query or fragment parts");
    }
    if !matches!(parsed.path(), "" | "/") {
        anyhow::bail!(
            "memcached:// URLs do not support a path (got '{}')",
            parsed.path()
        );
    }
    let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or_else(|| {
        anyhow::anyhow!(
            "memcached:// URL has no host; refusing to guess 127.0.0.1 \
                 (write memcached://127.0.0.1 explicitly if that is intended)"
        )
    })?;
    let port = parsed.port().unwrap_or(11211);
    // host_str keeps IPv6 brackets, so this is already a valid
    // socket-address spelling for both families.
    Ok(format!("{host}:{port}"))
}

enum KvConnection {
    Redis(redis::aio::MultiplexedConnection),
    #[cfg(unix)]
    Memcached(async_memcached::Client),
}

pub struct KvConsumeSink {
    url: String,
    timeout: Duration,
    /// `None` after a failed attempt: the next send reconnects first.
    /// A dead connection (server restart) otherwise fails every later
    /// message for the life of the process.
    conn: Arc<Mutex<Option<KvConnection>>>,
    key_prefix: String,
    key_field: Option<String>,
    ttl: u64,
}

impl KvConsumeSink {
    pub async fn connect(
        url: &str,
        key_prefix: &str,
        key_field: Option<String>,
        ttl: u64,
    ) -> Result<Self> {
        Self::connect_with_timeout(url, key_prefix, key_field, ttl, KV_TIMEOUT).await
    }

    async fn connect_with_timeout(
        url: &str,
        key_prefix: &str,
        key_field: Option<String>,
        ttl: u64,
        timeout: Duration,
    ) -> Result<Self> {
        let conn = Self::open(url, timeout).await?;
        Ok(Self {
            url: url.to_string(),
            timeout,
            conn: Arc::new(Mutex::new(Some(conn))),
            key_prefix: key_prefix.to_string(),
            key_field,
            ttl,
        })
    }

    async fn open(url: &str, timeout: Duration) -> Result<KvConnection> {
        let parsed = url::Url::parse(url)
            .with_context(|| format!("Invalid KV URL: {}", crate::utils::db::redact_url(url)))?;

        match parsed.scheme() {
            // Exact match: a prefix check also accepted `redisfoo://`,
            // which then failed (or worse, parsed) inside the redis
            // crate with an unrelated error.
            "redis" | "rediss" => {
                let client = redis::Client::open(url).with_context(|| {
                    format!(
                        "Failed to open Redis client: {}",
                        crate::utils::db::redact_url(url)
                    )
                })?;
                let c = tokio::time::timeout(timeout, client.get_multiplexed_async_connection())
                    .await
                    .map_err(|_| anyhow::anyhow!("Timed out connecting to Redis"))?
                    .with_context(|| "Failed to connect to Redis")?;
                Ok(KvConnection::Redis(c))
            }
            #[cfg(unix)]
            "memcached" => {
                let addr = memcached_addr(&parsed)?;
                let c = tokio::time::timeout(timeout, async_memcached::Client::new(&addr))
                    .await
                    .map_err(|_| anyhow::anyhow!("Timed out connecting to Memcached at {}", addr))?
                    .with_context(|| format!("Failed to connect to Memcached at {}", addr))?;
                Ok(KvConnection::Memcached(c))
            }
            #[cfg(not(unix))]
            "memcached" => {
                anyhow::bail!("Memcached is not supported on this platform")
            }
            other => {
                anyhow::bail!(
                    "Unsupported KV URL scheme '{}' (expected redis:// or memcached://)",
                    other
                )
            }
        }
    }

    fn extract_key(&self, doc: &Value, msg_id: Option<&str>) -> String {
        extract_key_impl(&self.key_prefix, self.key_field.as_deref(), doc, msg_id)
    }

    async fn write_once(&self, key: &str, value: &str) -> Result<()> {
        let mut guard = self.conn.lock().await;
        if guard.is_none() {
            *guard = Some(Self::open(&self.url, self.timeout).await?);
        }
        let conn = guard.as_mut().expect("connection just ensured");
        let result = tokio::time::timeout(self.timeout, async {
            match conn {
                KvConnection::Redis(c) => {
                    // SET EX in one command: a separate EXPIRE left a
                    // crash window with no TTL on the key.
                    if self.ttl > 0 {
                        let _: () = c
                            .set_ex(key, value, self.ttl)
                            .await
                            .with_context(|| format!("Redis SET failed for key '{}'", key))?;
                    } else {
                        let _: () = c
                            .set(key, value)
                            .await
                            .with_context(|| format!("Redis SET failed for key '{}'", key))?;
                    }
                    Ok::<(), anyhow::Error>(())
                }
                #[cfg(unix)]
                KvConnection::Memcached(c) => {
                    let ttl = if self.ttl > 0 {
                        Some(self.ttl as i64)
                    } else {
                        None
                    };
                    c.set(key, value.as_bytes(), ttl, None)
                        .await
                        .with_context(|| format!("Memcached SET failed for key '{}'", key))?;
                    Ok(())
                }
            }
        })
        .await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                // Protocol state is unknown after an error; drop the
                // connection so the retry (or next message) reconnects.
                *guard = None;
                Err(e)
            }
            Err(_) => {
                *guard = None;
                anyhow::bail!(
                    "KV write for key '{}' timed out after {:?}",
                    key,
                    self.timeout
                )
            }
        }
    }
}

fn extract_key_impl(
    key_prefix: &str,
    key_field: Option<&str>,
    doc: &Value,
    msg_id: Option<&str>,
) -> String {
    let suffix = key_field.and_then(|kf| match doc {
        Value::Object(m) => m.get(kf).map(|v| match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        }),
        _ => None,
    });
    let suffix = suffix.unwrap_or_else(|| match msg_id {
        Some(id) => id.to_string(),
        None => uuid::Uuid::new_v4().to_string(),
    });
    format!("{}{}", key_prefix, suffix)
}

#[async_trait]
impl ConsumeSink for KvConsumeSink {
    fn name(&self) -> &str {
        "kv"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        let key = self.extract_key(doc, msg_id);
        let value = serde_json::to_string(doc)?;
        // One reconnect+retry: the write is an idempotent SET of the
        // same key/value, so a first attempt that actually landed
        // (response lost) is overwritten with identical content.
        match self.write_once(&key, &value).await {
            Ok(()) => Ok(()),
            Err(first) => self
                .write_once(&key, &value)
                .await
                .with_context(|| format!("KV write failed after reconnect (first: {first:#})")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_key_with_field_string() {
        let doc = json!({"id": "abc123", "name": "test"});
        assert_eq!(
            extract_key_impl("pfx:", Some("id"), &doc, None),
            "pfx:abc123"
        );
    }

    #[test]
    fn extract_key_with_field_number() {
        let doc = json!({"user_id": 42, "name": "test"});
        assert_eq!(extract_key_impl("", Some("user_id"), &doc, None), "42");
    }

    #[test]
    fn extract_key_without_field_falls_back_to_uuid() {
        let doc = json!({"name": "test"});
        let key = extract_key_impl("", None, &doc, None);
        assert_eq!(key.len(), 36);
        uuid::Uuid::parse_str(&key).unwrap();
    }

    #[test]
    fn extract_key_with_missing_field() {
        let doc = json!({"id": "abc123"});
        let key = extract_key_impl("pfx:", Some("missing_field"), &doc, None);
        assert!(key.starts_with("pfx:"));
        assert_eq!(key.len(), 40);
    }

    #[test]
    fn extract_key_with_msg_id_falls_back_to_msg_id() {
        let doc = json!({"name": "test"});
        assert_eq!(
            extract_key_impl("pfx:", None, &doc, Some("msg-7")),
            "pfx:msg-7"
        );
    }

    #[test]
    fn extract_key_explicit_field_wins_over_msg_id() {
        let doc = json!({"id": "abc123"});
        assert_eq!(
            extract_key_impl("pfx:", Some("id"), &doc, Some("msg-7")),
            "pfx:abc123"
        );
    }

    /// A server that accepts the TCP connection and then never speaks:
    /// connect/write must error within the bound instead of wedging
    /// the consume loop forever.
    #[tokio::test]
    async fn blackhole_kv_server_times_out_instead_of_hanging() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Answer +OK to handshake commands (CLIENT SETINFO etc.) so
        // connect succeeds, then go silent on the SET itself: this
        // exercises the write bound, not just the connect bound.
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let chunk = &buf[..n];
                                let is_set = chunk.windows(7).any(|w| w == b"\r\nSET\r\n");
                                if chunk.windows(5).any(|w| w == b"HELLO") {
                                    // Minimal RESP3 HELLO reply.
                                    let _ = sock
                                        .write_all(
                                            b"%2\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$5\r\n7.0.0\r\n",
                                        )
                                        .await;
                                } else if !is_set {
                                    let _ = sock.write_all(b"+OK\r\n").await;
                                }
                            }
                        }
                    }
                });
            }
        });
        let url = format!("redis://{}", addr);
        let started = std::time::Instant::now();
        let sink = KvConsumeSink::connect_with_timeout(
            &url,
            "pfx:",
            Some("id".to_string()),
            0,
            Duration::from_millis(200),
        )
        .await;
        let result = match sink {
            Ok(sink) => sink.send(&json!({"id": "1"}), None).await,
            Err(e) => Err(e),
        };
        assert!(result.is_err(), "blackhole KV server must error");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "must fail within the bound, took {:?}",
            started.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn memcached_addr_rejects_silently_dropped_url_parts() {
        let ok = |u: &str| memcached_addr(&url::Url::parse(u).unwrap());
        assert_eq!(ok("memcached://cache:11211").unwrap(), "cache:11211");
        assert_eq!(ok("memcached://cache").unwrap(), "cache:11211");
        assert_eq!(ok("memcached://[::1]").unwrap(), "[::1]:11211");
        // Missing host used to silently become 127.0.0.1.
        assert!(ok("memcached:///path").is_err());
        // Credentials / options used to be silently ignored.
        assert!(ok("memcached://user:pass@cache").is_err());
        assert!(ok("memcached://cache?timeout=1").is_err());
        assert!(ok("memcached://cache/db").is_err());
    }
}
