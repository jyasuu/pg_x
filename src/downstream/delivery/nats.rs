use anyhow::{Context, Result};

/// Connect to NATS, applying the operator CA bundle
/// (`PGX_TLS_CA`/`PGSSLROOTCERT`) on `tls://`/`wss://` URLs.
/// async-nats verifies against the system root store, so a server
/// behind a private CA could never verify before this. Note the
/// async-nats semantics differ from RabbitMQ/HTTP: a configured
/// bundle *replaces* the system roots instead of adding to them, so
/// the bundle must contain every CA the server chain needs. Plain
/// `nats://` ignores the bundle — `add_root_certificates` would
/// force TLS on every server, and `PGX_TLS_CA` set for PostgreSQL
/// must not upgrade a plaintext broker connection. A malformed
/// bundle fails loudly here instead of yielding an empty root store.
///
/// On TLS URLs the `PGX_TLS_CERT`/`PGX_TLS_KEY` client identity is
/// presented too (mTLS, e.g. a server with `verify: true`); the
/// libpq `PGSSLCERT`/`PGSSLKEY` pair stays PostgreSQL-only, and
/// plain `nats://` ignores the identity for the same reason it
/// ignores the CA bundle (`add_client_certificate` also forces TLS).
pub async fn connect_nats(url: &str) -> Result<async_nats::Client> {
    let mut options = async_nats::ConnectOptions::new();
    if url_requests_tls(url) {
        if let Some((path, pem)) = crate::utils::tls::extra_ca_pem()? {
            let pem = String::from_utf8_lossy(&pem);
            crate::utils::tls::parse_pem_certs(&pem, &path)?;
            options = options.add_root_certificates(path.into());
        }
        if let Some((cert, key)) = crate::utils::tls::pgx_identity_paths()? {
            options = options.add_client_certificate(cert.into(), key.into());
        }
    }
    Ok(async_nats::connect_with_options(url, options).await?)
}

fn url_requests_tls(url: &str) -> bool {
    url.split(',').any(|server| {
        let server = server.trim().to_ascii_lowercase();
        server.starts_with("tls://") || server.starts_with("wss://")
    })
}

/// NATS JetStream publisher handle shared by the sink seams.
///
/// Hides client construction, stream provisioning, and the per-message
/// JetStream publish (subject, headers, body) behind small methods.
pub struct Nats {
    // Held so the client connection stays open for the handle's lifetime.
    _client: async_nats::Client,
    jetstream: async_nats::jetstream::Context,
}

impl Nats {
    pub async fn connect(url: &str) -> Result<Self> {
        let client = connect_nats(url).await.with_context(|| {
            format!(
                "Failed to connect to NATS at {}",
                crate::utils::db::redact_url(url)
            )
        })?;
        let jetstream = async_nats::jetstream::new(client.clone());

        Ok(Self {
            _client: client,
            jetstream,
        })
    }

    /// Create the named JetStream stream (capturing `subject`) if missing.
    pub async fn ensure_stream(&self, stream: &str, subject: &str) -> Result<()> {
        self.jetstream
            .get_or_create_stream(async_nats::jetstream::stream::Config {
                name: stream.to_string(),
                subjects: vec![subject.to_string()],
                ..Default::default()
            })
            .await
            .map_err(|e| {
                anyhow::anyhow!("Failed to get or create JetStream stream {stream}: {e}")
            })?;
        Ok(())
    }

    /// Publish `body` to `subject` with the given headers and wait for the
    /// server's persistence ack.
    pub async fn publish(
        &self,
        subject: &str,
        headers: &[(String, String)],
        body: impl AsRef<[u8]>,
    ) -> Result<()> {
        let mut map = async_nats::HeaderMap::new();
        for (k, v) in headers {
            map.insert(k.as_str(), v.as_str());
        }

        let ack = if headers.is_empty() {
            self.jetstream
                .publish(subject.to_string(), body.as_ref().to_vec().into())
                .await
                .map_err(|e| anyhow::anyhow!("JetStream publish failed: {e}"))?
        } else {
            self.jetstream
                .publish_with_headers(subject.to_string(), map, body.as_ref().to_vec().into())
                .await
                .map_err(|e| anyhow::anyhow!("JetStream publish failed: {e}"))?
        };

        ack.await.map_err(|e| {
            let msg = e.to_string();
            if msg.contains("no responders") {
                anyhow::anyhow!(
                    "JetStream publish failed: no stream captures subject \
                     '{subject}' — create one with --nats-create-stream or via \
                     the NATS CLI"
                )
            } else {
                anyhow::anyhow!("JetStream publish not acknowledged: {msg}")
            }
        })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::url_requests_tls;

    #[test]
    fn operator_ca_applies_only_to_tls_urls() {
        assert!(url_requests_tls("tls://broker:4222"));
        assert!(url_requests_tls("wss://broker:443"));
        assert!(url_requests_tls("nats://a:4222, tls://b:4222"));
        assert!(!url_requests_tls("nats://broker:4222"));
        assert!(!url_requests_tls("broker:4222"));
    }
}
