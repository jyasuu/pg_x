//! TLS connection support for PostgreSQL.
//!
//! When the `tls` feature is enabled, this module provides a TLS connector
//! using rustls. When disabled, it falls back to `NoTls`.

/// The concrete TLS connector type used across the application.
#[cfg(feature = "tls")]
pub type TlsConnector = tokio_postgres_rustls::MakeRustlsConnect;

/// The concrete TLS connector type (NoTls when feature is disabled).
#[cfg(not(feature = "tls"))]
pub type TlsConnector = tokio_postgres::NoTls;

/// Build a root certificate store populated with Mozilla's root CA certificates.
#[cfg(feature = "tls")]
pub fn build_root_store() -> rustls::RootCertStore {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    root_store
}

/// Extra CA bundle path from the environment: `PGX_TLS_CA` wins, then
/// libpq's `PGSSLROOTCERT`. Managed PostgreSQL (RDS CA bundle), private
/// CAs, and self-signed server certificates are not in the Mozilla store,
/// so without this `--tls` could never verify those servers. The same
/// bundle also applies to the HTTP clients (webhook, Elasticsearch,
/// embed, MCP OIDC) and the TLS broker clients (RabbitMQ `amqps://`,
/// NATS `tls://`): an operator running a private CA usually runs it
/// for every endpoint, and one knob beats per-sink drift.
#[cfg(any(
    feature = "tls",
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp",
    feature = "rabbitmq",
    feature = "nats"
))]
pub(crate) fn extra_ca_path() -> Option<String> {
    std::env::var("PGX_TLS_CA")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| {
            std::env::var("PGSSLROOTCERT")
                .ok()
                .filter(|v| !v.is_empty())
        })
}

/// Read the operator CA bundle, when configured. Fail loud on an
/// unreadable file: silently falling back to Mozilla-only roots would
/// surface later as an opaque verify failure.
#[cfg(any(
    feature = "tls",
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp",
    feature = "rabbitmq",
    feature = "nats"
))]
pub(crate) fn extra_ca_pem() -> anyhow::Result<Option<(String, Vec<u8>)>> {
    match extra_ca_path() {
        None => Ok(None),
        Some(path) => {
            let pem = crate::utils::fs::read_capped(
                std::path::Path::new(&path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS CA bundle {path}: cannot read: {e}"))?;
            Ok(Some((path, pem)))
        }
    }
}

/// Shared HTTP client: bounded timeout, the operator CA bundle, and
/// the `PGX_TLS_CERT`/`PGX_TLS_KEY` client identity when set (mTLS)
/// (`PGX_TLS_CA` / `PGSSLROOTCERT`) added to the Mozilla roots, so
/// `https://` webhook/Elasticsearch/embed/OIDC endpoints behind a
/// private CA verify instead of failing forever. Every reqwest client
/// in the binary is built here so timeout and CA handling cannot drift
/// between paths.
#[cfg(any(
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp"
))]
pub fn http_client(timeout: std::time::Duration) -> anyhow::Result<reqwest::Client> {
    // Client identity for mTLS-only https endpoints: only the pgx
    // knobs, deliberately not libpq's PGSSLCERT/PGSSLKEY — an identity
    // configured for PostgreSQL must not silently leak to every
    // webhook/ES/OIDC endpoint. Setting PGX_TLS_CERT/KEY is the
    // operator opting that identity into HTTP as well as PostgreSQL.
    let identity = resolve_identity(env_first(&["PGX_TLS_CERT"]), env_first(&["PGX_TLS_KEY"]))?;
    let identity = match identity {
        None => None,
        Some((cert_path, key_path)) => {
            let cert = crate::utils::fs::read_capped(
                std::path::Path::new(&cert_path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS client certificate {cert_path}: cannot read: {e}"))?;
            let key = crate::utils::fs::read_capped(
                std::path::Path::new(&key_path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS client key {key_path}: cannot read: {e}"))?;
            Some((cert_path, cert, key))
        }
    };
    http_client_with_ca(timeout, extra_ca_pem()?, identity)
}

/// Read an HTTP response body with a hard byte cap. `Response::text()`
/// and `.json()` buffer without bound, so a broken or hostile endpoint
/// streaming an endless body could grow this process until OOM even
/// though every request already has a timeout (a fast sender fills
/// memory well inside 30s). Every response body in the binary is read
/// through here or [`read_text_truncated`] so the cap cannot drift.
#[cfg(any(feature = "elasticsearch", feature = "embed", feature = "mcp"))]
pub async fn read_body_capped(
    mut response: reqwest::Response,
    cap: usize,
) -> anyhow::Result<Vec<u8>> {
    if let Some(len) = response.content_length() {
        if len > cap as u64 {
            anyhow::bail!("HTTP response body of {len} bytes exceeds {cap}-byte cap");
        }
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > cap {
            anyhow::bail!("HTTP response body exceeds {cap}-byte cap");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Like [`read_body_capped`] but for error-message bodies: keep the
/// first `cap` bytes and drop the rest instead of failing, since the
/// status code already carries the failure. Never returns an error;
/// a read failure yields whatever arrived.
#[cfg(any(feature = "elasticsearch", feature = "embed"))]
pub async fn read_text_truncated(mut response: reqwest::Response, cap: usize) -> String {
    let mut body = Vec::new();
    while body.len() < cap {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let take = (cap - body.len()).min(chunk.len());
                body.extend_from_slice(&chunk[..take]);
            }
            _ => break,
        }
    }
    String::from_utf8_lossy(&body).into_owned()
}

#[cfg(any(
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp"
))]
fn http_client_with_ca(
    timeout: std::time::Duration,
    ca: Option<(String, Vec<u8>)>,
    identity: Option<(String, Vec<u8>, Vec<u8>)>,
) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    let mut identity_path = None;
    if let Some((cert_path, cert, key)) = identity {
        identity_path = Some(cert_path.clone());
        // reqwest wants one PEM with cert chain + key; a mismatched or
        // encrypted pair fails here at startup, not per request.
        let mut pem = cert;
        pem.push(b'\n');
        pem.extend_from_slice(&key);
        let identity = reqwest::Identity::from_pem(&pem).map_err(|e| {
            anyhow::anyhow!("TLS client identity {cert_path}: invalid cert/key pair: {e}")
        })?;
        builder = builder.identity(identity);
    }
    if let Some((path, pem)) = ca {
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|e| anyhow::anyhow!("TLS CA bundle {path}: invalid certificate: {e}"))?;
        if certs.is_empty() {
            anyhow::bail!("TLS CA bundle {path}: no CERTIFICATE blocks found");
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    // A mismatched cert/key pair only fails at build time; name the
    // identity so the operator knows which files to fix.
    builder.build().map_err(|e| match identity_path {
        // Keep the source chain: reqwest's Display is just "builder
        // error", the rustls reason (mismatched key, unsupported key
        // type) is in the source.
        Some(path) => anyhow::Error::new(e).context(format!("TLS client identity {path}")),
        None => e.into(),
    })
}

/// Parse every `CERTIFICATE` block in a PEM bundle. Fail loud on a bundle
/// with no certificates or a malformed block: silently falling back to
/// Mozilla-only roots would surface later as an opaque verify failure.
#[cfg(any(feature = "tls", feature = "rabbitmq", feature = "nats"))]
pub(crate) fn parse_pem_certs(pem: &str, path: &str) -> anyhow::Result<Vec<Vec<u8>>> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    let mut certs = Vec::new();
    let mut block: Option<String> = None;
    for line in pem.lines() {
        let line = line.trim();
        match line {
            "-----BEGIN CERTIFICATE-----" => block = Some(String::new()),
            "-----END CERTIFICATE-----" => {
                let b64 = block.take().ok_or_else(|| {
                    anyhow::anyhow!("TLS CA bundle {path}: END CERTIFICATE without BEGIN")
                })?;
                let der = B64.decode(&b64).map_err(|e| {
                    anyhow::anyhow!("TLS CA bundle {path}: invalid base64 in certificate: {e}")
                })?;
                certs.push(der);
            }
            _ => {
                if let Some(b) = block.as_mut() {
                    b.push_str(line);
                }
            }
        }
    }
    if block.is_some() {
        anyhow::bail!("TLS CA bundle {path}: unterminated CERTIFICATE block");
    }
    if certs.is_empty() {
        anyhow::bail!("TLS CA bundle {path}: no CERTIFICATE blocks found");
    }
    Ok(certs)
}

/// Mozilla roots plus the operator's extra CA bundle, when configured.
#[cfg(feature = "tls")]
pub fn build_root_store_with_extra_ca() -> anyhow::Result<rustls::RootCertStore> {
    let mut root_store = build_root_store();
    if let Some((path, pem)) = extra_ca_pem()? {
        let pem = String::from_utf8_lossy(&pem);
        for cert in parse_pem_certs(&pem, &path)? {
            root_store
                .add(rustls::pki_types::CertificateDer::from(cert))
                .map_err(|e| anyhow::anyhow!("TLS CA bundle {path}: invalid certificate: {e}"))?;
        }
    }
    Ok(root_store)
}

/// Client certificate/key paths from the environment: `PGX_TLS_CERT`
/// wins over libpq's `PGSSLCERT`, likewise `PGX_TLS_KEY` over
/// `PGSSLKEY`. Both or neither — half a pair is an operator mistake
/// that must fail loud, not silently connect without a certificate
/// and surface as an opaque `pg_hba.conf` rejection. Unlike libpq,
/// no default `~/.postgresql/` files are probed: identity is opt-in.
#[cfg(any(
    feature = "tls",
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp",
    feature = "nats"
))]
fn resolve_identity(
    cert: Option<String>,
    key: Option<String>,
) -> anyhow::Result<Option<(String, String)>> {
    match (cert, key) {
        (Some(cert), Some(key)) => Ok(Some((cert, key))),
        (None, None) => Ok(None),
        (Some(_), None) => {
            anyhow::bail!("PGX_TLS_CERT/PGSSLCERT is set but PGX_TLS_KEY/PGSSLKEY is not")
        }
        (None, Some(_)) => {
            anyhow::bail!("PGX_TLS_KEY/PGSSLKEY is set but PGX_TLS_CERT/PGSSLCERT is not")
        }
    }
}

#[cfg(any(
    feature = "tls",
    feature = "webhook",
    feature = "elasticsearch",
    feature = "embed",
    feature = "mcp",
    feature = "nats",
    feature = "rabbitmq"
))]
fn env_first(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|v| !v.is_empty()))
}

/// The `PGX_TLS_CERT`/`PGX_TLS_KEY` identity paths for broker clients
/// that take PEM files (NATS). Only the pgx knobs, deliberately not
/// libpq's `PGSSLCERT`/`PGSSLKEY` — same boundary as HTTP: an identity
/// configured for PostgreSQL must not silently leak to a broker.
/// Unreadable files fail here naming the path, not inside the broker
/// client's connect error.
#[cfg(feature = "nats")]
pub(crate) fn pgx_identity_paths() -> anyhow::Result<Option<(String, String)>> {
    let identity = resolve_identity(env_first(&["PGX_TLS_CERT"]), env_first(&["PGX_TLS_KEY"]))?;
    if let Some((cert, key)) = &identity {
        crate::utils::fs::read_capped(
            std::path::Path::new(cert),
            crate::utils::fs::OPERATOR_FILE_CAP,
        )
        .map_err(|e| anyhow::anyhow!("TLS client certificate {cert}: cannot read: {e}"))?;
        crate::utils::fs::read_capped(
            std::path::Path::new(key),
            crate::utils::fs::OPERATOR_FILE_CAP,
        )
        .map_err(|e| anyhow::anyhow!("TLS client key {key}: cannot read: {e}"))?;
    }
    Ok(identity)
}

/// RabbitMQ client identity: lapin's TLS config only accepts a
/// PKCS#12 bundle, not PEM cert/key, so `amqps://` mTLS takes
/// `PGX_TLS_P12` (path) plus `PGX_TLS_P12_PASSWORD` (default empty;
/// create one with `openssl pkcs12 -export -inkey key.pem -in
/// cert.pem -out client.p12`). A set-but-unreadable file fails loud
/// naming the path. The PEM `PGX_TLS_CERT`/`PGX_TLS_KEY` identity is
/// *not* presented to RabbitMQ — documented, not silent.
#[cfg(feature = "rabbitmq")]
pub(crate) fn broker_p12_identity() -> anyhow::Result<Option<(Vec<u8>, String)>> {
    match env_first(&["PGX_TLS_P12"]) {
        None => Ok(None),
        Some(path) => {
            let der = crate::utils::fs::read_capped(
                std::path::Path::new(&path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS client PKCS#12 bundle {path}: cannot read: {e}"))?;
            let password = std::env::var("PGX_TLS_P12_PASSWORD").unwrap_or_default();
            Ok(Some((der, password)))
        }
    }
}

/// Parse the first private-key block in a PEM file (PKCS#8, PKCS#1, or
/// SEC1). Encrypted keys are rejected: there is no passphrase prompt
/// in a daemon, and silently ignoring the key would connect without
/// the identity the operator configured.
#[cfg(feature = "tls")]
pub(crate) fn parse_private_key_pem(
    pem: &str,
    path: &str,
) -> anyhow::Result<rustls::pki_types::PrivateKeyDer<'static>> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    use rustls::pki_types::{
        PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer,
    };
    let mut block: Option<(&str, String)> = None;
    for line in pem.lines() {
        let line = line.trim();
        match line {
            "-----BEGIN PRIVATE KEY-----" => block = Some(("pkcs8", String::new())),
            "-----BEGIN RSA PRIVATE KEY-----" => block = Some(("pkcs1", String::new())),
            "-----BEGIN EC PRIVATE KEY-----" => block = Some(("sec1", String::new())),
            "-----BEGIN ENCRYPTED PRIVATE KEY-----" => {
                anyhow::bail!("TLS client key {path}: encrypted keys are not supported")
            }
            "-----END PRIVATE KEY-----"
            | "-----END RSA PRIVATE KEY-----"
            | "-----END EC PRIVATE KEY-----" => {
                let (kind, b64) = block
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("TLS client key {path}: END without BEGIN"))?;
                let der = B64.decode(&b64).map_err(|e| {
                    anyhow::anyhow!("TLS client key {path}: invalid base64 in key: {e}")
                })?;
                return Ok(match kind {
                    "pkcs1" => PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(der)),
                    "sec1" => PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(der)),
                    _ => PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der)),
                });
            }
            _ => {
                if let Some((_, b)) = block.as_mut() {
                    // Skip legacy PEM headers (Proc-Type: etc.).
                    if !line.contains(':') {
                        b.push_str(line);
                    }
                }
            }
        }
    }
    anyhow::bail!("TLS client key {path}: no PRIVATE KEY block found")
}

/// rustls client config with Mozilla roots (plus `PGX_TLS_CA` /
/// `PGSSLROOTCERT` when set) and, when `PGX_TLS_CERT`/`PGX_TLS_KEY`
/// (or libpq's `PGSSLCERT`/`PGSSLKEY`) are set, a client certificate
/// for `hostssl ... cert` authentication. This is the single config
/// builder for every PostgreSQL path (replication stream, control
/// plane, copy, applier target, listen), so identity cannot drift
/// between them. The ring provider is chosen deliberately over
/// aws-lc-rs (lighter build, no extra C toolchain); ring has no
/// post-quantum key exchange, hence the deprecation allow.
#[cfg(feature = "tls")]
#[allow(deprecated)]
pub fn client_config() -> anyhow::Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("ring provider supports safe default protocol versions")
    .with_root_certificates(build_root_store_with_extra_ca()?);
    let identity = resolve_identity(
        env_first(&["PGX_TLS_CERT", "PGSSLCERT"]),
        env_first(&["PGX_TLS_KEY", "PGSSLKEY"]),
    )?;
    match identity {
        None => Ok(builder.with_no_client_auth()),
        Some((cert_path, key_path)) => {
            let cert_pem = crate::utils::fs::read_text_capped(
                std::path::Path::new(&cert_path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS client certificate {cert_path}: cannot read: {e}"))?;
            let chain = parse_pem_certs(&cert_pem, &cert_path)?
                .into_iter()
                .map(rustls::pki_types::CertificateDer::from)
                .collect();
            let key_pem = crate::utils::fs::read_text_capped(
                std::path::Path::new(&key_path),
                crate::utils::fs::OPERATOR_FILE_CAP,
            )
            .map_err(|e| anyhow::anyhow!("TLS client key {key_path}: cannot read: {e}"))?;
            let key = parse_private_key_pem(&key_pem, &key_path)?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| anyhow::anyhow!("TLS client identity {cert_path}: {e}"))
        }
    }
}

/// Build a TLS connector.
///
/// When the `tls` feature is enabled, the root store is populated with
/// Mozilla's root CA certificates (via `webpki-roots`).
///
/// When the `tls` feature is disabled:
/// - `use_tls = false` — returns `NoTls`.
/// - `use_tls = true` — returns an error suggesting the user rebuild with
///   `--features tls`.
#[allow(unused_variables)]
pub fn build_tls(use_tls: bool) -> anyhow::Result<TlsConnector> {
    #[cfg(not(feature = "tls"))]
    if use_tls {
        return Err(anyhow::anyhow!(
            "TLS support not enabled. Rebuild with --features tls"
        ));
    }

    #[cfg(not(feature = "tls"))]
    {
        Ok(tokio_postgres::NoTls)
    }

    #[cfg(feature = "tls")]
    {
        Ok(tokio_postgres_rustls::MakeRustlsConnect::new(
            client_config()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(any(feature = "tls", feature = "rabbitmq", feature = "nats"))]
    use super::parse_pem_certs;

    // Self-signed test CA (CN=localhost), generated for this fixture only.
    #[cfg(any(feature = "tls", feature = "webhook"))]
    const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIDJTCCAg2gAwIBAgIUOoMrbG+eH6LcRSeu9T2AX7JhHHowDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MTIyNTA0MjMxNFoXDTM2MTIy\nMjA0MjMxNFowFDESMBAGA1UEAwwJbG9jYWxob3N0MIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEAypRU70Yy1Elk4isWcFGC4fht0tf0TnLFokElFO1KhsZe\nAZWIlIEDTKdZFaUNurk/y7pcF2LA9mRR0U/TZjAaa3kUmGdhGqWW+VUH24wBw2IG\nBiqnQZav+dPNFtBzKiTzgunWEWvuxLYPKzRR96L8We+H3TUzAaHuNxi0ImcMPUyT\nRG1dgKadx1eCv+/ADMSLc9eqqqzPtPkw8rXkxTd7iJJmFfimFy6wvznRzgaI4kxW\nLAcmg5wfxm6nQb+p8J81B5vsxC57AXrnjZyamgIp/FmN0MSDnqPYeqZh0EAGm1eM\nYplwuN0RF5YpfEyZiOhdpacD9Ng600YOvXHds7cOpQIDAQABo28wbTAdBgNVHQ4E\nFgQUIAEDaBxG0L2QfXeJOwlawU8nBqEwHwYDVR0jBBgwFoAUIAEDaBxG0L2QfXeJ\nOwlawU8nBqEwDwYDVR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SH\nBH8AAAEwDQYJKoZIhvcNAQELBQADggEBACF2ebr2N2zDdWsAujPYtlqFOEfpM/EB\n+rhj8l8WlgwvJHk61luuPIFURjDRev6w0c0u5n5m1w9q80V2TGqe60rEvI104fua\njUuRZmLaAkIcS1dxEsXPzP9xlwkeRlYBcW7cy+DOSmlCqQ5sAQVoxQ75uo/mMzsa\ny71vPYto3fZP7jW+NEOv8MVsE2gXm3+XEasYVuwAWYtVt+muvvkazKomsL1L52pB\n+4EDduyoAudkJYxB8WhIS7Y+8BHyZNml9G14YM3iLQYow4wOCYUIMFR6UyZfF0VS\n5vcujvccchhPuUJH8XEu2yOeNFxWNv40BAd/9JaFgfTs2G2L/w00fH8=\n-----END CERTIFICATE-----\n";

    #[cfg(feature = "tls")]
    #[test]
    fn pem_bundle_parses_and_loads_into_root_store() {
        let bundle = format!("{TEST_CA_PEM}{TEST_CA_PEM}");
        let certs = parse_pem_certs(&bundle, "test.pem").unwrap();
        assert_eq!(certs.len(), 2);
        let mut store = rustls::RootCertStore::empty();
        for cert in certs {
            store
                .add(rustls::pki_types::CertificateDer::from(cert))
                .unwrap();
        }
        assert_eq!(store.len(), 2);
    }

    #[cfg(any(feature = "tls", feature = "rabbitmq", feature = "nats"))]
    #[test]
    fn pem_bundle_without_certificates_fails_loud() {
        assert!(parse_pem_certs("not a bundle\n", "x.pem").is_err());
        assert!(parse_pem_certs(
            "-----BEGIN CERTIFICATE-----\n@@@\n-----END CERTIFICATE-----\n",
            "x.pem"
        )
        .is_err());
        assert!(parse_pem_certs("-----BEGIN CERTIFICATE-----\nAAAA\n", "x.pem").is_err());
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn http_client_accepts_operator_ca_bundle() {
        let ca = Some(("ca.pem".to_string(), TEST_CA_PEM.as_bytes().to_vec()));
        assert!(super::http_client_with_ca(std::time::Duration::from_secs(1), ca, None).is_ok());
        assert!(super::http_client_with_ca(std::time::Duration::from_secs(1), None, None).is_ok());
    }

    // Self-signed client identity (CN=pgx, EC P-256), fixture only.
    #[cfg(any(feature = "tls", feature = "webhook"))]
    const TEST_CLIENT_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBcTCCARegAwIBAgIUFmikRXD9cmUeF55G0I0mZqd5w78wCgYIKoZIzj0EAwIw\nDjEMMAoGA1UEAwwDcGd4MB4XDTI2MTIyNTA2NTkyMloXDTM2MTIyMjA2NTkyMlow\nDjEMMAoGA1UEAwwDcGd4MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAES0FmFMGs\n4QP16/wA/lK2aeDXAHurr/1vRpukmxtnuhPAUWBJn53qWuYiwRFE+Iwh9zCcIt2M\n8IDvTVM6bMKxv6NTMFEwHQYDVR0OBBYEFIO+wtmadsv9nabk3XQ5/tuPliNyMB8G\nA1UdIwQYMBaAFIO+wtmadsv9nabk3XQ5/tuPliNyMA8GA1UdEwEB/wQFMAMBAf8w\nCgYIKoZIzj0EAwIDSAAwRQIhANHqFOyWpHlA+40osZb2RM40/ESdfI16EWZIqDhH\n70FaAiA8GxTVdnwwHmZJWSPcLqEZ1Ko+KgrDtDDqs/YMkG+IHA==\n-----END CERTIFICATE-----\n";
    #[cfg(any(feature = "tls", feature = "webhook"))]
    const TEST_CLIENT_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgRDilplAXgZdmggea\nWImphDWv9cenoehkLFENke9YcEyhRANCAARLQWYUwazhA/Xr/AD+UrZp4NcAe6uv\n/W9Gm6SbG2e6E8BRYEmfnepa5iLBEUT4jCH3MJwi3YzwgO9NUzpswrG/\n-----END PRIVATE KEY-----\n";
    #[cfg(any(feature = "tls", feature = "webhook"))]
    const TEST_OTHER_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgKILuQKWTRkpsRO4x\ndVyJvB2rVJHCOttaha++MFRRbhKhRANCAASBMZzvOMFXKUrNWvJ52Mdyo4PX8BfO\n6stidrRbnR/LvpulIvOPks+PryYUpIJhEsenFLsBllWubC9MZgZjGXGA\n-----END PRIVATE KEY-----\n";

    #[cfg(feature = "tls")]
    #[test]
    fn client_identity_requires_both_cert_and_key() {
        assert_eq!(super::resolve_identity(None, None).unwrap(), None);
        assert!(super::resolve_identity(Some("c.pem".into()), None).is_err());
        assert!(super::resolve_identity(None, Some("k.pem".into())).is_err());
        assert_eq!(
            super::resolve_identity(Some("c.pem".into()), Some("k.pem".into())).unwrap(),
            Some(("c.pem".to_string(), "k.pem".to_string()))
        );
    }

    #[cfg(feature = "tls")]
    #[test]
    fn client_identity_builds_and_mismatched_key_fails() {
        let chain: Vec<_> = parse_pem_certs(TEST_CLIENT_CERT_PEM, "c.pem")
            .unwrap()
            .into_iter()
            .map(rustls::pki_types::CertificateDer::from)
            .collect();
        let key = super::parse_private_key_pem(TEST_CLIENT_KEY_PEM, "k.pem").unwrap();
        #[allow(deprecated)]
        let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_client_auth_cert(chain.clone(), key);
        assert!(config.is_ok(), "matching cert/key accepted: {config:?}");

        let other = super::parse_private_key_pem(TEST_OTHER_KEY_PEM, "k2.pem").unwrap();
        #[allow(deprecated)]
        let mismatched = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_client_auth_cert(chain, other);
        assert!(mismatched.is_err(), "mismatched key rejected at startup");
    }

    #[cfg(feature = "tls")]
    #[test]
    fn client_key_rejects_encrypted_and_garbage() {
        assert!(super::parse_private_key_pem(
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n",
            "k.pem"
        )
        .is_err());
        assert!(super::parse_private_key_pem("not a key\n", "k.pem").is_err());
        assert!(super::parse_private_key_pem(
            "-----BEGIN PRIVATE KEY-----\n@@@\n-----END PRIVATE KEY-----\n",
            "k.pem"
        )
        .is_err());
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn http_client_identity_accepts_pair_and_rejects_mismatch() {
        let ok = Some((
            "c.pem".to_string(),
            TEST_CLIENT_CERT_PEM.as_bytes().to_vec(),
            TEST_CLIENT_KEY_PEM.as_bytes().to_vec(),
        ));
        assert!(super::http_client_with_ca(std::time::Duration::from_secs(1), None, ok).is_ok());
        let bad = Some((
            "c.pem".to_string(),
            TEST_CLIENT_CERT_PEM.as_bytes().to_vec(),
            TEST_OTHER_KEY_PEM.as_bytes().to_vec(),
        ));
        let err = super::http_client_with_ca(std::time::Duration::from_secs(1), None, bad)
            .unwrap_err()
            .to_string();
        assert!(err.contains("c.pem"), "error names the identity: {err}");
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn http_client_rejects_garbage_ca_bundle() {
        for pem in [b"not a bundle\n".to_vec(), Vec::new()] {
            let ca = Some(("ca.pem".to_string(), pem));
            let err = super::http_client_with_ca(std::time::Duration::from_secs(1), ca, None)
                .unwrap_err()
                .to_string();
            assert!(err.contains("ca.pem"), "error names the bundle: {err}");
        }
    }

    #[cfg(any(feature = "elasticsearch", feature = "embed"))]
    #[tokio::test]
    async fn capped_body_read_bounds_chunked_and_truncates_errors() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // Chunked body with no Content-Length: the streaming cap, not
        // the header check, has to stop it.
        async fn serve(payload: Vec<u8>) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let head =
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                let _ = sock.write_all(head.as_bytes()).await;
                for chunk in payload.chunks(8192) {
                    let frame = format!("{:x}\r\n", chunk.len());
                    if sock.write_all(frame.as_bytes()).await.is_err()
                        || sock.write_all(chunk).await.is_err()
                        || sock.write_all(b"\r\n").await.is_err()
                    {
                        return;
                    }
                }
                let _ = sock.write_all(b"0\r\n\r\n").await;
            });
            format!("http://{addr}/")
        }
        let client = reqwest::Client::new();
        let url = serve(vec![b'x'; 100_000]).await;
        let resp = client.get(&url).send().await.unwrap();
        assert!(super::read_body_capped(resp, 1024).await.is_err());
        let url = serve(vec![b'y'; 100_000]).await;
        let resp = client.get(&url).send().await.unwrap();
        assert_eq!(super::read_text_truncated(resp, 1024).await.len(), 1024);
        let url = serve(b"hello".to_vec()).await;
        let resp = client.get(&url).send().await.unwrap();
        assert_eq!(super::read_body_capped(resp, 1024).await.unwrap(), b"hello");
    }
}
