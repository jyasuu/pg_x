use anyhow::{Context, Result};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

/// Per-attempt webhook timeout (connect + request + response), matching
/// the Elasticsearch client's 30 s. reqwest's default is *no* timeout:
/// an endpoint that accepts the connection and never answers (a
/// blackhole — hung process, dropped packets) would wedge the stream
/// forever, never retrying, never dead-lettering, holding the slot.
/// A bounded attempt turns that into an ordinary retryable failure.
pub const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(30);

/// Cap on a receiver-supplied `Retry-After` delay. A receiver asking
/// for minutes (or a hostile/buggy one asking for days) must not park
/// the stream indefinitely: beyond the cap the attempt fails as an
/// ordinary error and the caller's redelivery/backoff takes over.
const RETRY_AFTER_CAP: Duration = Duration::from_secs(30);

/// Parse a `Retry-After` delta-seconds value, capped. The HTTP-date
/// form is not honoured (falls back to plain backoff): delta-seconds
/// is what rate limiters send, and guessing at a date parse that
/// disagrees with the receiver's clock helps no one.
fn retry_after_delay(value: &str) -> Option<Duration> {
    let secs: u64 = value.trim().parse().ok()?;
    Some(Duration::from_secs(secs).min(RETRY_AFTER_CAP))
}

/// The shared webhook HTTP client. Every webhook path (replicate sink,
/// consume/listen delivery, DLQ replay) builds its client here so the
/// timeout cannot drift between them.
pub fn webhook_client() -> Client {
    webhook_client_with_timeout(WEBHOOK_TIMEOUT)
}

pub(crate) fn webhook_client_with_timeout(timeout: Duration) -> Client {
    // A bad PGX_TLS_CA bundle must fail loudly at startup, not silently
    // fall back to Mozilla-only roots and fail every delivery later.
    crate::utils::tls::http_client(timeout).unwrap_or_else(|e| panic!("webhook HTTP client: {e:#}"))
}

/// Webhook transport handle shared by the sink seams.
///
/// Hides retry policy and idempotency keying behind one `post` method: an
/// `Idempotency-Key` header is added whenever a `msg_id` is supplied, and the
/// retry count is chosen at construction time.
pub struct Webhook {
    client: Client,
    /// Number of retries after the first attempt (0 = single attempt).
    retries: u32,
}

impl Webhook {
    /// Default policy: two retries after the first attempt (three total),
    /// matching the notify seam's historical behaviour.
    pub fn new() -> Self {
        Self::with_retries(2)
    }

    /// `retries` is the number of additional attempts after the first.
    pub fn with_retries(retries: u32) -> Self {
        Self::with_retries_and_timeout(retries, WEBHOOK_TIMEOUT)
    }

    pub(crate) fn with_retries_and_timeout(retries: u32, timeout: Duration) -> Self {
        Self {
            client: webhook_client_with_timeout(timeout),
            retries,
        }
    }

    /// POST `body` as JSON to `url`, merging `headers`. Retries with
    /// exponential backoff on transport errors and non-2xx responses,
    /// honouring a 429/503 `Retry-After` (delta-seconds, capped) when
    /// it asks for a longer wait than the backoff ladder.
    pub async fn post(
        &self,
        url: &str,
        headers: &HashMap<String, String>,
        body: &Value,
        msg_id: Option<&str>,
    ) -> Result<()> {
        let mut attempt = 0u32;
        loop {
            let mut hmap = build_header_map(headers);
            hmap.insert(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            );
            if let Some(id) = msg_id {
                hmap.insert(
                    HeaderName::from_static("idempotency-key"),
                    HeaderValue::from_str(id)
                        .with_context(|| format!("Invalid Idempotency-Key value: {id}"))?,
                );
            }

            let mut retry_after = None;
            let result = match self.client.post(url).headers(hmap).json(body).send().await {
                Ok(response) => {
                    // A 429/503 receiver stating when to come back is
                    // giving the only backoff that will work; retrying
                    // on the fixed 200 ms ladder just burns the retry
                    // budget against the rate limiter and then hammers
                    // it again on stream redelivery.
                    if matches!(response.status().as_u16(), 429 | 503) {
                        retry_after = response
                            .headers()
                            .get(reqwest::header::RETRY_AFTER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(retry_after_delay);
                    }
                    response.error_for_status().map(|_| ())
                }
                Err(e) => Err(e),
            };

            match result {
                Ok(_) => return Ok(()),
                Err(_) if attempt < self.retries => {
                    attempt += 1;
                    let backoff = std::time::Duration::from_millis(100 * 2u64.pow(attempt));
                    let delay = retry_after.map_or(backoff, |ra| ra.max(backoff));
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "Webhook POST failed to {}",
                            crate::utils::db::redact_url(url)
                        )
                    })
                }
            }
        }
    }
}

impl Default for Webhook {
    fn default() -> Self {
        Self::new()
    }
}

/// Reject operator-supplied headers that cannot be sent. The send paths
/// skip invalid entries when building the [`HeaderMap`], so without this
/// check a typo (`--header "Auth Token=…"`, a value with a newline from a
/// config file) silently drops the header — typically the Authorization
/// one — and every delivery goes out unauthenticated with no clue why.
/// Call at sink construction so it fails before connecting. The error
/// names the header, never its value (values are usually secrets).
pub fn validate_headers(headers: &HashMap<String, String>) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    for (k, v) in headers {
        let name = HeaderName::from_str(k)
            .map_err(|_| anyhow::anyhow!("invalid webhook header name '{k}'"))?;
        HeaderValue::from_str(v)
            .map_err(|_| anyhow::anyhow!("invalid value for webhook header '{k}'"))?;
        // Header names are case-insensitive, but the map keys are not:
        // `Authorization` and `authorization` coexist in the map and
        // whichever the iteration order inserts last is what gets sent,
        // so the credential on the wire is nondeterministic.
        if !seen.insert(name.as_str().to_owned()) {
            anyhow::bail!(
                "duplicate webhook header '{k}': header names are \
                 case-insensitive, keep only one spelling"
            );
        }
    }
    Ok(())
}

/// Build a [`HeaderMap`] from `"Name: value"` pairs, skipping invalid entries.
/// Operator headers are rejected earlier by [`validate_headers`]; what can
/// still be skipped here is data-driven headers (contract table rows).
pub fn build_header_map(pairs: &HashMap<String, String>) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (k, v) in pairs {
        if let (Ok(name), Ok(value)) = (HeaderName::from_str(k), HeaderValue::from_str(v)) {
            map.insert(name, value);
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::Webhook;
    use serde_json::json;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    /// A scripted HTTP server. Accepts one connection per `statuses` entry and
    /// records the raw request head so tests can assert headers and bodies.
    fn spawn_responder(
        statuses: Vec<&'static str>,
    ) -> (String, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let hits = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let hits_w = hits.clone();
        let requests_w = requests.clone();

        std::thread::spawn(move || {
            for status in statuses {
                let (mut sock, _) = listener.accept().unwrap();
                hits_w.fetch_add(1, Ordering::SeqCst);
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match sock.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                requests_w
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf).to_string());
                let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
                let _ = sock.write_all(response.as_bytes());
            }
        });

        (format!("http://{addr}"), hits, requests)
    }

    #[tokio::test]
    async fn sends_idempotency_key_when_msg_id_given() {
        let (url, hits, requests) = spawn_responder(vec!["200 OK"]);
        let webhook = Webhook::with_retries(0);

        webhook
            .post(&url, &HashMap::new(), &json!({"a": 1}), Some("msg-42"))
            .await
            .unwrap();

        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let raw = &requests.lock().unwrap()[0];
        assert!(
            raw.contains("idempotency-key: msg-42"),
            "raw request: {raw}"
        );
        assert!(
            raw.contains("content-type: application/json"),
            "raw request: {raw}"
        );
    }

    #[tokio::test]
    async fn no_key_without_msg_id() {
        let (url, hits, requests) = spawn_responder(vec!["200 OK"]);
        let webhook = Webhook::with_retries(0);

        webhook
            .post(&url, &HashMap::new(), &json!(1), None)
            .await
            .unwrap();

        let raw = &requests.lock().unwrap()[0];
        assert!(!raw.contains("idempotency-key"), "raw request: {raw}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn retries_until_success() {
        let (url, hits, _) = spawn_responder(vec!["500 Internal Server Error", "200 OK"]);
        let webhook = Webhook::with_retries(2);

        webhook
            .post(&url, &HashMap::new(), &json!(1), None)
            .await
            .unwrap();

        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    /// Blackhole endpoint: accepts the connection, never answers.
    /// Without a client timeout this post would hang forever (wedging
    /// the replication stream); it must fail as an ordinary error.
    #[tokio::test]
    async fn blackhole_endpoint_times_out_instead_of_hanging() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            // Hold every accepted socket open without responding.
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept() {
                held.push(sock);
            }
        });
        let webhook =
            super::Webhook::with_retries_and_timeout(0, std::time::Duration::from_millis(200));
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            webhook.post(&format!("http://{addr}"), &HashMap::new(), &json!(1), None),
        )
        .await
        .expect("post must return, not hang on a blackhole endpoint");
        assert!(result.is_err(), "blackhole post must error: {result:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "timeout should fire promptly, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn validate_headers_rejects_unsendable_operator_headers() {
        let ok: HashMap<String, String> = [("Authorization".into(), "Bearer x".into())].into();
        assert!(super::validate_headers(&ok).is_ok());
        // A space in the name (the classic `--header "Auth Token=…"`)
        // must fail loudly, not silently drop the auth header.
        let bad_name: HashMap<String, String> = [("Auth Token".into(), "Bearer x".into())].into();
        let err = super::validate_headers(&bad_name).unwrap_err();
        assert!(err.to_string().contains("Auth Token"), "{err}");
        let bad_value: HashMap<String, String> =
            [("Authorization".into(), "Bearer x\r\nInjected: y".into())].into();
        let err = super::validate_headers(&bad_value).unwrap_err();
        assert!(err.to_string().contains("Authorization"), "{err}");
        assert!(!err.to_string().contains("Injected"), "value leaked: {err}");
        // Case-variant duplicates coexist in the map but collide in the
        // HeaderMap; which value is sent would depend on iteration
        // order, so they must fail at startup.
        let dup: HashMap<String, String> = [
            ("Authorization".into(), "Bearer one".into()),
            ("authorization".into(), "Bearer two".into()),
        ]
        .into();
        let err = super::validate_headers(&dup).unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
        assert!(!err.to_string().contains("Bearer"), "value leaked: {err}");
    }

    #[test]
    fn retry_after_parsing_caps_and_rejects_non_delta() {
        use super::retry_after_delay;
        use std::time::Duration;
        assert_eq!(retry_after_delay("2"), Some(Duration::from_secs(2)));
        assert_eq!(retry_after_delay(" 5 "), Some(Duration::from_secs(5)));
        // A receiver asking for a day gets the cap, not a parked stream.
        assert_eq!(retry_after_delay("86400"), Some(Duration::from_secs(30)));
        // HTTP-date form and garbage fall back to plain backoff.
        assert_eq!(retry_after_delay("Wed, 21 Oct 2015 07:28:00 GMT"), None);
        assert_eq!(retry_after_delay("-1"), None);
        assert_eq!(retry_after_delay(""), None);
    }

    #[tokio::test]
    async fn honours_retry_after_on_429() {
        // The receiver says come back in 1 s; the fixed ladder would
        // retry after 200 ms and burn the budget against the limiter.
        let (url, hits, _) =
            spawn_responder(vec!["429 Too Many Requests\r\nRetry-After: 1", "200 OK"]);
        let webhook = Webhook::with_retries(2);
        let started = std::time::Instant::now();
        webhook
            .post(&url, &HashMap::new(), &json!(1), None)
            .await
            .unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(1),
            "retry came before Retry-After elapsed: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn no_retry_when_retries_zero() {
        let (url, hits, _) = spawn_responder(vec!["500 Internal Server Error"]);
        let webhook = Webhook::with_retries(0);

        assert!(webhook
            .post(&url, &HashMap::new(), &json!(1), None)
            .await
            .is_err());
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}
