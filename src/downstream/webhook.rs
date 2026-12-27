#[cfg(feature = "webhook")]
#[allow(clippy::module_inception)]
pub mod webhook {
    use anyhow::Result;
    use async_trait::async_trait;
    use std::collections::HashMap;

    use crate::downstream::{
        contract::{ContractMessage, NotifyEvent, SimpleMessage},
        delivery::webhook::Webhook,
        sink::Downstream,
    };

    /// POSTs every NOTIFY payload as JSON to a fixed URL.
    pub struct SimpleWebhookDownstream {
        webhook: Webhook,
        url: String,
        headers: HashMap<String, String>,
    }

    impl SimpleWebhookDownstream {
        pub fn new(url: impl Into<String>, headers: HashMap<String, String>) -> Self {
            Self {
                webhook: Webhook::new(),
                url: url.into(),
                headers,
            }
        }
    }

    #[async_trait]
    impl Downstream for SimpleWebhookDownstream {
        fn name(&self) -> &str {
            "webhook-simple"
        }

        async fn send(&self, event: &NotifyEvent) -> Result<()> {
            let msg = SimpleMessage::from(event);
            let body = serde_json::to_value(&msg)?;
            // Operator headers (typically Authorization) apply in
            // simple mode too; they used to be silently dropped here,
            // so the default mode sent unauthenticated requests.
            self.webhook
                .post(&self.url, &self.headers, &body, None)
                .await
        }
    }

    /// Parses the NOTIFY payload as a [`ContractMessage`].
    /// The contract may override the target URL and inject extra headers.
    pub struct ContractWebhookDownstream {
        webhook: Webhook,
        default_url: String,
        default_headers: HashMap<String, String>,
    }

    impl ContractWebhookDownstream {
        pub fn new(
            default_url: impl Into<String>,
            default_headers: HashMap<String, String>,
        ) -> Self {
            Self {
                webhook: Webhook::new(),
                default_url: default_url.into(),
                default_headers,
            }
        }
    }

    #[async_trait]
    impl Downstream for ContractWebhookDownstream {
        fn name(&self) -> &str {
            "webhook-contract"
        }

        async fn send(&self, event: &NotifyEvent) -> Result<()> {
            if let Some(contract) = ContractMessage::try_parse(&event.payload) {
                let r = &contract.meta.routing;
                let url = r.webhook_url.as_deref().unwrap_or(&self.default_url);

                // Merge default headers, then overlay per-message headers.
                let mut merged = self.default_headers.clone();
                merged.extend(r.webhook_headers.clone());

                self.webhook.post(url, &merged, &contract.data, None).await
            } else {
                let msg = SimpleMessage::from(event);
                let body = serde_json::to_value(&msg)?;
                self.webhook
                    .post(&self.default_url, &self.default_headers, &body, None)
                    .await
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        #[tokio::test]
        async fn simple_mode_sends_operator_headers() {
            // Regression: simple mode (the listen default) dropped
            // --header/config headers entirely, sending
            // unauthenticated requests.
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let captured = Arc::new(Mutex::new(String::new()));
            let captured_w = captured.clone();
            std::thread::spawn(move || {
                let (mut sock, _) = listener.accept().unwrap();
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
                *captured_w.lock().unwrap() = String::from_utf8_lossy(&buf).to_string();
                let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
            });

            let headers: HashMap<String, String> =
                [("Authorization".into(), "Bearer test-token".into())].into();
            let ds = SimpleWebhookDownstream::new(format!("http://{addr}"), headers);
            ds.send(&NotifyEvent {
                channel: "orders".into(),
                payload: "{}".into(),
                pid: 1,
            })
            .await
            .unwrap();

            let raw = captured.lock().unwrap().clone();
            assert!(
                raw.to_lowercase()
                    .contains("authorization: bearer test-token"),
                "raw request: {raw}"
            );
        }
    }
}
