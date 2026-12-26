use anyhow::{Context, Result};
use lapin::{
    options::{BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions},
    publisher_confirm::Confirmation,
    types::{AMQPValue, FieldTable, ShortString},
    BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind,
};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::Mutex;

/// Bounds on a single connect/publish attempt. Without them a broker that
/// stops answering (paused container, dropped packets, half-open TCP)
/// hangs the publish — and with it the replication slot — until the AMQP
/// heartbeat notices, which can be minutes. Ten seconds is far above a
/// healthy confirm round-trip and in line with the other sinks' bounds
/// (NATS JetStream ack ~5 s, Elasticsearch HTTP 30 s).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);

/// Connect to RabbitMQ, applying the operator CA bundle
/// (`PGX_TLS_CA`/`PGSSLROOTCERT`) on `amqps://` URLs. lapin verifies
/// against the system root store, so a broker behind a private CA
/// could never verify before this; the bundle is *added* to those
/// roots. Plain `amqp://` ignores the bundle entirely, so setting
/// `PGX_TLS_CA` for PostgreSQL does not couple a plaintext broker
/// connection to the file. A malformed bundle fails loudly here:
/// lapin's `add_parsable_certificates` would otherwise skip bad
/// certificates silently and surface as an opaque verify failure.
///
/// On `amqps://` a client identity (mTLS, e.g. `verify_peer` with
/// `fail_if_no_peer_cert`) comes from `PGX_TLS_P12` +
/// `PGX_TLS_P12_PASSWORD`: lapin's TLS config only accepts a PKCS#12
/// bundle, so the PEM `PGX_TLS_CERT`/`PGX_TLS_KEY` identity used for
/// PostgreSQL/HTTP/NATS is not presented here. Plain `amqp://`
/// ignores both bundle and identity.
pub async fn connect_amqp(amqp_url: &str) -> Result<Connection> {
    let identity = if amqp_url.to_ascii_lowercase().starts_with("amqps://") {
        crate::utils::tls::broker_p12_identity()?
    } else {
        None
    };
    let config = tls_config_for(amqp_url, crate::utils::tls::extra_ca_pem()?, identity)?;
    Ok(Connection::connect_with_config(amqp_url, ConnectionProperties::default(), config).await?)
}

fn tls_config_for(
    amqp_url: &str,
    ca: Option<(String, Vec<u8>)>,
    identity: Option<(Vec<u8>, String)>,
) -> Result<lapin::tcp::OwnedTLSConfig> {
    let mut config = lapin::tcp::OwnedTLSConfig::default();
    if amqp_url.to_ascii_lowercase().starts_with("amqps://") {
        if let Some((path, pem)) = ca {
            let pem = String::from_utf8(pem)
                .map_err(|_| anyhow::anyhow!("TLS CA bundle {path}: not UTF-8 PEM text"))?;
            crate::utils::tls::parse_pem_certs(&pem, &path)?;
            config.cert_chain = Some(pem);
        }
        if let Some((der, password)) = identity {
            config.identity = Some(lapin::tcp::OwnedIdentity { der, password });
        }
    }
    Ok(config)
}

struct State {
    /// `None` after a transport failure: the next publish reconnects
    /// instead of retrying a dead channel forever. Before this, a broker
    /// restart mid-stream wedged the sink permanently — every later row
    /// failed on the stale channel and dead-lettered even after the
    /// broker came back, because lapin does not reconnect on its own
    /// (unlike async-nats or the HTTP sinks, which recover per request).
    channel: Option<Channel>,
    /// Exchanges declared through this handle, redeclared after a
    /// reconnect so a broker that lost its state (fresh data directory)
    /// still routes. Durable exchanges normally survive a restart, in
    /// which case redeclaring is a no-op.
    declared: Vec<String>,
}

/// RabbitMQ publisher handle shared by the sink seams.
///
/// Hides connection/channel setup and the publish envelope (persistent, JSON
/// content type, fresh message id) behind one `publish` method. Exchange
/// declaration is a separate method so each seam decides whether to do it.
///
/// The channel is put in publisher-confirm mode at connect time and every
/// publish is `mandatory`: `publish` only returns `Ok` once the broker has
/// acked the message *and* routed it to at least one queue. Without
/// `confirm_select`, lapin's `PublisherConfirm` resolves immediately as
/// `NotRequested`, so awaiting it proved nothing — a caller acking its
/// source (e.g. advancing a replication slot) on that `Ok` could lose the
/// event if the connection dropped before the broker took the message, and
/// an unroutable message (no queue bound) was silently discarded.
///
/// On a transport failure (publish/confirm error or timeout) the channel
/// is dropped and the publish is retried once on a fresh connection with
/// the *same* `message_id`, so a confirm lost after the broker took the
/// message redelivers under the id downstream dedupes on. A broker answer
/// that proves non-delivery (nack / unroutable return) is not retried:
/// reconnecting cannot fix routing, and the caller retry/DLQ path owns
/// that decision.
pub struct Rabbitmq {
    amqp_url: String,
    state: Mutex<State>,
}

impl Rabbitmq {
    pub async fn connect(amqp_url: &str) -> Result<Self> {
        let channel = establish(amqp_url, &[]).await?;
        Ok(Self {
            amqp_url: amqp_url.to_string(),
            state: Mutex::new(State {
                channel: Some(channel),
                declared: Vec::new(),
            }),
        })
    }

    /// Declare a durable topic exchange (idempotent). Recorded so a later
    /// reconnect redeclares it.
    pub async fn declare_exchange(&self, exchange: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        if state.channel.is_none() {
            state.channel = Some(establish(&self.amqp_url, &state.declared).await?);
        }
        let channel = state.channel.clone().expect("channel just ensured");
        let declared = tokio::time::timeout(
            PUBLISH_TIMEOUT,
            channel.exchange_declare(
                exchange,
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            ),
        )
        .await;
        match declared {
            Ok(Ok(())) => {
                if !state.declared.iter().any(|e| e == exchange) {
                    state.declared.push(exchange.to_string());
                }
                Ok(())
            }
            Ok(Err(e)) => {
                // A failed declare usually means the channel is closed
                // (broker-side error) or dead; drop it so the next
                // publish reconnects instead of reusing it.
                state.channel = None;
                Err(e).context("Failed to declare exchange")
            }
            Err(_) => {
                state.channel = None;
                anyhow::bail!("Declaring exchange '{exchange}' timed out after {PUBLISH_TIMEOUT:?}")
            }
        }
    }

    /// Publish `body` with the given string headers as AMQP table values.
    pub async fn publish(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<()> {
        self.publish_with_message_id(exchange, routing_key, headers, body, None)
            .await
    }

    /// Like `publish`, but with a caller-chosen AMQP `message_id` (DLQ
    /// replay passes the event's stable id so `consume --idempotent`
    /// dedupes a redelivered replay; `None` generates a fresh id).
    pub async fn publish_with_message_id(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &[(String, String)],
        body: &[u8],
        message_id: Option<&str>,
    ) -> Result<()> {
        let message_id = Some(
            message_id
                .map(str::to_string)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        );
        self.publish_inner(exchange, routing_key, headers, body, message_id)
            .await
    }

    /// Like `publish_with_message_id`, but `None` sends no `message_id`
    /// at all instead of generating one. The replicate sink uses this so
    /// BEGIN/COMMIT marker events (which have no `event_id`) keep the
    /// envelope they had before the sink shared this handle.
    pub async fn publish_with_optional_message_id(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &[(String, String)],
        body: &[u8],
        message_id: Option<&str>,
    ) -> Result<()> {
        self.publish_inner(
            exchange,
            routing_key,
            headers,
            body,
            message_id.map(str::to_string),
        )
        .await
    }

    async fn publish_inner(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &[(String, String)],
        body: &[u8],
        message_id: Option<String>,
    ) -> Result<()> {
        let mut fields: BTreeMap<ShortString, AMQPValue> = BTreeMap::new();
        for (k, v) in headers {
            fields.insert(
                ShortString::from(k.clone()),
                AMQPValue::LongString(v.clone().into()),
            );
        }
        let make_props = || {
            let mut props = BasicProperties::default()
                .with_content_type("application/json".into())
                .with_delivery_mode(2)
                .with_headers(FieldTable::from(fields.clone()));
            if let Some(id) = &message_id {
                props = props.with_message_id(ShortString::from(id.as_str()));
            }
            props
        };

        // The lock is held across the publish: callers publish
        // sequentially (replicate session, export, replay), and holding
        // it makes reconnect-after-failure race-free.
        let mut state = self.state.lock().await;
        let mut last_err: Option<anyhow::Error> = None;
        for _attempt in 0..2 {
            if state.channel.is_none() {
                match establish(&self.amqp_url, &state.declared).await {
                    Ok(channel) => state.channel = Some(channel),
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                }
            }
            let channel = state.channel.clone().expect("channel just ensured");
            let outcome = tokio::time::timeout(PUBLISH_TIMEOUT, async {
                channel
                    .basic_publish(
                        exchange,
                        routing_key,
                        BasicPublishOptions {
                            mandatory: true,
                            ..Default::default()
                        },
                        body,
                        make_props(),
                    )
                    .await
                    .context("Failed to publish to RabbitMQ")?
                    .await
                    .context("Publish confirm failed")
            })
            .await;
            match outcome {
                // The broker answered: ack, nack, or unroutable return
                // are all final for this attempt (see ensure_confirmed).
                Ok(Ok(confirmation)) => {
                    return ensure_confirmed(confirmation, exchange, routing_key)
                }
                Ok(Err(e)) => {
                    state.channel = None;
                    last_err = Some(e);
                }
                Err(_) => {
                    state.channel = None;
                    last_err = Some(anyhow::anyhow!(
                        "RabbitMQ publish to exchange '{exchange}' timed out after \
                         {PUBLISH_TIMEOUT:?} waiting for the broker confirm"
                    ));
                }
            }
        }
        Err(last_err.expect("two attempts always record an error"))
    }
}

/// Connect, open a confirm-mode channel, and redeclare `declared`
/// exchanges, all inside one timeout so a blackholed broker cannot hang
/// startup or a reconnect.
async fn establish(amqp_url: &str, declared: &[String]) -> Result<Channel> {
    let established = tokio::time::timeout(CONNECT_TIMEOUT, async {
        let conn = connect_amqp(amqp_url)
            .await
            .context("Failed to connect to RabbitMQ")?;
        let channel = conn
            .create_channel()
            .await
            .context("Failed to open AMQP channel")?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .context("Failed to enable RabbitMQ publisher confirms")?;
        for exchange in declared {
            channel
                .exchange_declare(
                    exchange,
                    ExchangeKind::Topic,
                    ExchangeDeclareOptions {
                        durable: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .with_context(|| format!("Failed to redeclare exchange '{exchange}'"))?;
        }
        Ok::<Channel, anyhow::Error>(channel)
    })
    .await;
    match established {
        Ok(result) => result,
        Err(_) => anyhow::bail!("Connecting to RabbitMQ timed out after {CONNECT_TIMEOUT:?}"),
    }
}

/// A publish only counts as delivered on a broker ack with no returned
/// message. `Ack(Some(_))` is a mandatory publish the broker could not
/// route to any queue; `Nack` is a broker-side failure; `NotRequested`
/// means confirm mode was never enabled, so nothing was proven — all
/// three are errors the caller must retry/dead-letter, not ack past.
pub fn ensure_confirmed(
    confirmation: Confirmation,
    exchange: &str,
    routing_key: &str,
) -> Result<()> {
    match confirmation {
        Confirmation::Ack(None) => Ok(()),
        Confirmation::Ack(Some(_)) => anyhow::bail!(
            "RabbitMQ returned unroutable message (exchange '{exchange}', routing key \
             '{routing_key}': no queue bound); bind a queue or fix the routing key"
        ),
        Confirmation::Nack(_) => anyhow::bail!(
            "RabbitMQ nacked publish (exchange '{exchange}', routing key '{routing_key}')"
        ),
        Confirmation::NotRequested => anyhow::bail!(
            "RabbitMQ publisher confirms not enabled (exchange '{exchange}', routing key \
             '{routing_key}'); delivery is unproven"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_without_return_is_delivered() {
        assert!(ensure_confirmed(Confirmation::Ack(None), "pgx", "pgx.wal").is_ok());
    }

    #[test]
    fn operator_ca_applies_only_to_amqps() {
        // parse_pem_certs checks PEM/base64 shape, not X.509 validity.
        let pem = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_vec();
        let ca = Some(("ca.pem".to_string(), pem));
        let config = tls_config_for("amqps://broker:5671", ca.clone(), None).unwrap();
        assert!(config.cert_chain.is_some());
        // Plaintext ignores the bundle: PGX_TLS_CA set for PostgreSQL
        // must not couple an amqp:// connection to the file.
        let config = tls_config_for("amqp://broker:5672", ca, None).unwrap();
        assert!(config.cert_chain.is_none());
        let config = tls_config_for("amqps://broker:5671", None, None).unwrap();
        assert!(config.cert_chain.is_none());
    }

    #[test]
    fn p12_identity_applies_only_to_amqps() {
        let identity = Some((vec![1u8, 2, 3], "secret".to_string()));
        let config = tls_config_for("amqps://broker:5671", None, identity.clone()).unwrap();
        let presented = config.identity.expect("identity presented on amqps");
        assert_eq!(presented.der, vec![1u8, 2, 3]);
        assert_eq!(presented.password, "secret");
        // Plaintext ignores the identity: PGX_TLS_P12 set for an amqps
        // broker must not couple an amqp:// connection to the file.
        let config = tls_config_for("amqp://broker:5672", None, identity).unwrap();
        assert!(config.identity.is_none());
    }

    #[test]
    fn malformed_operator_ca_fails_loud_for_amqps() {
        let ca = Some(("ca.pem".to_string(), b"not a bundle\n".to_vec()));
        let err = tls_config_for("amqps://broker:5671", ca, None).unwrap_err();
        assert!(err.to_string().contains("ca.pem"), "{err}");
    }

    #[test]
    fn nack_is_an_error() {
        let err = ensure_confirmed(Confirmation::Nack(None), "pgx", "pgx.wal").unwrap_err();
        assert!(err.to_string().contains("nacked"), "{err}");
    }

    #[test]
    fn not_requested_is_an_error_not_a_delivery() {
        // Regression guard: before confirm_select was enabled at connect,
        // every publish resolved as NotRequested and callers acked past it.
        let err = ensure_confirmed(Confirmation::NotRequested, "pgx", "pgx.wal").unwrap_err();
        assert!(err.to_string().contains("unproven"), "{err}");
    }

    #[tokio::test]
    async fn connect_to_dead_broker_errors_instead_of_hanging() {
        // Regression guard for the outage path: a stopped broker must
        // surface as a fast error the retry/DLQ layer can act on, not a
        // publish that hangs until the AMQP heartbeat notices.
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            Rabbitmq::connect("amqp://guest:guest@127.0.0.1:1/%2F"),
        )
        .await
        .expect("connect must not hang");
        assert!(result.is_err());
    }

    /// Real-broker proof, run when PGX_TEST_AMQP_URL points at a throwaway
    /// RabbitMQ: publishing to a declared exchange with no queue bound
    /// must fail (mandatory + confirms), not silently drop; after binding
    /// a queue the same publish succeeds.
    #[tokio::test]
    async fn publish_confirm_against_real_broker_unroutable_fails() {
        use lapin::options::{QueueBindOptions, QueueDeclareOptions};

        let Ok(url) = std::env::var("PGX_TEST_AMQP_URL") else {
            return;
        };
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let exchange = format!("pgx-test-confirm-{suffix}");
        let queue = format!("pgx-test-confirm-q-{suffix}");

        let publisher = Rabbitmq::connect(&url).await.expect("connect publisher");
        publisher.declare_exchange(&exchange).await.unwrap();

        let err = publisher
            .publish(&exchange, "pgx.wal", &[], b"{}")
            .await
            .expect_err("unroutable publish must not report delivery");
        assert!(err.to_string().contains("unroutable"), "{err}");

        // Bind a queue on a second channel, then the publish confirms.
        let conn = Connection::connect(&url, ConnectionProperties::default())
            .await
            .unwrap();
        let channel = conn.create_channel().await.unwrap();
        channel
            .queue_declare(
                &queue,
                QueueDeclareOptions {
                    // RabbitMQ 4.x rejects transient non-exclusive queues.
                    durable: true,
                    auto_delete: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        channel
            .queue_bind(
                &queue,
                &exchange,
                "pgx.wal",
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .unwrap();

        publisher
            .publish(&exchange, "pgx.wal", &[], b"{}")
            .await
            .expect("routed publish confirms");
    }
}
