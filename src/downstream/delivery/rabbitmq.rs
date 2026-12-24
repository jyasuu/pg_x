use anyhow::{Context, Result};
use lapin::{
    options::{BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions},
    publisher_confirm::Confirmation,
    types::{AMQPValue, FieldTable, ShortString},
    BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind,
};
use std::collections::BTreeMap;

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
pub struct Rabbitmq {
    channel: Channel,
}

impl Rabbitmq {
    pub async fn connect(amqp_url: &str) -> Result<Self> {
        let conn = Connection::connect(amqp_url, ConnectionProperties::default())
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

        Ok(Self { channel })
    }

    /// Declare a durable topic exchange (idempotent).
    pub async fn declare_exchange(&self, exchange: &str) -> Result<()> {
        self.channel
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
            .context("Failed to declare exchange")?;
        Ok(())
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
        let mut fields: BTreeMap<ShortString, AMQPValue> = BTreeMap::new();
        for (k, v) in headers {
            fields.insert(
                ShortString::from(k.clone()),
                AMQPValue::LongString(v.clone().into()),
            );
        }

        let confirmation = self
            .channel
            .basic_publish(
                exchange,
                routing_key,
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                body,
                BasicProperties::default()
                    .with_content_type("application/json".into())
                    .with_delivery_mode(2)
                    .with_message_id(
                        message_id
                            .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string)
                            .into(),
                    )
                    .with_headers(FieldTable::from(fields)),
            )
            .await
            .context("Failed to publish to RabbitMQ")?
            .await
            .context("Publish confirm failed")?;

        ensure_confirmed(confirmation, exchange, routing_key)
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
