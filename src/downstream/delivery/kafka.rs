use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::message::OwnedHeaders;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use std::time::Duration;

/// Producer configuration shared by every Kafka sink seam.
///
/// The idempotent producer (`enable.idempotence`) makes the broker dedupe
/// the producer's own retries by (producer id, partition, sequence), so a
/// lost ack no longer appends the record twice. Its scope is one producer
/// session: a process restart or a caller-level redelivery is a new send
/// and still appends again — dedupe those on the `pgx-event-id` header
/// (`consume --idempotent`). This is not a transactional producer and not
/// exactly-once.
///
/// `delivery.timeout.ms` bounds the producer's internal retries. It is
/// deliberately the Kafka client default (120s), not the previous 5s:
/// idempotence only covers retries the producer itself makes, so a short
/// budget would push any broker blip longer than it back to caller-level
/// redelivery — a new sequence, i.e. a duplicate. The cost is that a dead
/// broker surfaces as a send error after up to 120s instead of 5s; the
/// replication slot simply lags meanwhile, nothing is lost.
pub fn producer_config(brokers: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers)
        .set("enable.idempotence", "true")
        // Required by (and implied by) the idempotent producer; set
        // explicitly so a librdkafka default change cannot silently
        // weaken the guarantee.
        .set("acks", "all")
        .set("max.in.flight.requests.per.connection", "5")
        .set("retries", "2147483647")
        .set("delivery.timeout.ms", "120000");
    config
}

/// Kafka producer handle shared by the sink seams.
///
/// Hides producer construction and the per-record send (topic, key, headers,
/// body) behind one `send` method.
pub struct Kafka {
    producer: FutureProducer,
}

impl Kafka {
    pub fn connect(brokers: &str) -> Result<Self> {
        let producer: FutureProducer = producer_config(brokers)
            .create()
            .context("Failed to create Kafka producer")?;

        Ok(Self { producer })
    }

    /// Publish `body` to `topic`, optionally keyed, with the given headers.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&str>,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<()> {
        let topic = topic.to_string();
        let body = body.to_string();
        let key = key.map(|s| s.to_string());

        let mut record: FutureRecord<String, String> = FutureRecord::to(&topic).payload(&body);
        if let Some(key) = &key {
            record = record.key(key);
        }

        let mut owned = OwnedHeaders::new();
        for (k, v) in headers {
            owned = owned.insert(rdkafka::message::Header {
                key: k,
                value: Some(v.as_bytes()),
            });
        }
        let record = record.headers(owned);

        self.producer
            .send(record, Timeout::After(Duration::from_secs(5)))
            .await
            .map_err(|(e, _)| anyhow::anyhow!("Kafka delivery error: {e}"))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_config_enables_idempotence_with_required_settings() {
        let config = producer_config("broker1:9092,broker2:9092");
        assert_eq!(
            config.get("bootstrap.servers"),
            Some("broker1:9092,broker2:9092")
        );
        assert_eq!(config.get("enable.idempotence"), Some("true"));
        assert_eq!(config.get("acks"), Some("all"));
        assert_eq!(
            config.get("max.in.flight.requests.per.connection"),
            Some("5")
        );
        assert_eq!(config.get("retries"), Some("2147483647"));
        assert_eq!(config.get("delivery.timeout.ms"), Some("120000"));
    }

    #[test]
    fn librdkafka_accepts_the_idempotent_producer_config() {
        // Producer creation validates the config combination synchronously
        // (idempotence rejects e.g. acks != all or max.in.flight > 5), so
        // constructing against an unreachable broker proves librdkafka
        // accepts these settings; connecting happens in the background.
        let producer: std::result::Result<FutureProducer, _> =
            producer_config("127.0.0.1:1").create();
        assert!(producer.is_ok(), "config rejected: {:?}", producer.err());
    }

    #[tokio::test]
    async fn send_against_real_broker_when_configured() {
        // Env-gated: PGX_TEST_KAFKA_BROKERS=localhost:9092 cargo test kafka
        // Proves an idempotent producer can deliver to a real broker.
        // Retry-dedupe itself needs broker fault injection (ack loss) and
        // is covered by the S1 fault suite, not here.
        let Ok(brokers) = std::env::var("PGX_TEST_KAFKA_BROKERS") else {
            return;
        };
        let kafka = Kafka::connect(&brokers).expect("connect");
        kafka
            .send(
                "pgx-test-idempotence",
                Some("pgx-test"),
                &[("pgx-event-id".to_string(), "pgx-test-event".to_string())],
                r#"{"event_id":"pgx-test-event"}"#,
            )
            .await
            .expect("idempotent send should be acked by the broker");
    }
}
