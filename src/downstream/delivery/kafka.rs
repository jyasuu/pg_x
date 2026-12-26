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
/// librdkafka properties pgx owns: letting an operator override them via
/// `PGX_KAFKA_PROPERTIES` would silently weaken the delivery guarantee
/// (or redirect the client), so they are rejected loudly instead.
const PROTECTED_PROPERTIES: &[&str] = &[
    "bootstrap.servers",
    "enable.idempotence",
    "acks",
    "max.in.flight.requests.per.connection",
    "retries",
    "delivery.timeout.ms",
    "group.id",
    "enable.auto.commit",
    "auto.offset.reset",
    // Consumer fetch-queue bounds (see KafkaConsumer::connect): raising
    // them re-opens the ~1 GiB librdkafka buffer ahead of a sequential
    // session, so pgx owns them like the guarantee keys above.
    "queued.max.messages.kbytes",
    "fetch.max.bytes",
];

/// Parse `PGX_KAFKA_PROPERTIES`: semicolon-separated librdkafka
/// `key=value` pairs. This is the only way to reach a secured broker
/// (managed Kafka is SASL_SSL-only): e.g.
/// `security.protocol=SASL_SSL;sasl.mechanisms=PLAIN;sasl.username=…;sasl.password=…`
/// or `security.protocol=SSL;ssl.ca.location=/path/ca.pem`.
/// Values may contain `=` but not `;`. Applied to producer and consumer.
pub fn parse_kafka_properties(raw: &str) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for segment in raw.split(';') {
        let segment = segment.trim();
        if segment.is_empty() {
            continue;
        }
        let (key, value) = segment.split_once('=').ok_or_else(|| {
            anyhow::anyhow!("PGX_KAFKA_PROPERTIES: expected key=value in a segment (value not shown: it may contain a password)")
        })?;
        let key = key.trim();
        if key.is_empty() {
            anyhow::bail!("PGX_KAFKA_PROPERTIES: empty key in a segment (value not shown)");
        }
        if PROTECTED_PROPERTIES.contains(&key) {
            anyhow::bail!(
                "PGX_KAFKA_PROPERTIES: {key} is managed by pgx (delivery guarantee) and cannot be overridden"
            );
        }
        out.push((key.to_string(), value.trim().to_string()));
    }
    Ok(out)
}

/// Apply operator properties from `PGX_KAFKA_PROPERTIES` (if set) to a
/// client config. Unknown property names are rejected by librdkafka at
/// client creation, so a typo fails loudly rather than silently
/// downgrading to plaintext.
pub fn apply_kafka_properties(config: &mut ClientConfig) -> Result<()> {
    if let Ok(raw) = std::env::var("PGX_KAFKA_PROPERTIES") {
        apply_kafka_properties_str(config, &raw)?;
    }
    Ok(())
}

fn apply_kafka_properties_str(config: &mut ClientConfig, raw: &str) -> Result<()> {
    for (key, value) in parse_kafka_properties(raw)? {
        config.set(&key, &value);
    }
    Ok(())
}

pub fn producer_config(brokers: &str) -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    apply_kafka_properties(&mut config)?;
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
    Ok(config)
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
        let producer: FutureProducer = producer_config(brokers)?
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
        let config = producer_config("broker1:9092,broker2:9092").unwrap();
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
            producer_config("127.0.0.1:1").unwrap().create();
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

    #[test]
    fn kafka_properties_parse_security_settings() {
        let props = parse_kafka_properties(
            "security.protocol=SASL_SSL; sasl.mechanisms=PLAIN;sasl.username=u;sasl.password=p=a=s;",
        )
        .unwrap();
        assert_eq!(
            props,
            vec![
                ("security.protocol".into(), "SASL_SSL".into()),
                ("sasl.mechanisms".into(), "PLAIN".into()),
                ("sasl.username".into(), "u".into()),
                ("sasl.password".into(), "p=a=s".into()),
            ]
        );
        assert!(parse_kafka_properties("").unwrap().is_empty());
        assert!(parse_kafka_properties("security.protocol").is_err());
        assert!(parse_kafka_properties("=SSL").is_err());
        // Error messages must not echo the segment: a malformed segment
        // can be a bare password fragment.
        let e = parse_kafka_properties("s3cret-fragment").unwrap_err();
        assert!(!format!("{e}").contains("s3cret"), "{e}");
        let e = parse_kafka_properties("=s3cret").unwrap_err();
        assert!(!format!("{e}").contains("s3cret"), "{e}");
    }

    #[test]
    fn kafka_properties_cannot_weaken_delivery_guarantee() {
        for raw in [
            "enable.idempotence=false",
            "acks=0",
            "delivery.timeout.ms=5000",
            "bootstrap.servers=evil:9092",
            "enable.auto.commit=true",
        ] {
            assert!(parse_kafka_properties(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn librdkafka_accepts_sasl_ssl_properties_and_rejects_typos() {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", "127.0.0.1:1");
        apply_kafka_properties_str(
            &mut config,
            "security.protocol=SASL_SSL;sasl.mechanisms=PLAIN;sasl.username=u;sasl.password=p",
        )
        .unwrap();
        let producer: std::result::Result<FutureProducer, _> = config.create();
        assert!(
            producer.is_ok(),
            "SASL_SSL config rejected: {:?}",
            producer.err()
        );

        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", "127.0.0.1:1");
        apply_kafka_properties_str(&mut config, "security.protoco=SASL_SSL").unwrap();
        let producer: std::result::Result<FutureProducer, _> = config.create();
        assert!(producer.is_err(), "typo property must fail loudly");
    }
}
