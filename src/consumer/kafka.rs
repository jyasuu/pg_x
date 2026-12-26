#[cfg(feature = "kafka")]
#[allow(clippy::module_inception)]
pub mod kafka {
    use anyhow::{Context, Result};
    use async_trait::async_trait;
    use rdkafka::{
        consumer::{CommitMode, Consumer as RdKafkaConsumer, StreamConsumer},
        message::{BorrowedMessage, Headers, Message},
        ClientConfig, TopicPartitionList,
    };
    use std::collections::HashMap;

    use super::super::message_id::{derive_message_id, NativeId};
    use super::super::r#trait::{
        oversize_outcome, BrokerMessage, Consumer, DeliveryTag, RecvOutcome,
    };

    pub struct KafkaConsumer {
        consumer: StreamConsumer,
        topic: String,
        last_offsets: tokio::sync::Mutex<HashMap<i32, i64>>,
    }

    impl KafkaConsumer {
        /// Consumer configuration, extracted so tests can prove librdkafka
        /// accepts the fetch-queue bounds without a broker.
        fn consumer_config(brokers: &str, group_id: &str) -> Result<ClientConfig> {
            let mut config = ClientConfig::new();
            crate::downstream::delivery::kafka::apply_kafka_properties(&mut config)?;
            config
                .set("bootstrap.servers", brokers)
                .set("group.id", group_id)
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "latest")
                .set("max.poll.interval.ms", "300000")
                // Bound librdkafka's internal fetch queue: the defaults
                // buffer up to ~1 GiB (queued.max.messages.kbytes) ahead
                // of a session that processes one message at a time.
                // fetch.max.bytes matches the per-message cap; a single
                // record larger than it is still returned once (broker
                // progress guarantee) and settled as oversize by recv().
                .set("queued.max.messages.kbytes", "65536")
                .set("fetch.max.bytes", "67108864");
            Ok(config)
        }

        pub async fn connect(brokers: &str, topic: &str, group_id: &str) -> Result<Self> {
            let consumer: StreamConsumer = Self::consumer_config(brokers, group_id)?
                .create()
                .context("Failed to create Kafka consumer")?;

            consumer
                .subscribe(&[topic])
                .context("Failed to subscribe to Kafka topic")?;

            Ok(Self {
                consumer,
                topic: topic.to_string(),
                last_offsets: tokio::sync::Mutex::new(HashMap::new()),
            })
        }

        fn msg_to_broker(&self, msg: &BorrowedMessage) -> BrokerMessage {
            let payload = msg
                .payload()
                .map(|d| String::from_utf8_lossy(d).to_string())
                .unwrap_or_default();

            let mut headers = HashMap::new();
            headers.insert("x-partition".to_string(), msg.partition().to_string());
            headers.insert("x-offset".to_string(), msg.offset().to_string());

            if let Some(key) = msg.key() {
                headers.insert(
                    "x-key".to_string(),
                    String::from_utf8_lossy(key).to_string(),
                );
            }

            if let Some(hdrs) = msg.headers() {
                for i in 0..hdrs.count() {
                    let hdr = hdrs.get(i);
                    let val_str = String::from_utf8_lossy(hdr.value.unwrap_or(b"")).to_string();
                    headers.insert(hdr.key.to_string(), val_str);
                }
            }

            let message_id = Self::kafka_message_id(
                headers.get("pgx-event-id").map(String::as_str),
                msg.key()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .as_deref(),
                msg.partition(),
                msg.offset(),
            );

            BrokerMessage {
                topic: self.topic.clone(),
                payload,
                headers,
                message_id: Some(message_id),
                delivery_tag: DeliveryTag::kafka(msg.partition(), msg.offset()),
            }
        }

        /// Dedupe identity, most specific first: the producer-set
        /// `pgx-event-id` header (stable per WAL change; `replicate kafka`
        /// keys records by table name, so the record key alone would
        /// falsely dedupe distinct changes on the same table), then the
        /// record key, then the stable `partition:offset` position.
        fn kafka_message_id(
            event_id: Option<&str>,
            key: Option<&str>,
            partition: i32,
            offset: i64,
        ) -> String {
            match event_id.filter(|id| !id.is_empty()).or(key) {
                Some(k) if !k.is_empty() => {
                    derive_message_id(NativeId::Provided(k.to_string())).unwrap()
                }
                _ => derive_message_id(NativeId::KafkaPosition(partition, offset)).unwrap(),
            }
        }
    }

    #[async_trait]
    impl Consumer for KafkaConsumer {
        fn name(&self) -> &str {
            "kafka"
        }

        async fn recv(&self) -> Result<RecvOutcome> {
            match self.consumer.recv().await {
                Ok(msg) => {
                    // Size cap (payload + key + headers) before copying
                    // anything into Strings / a JSON tree.
                    let mut size =
                        msg.payload().map_or(0, |p| p.len()) + msg.key().map_or(0, |k| k.len());
                    let mut event_id: Option<String> = None;
                    if let Some(hdrs) = msg.headers() {
                        for i in 0..hdrs.count() {
                            let hdr = hdrs.get(i);
                            size += hdr.key.len() + hdr.value.map_or(0, |v| v.len());
                            if hdr.key == "pgx-event-id" {
                                if let Some(v) = hdr.value.filter(|v| v.len() <= 256) {
                                    event_id = Some(String::from_utf8_lossy(v).into_owned());
                                }
                            }
                        }
                    }
                    if let Some(outcome) = oversize_outcome(
                        self.topic.clone(),
                        size,
                        event_id,
                        DeliveryTag::kafka(msg.partition(), msg.offset()),
                    ) {
                        return Ok(outcome);
                    }
                    Ok(RecvOutcome::Message(self.msg_to_broker(&msg)))
                }
                Err(e) => Err(e).context("Kafka recv failed"),
            }
        }

        async fn ack(&self, tag: DeliveryTag) -> Result<()> {
            let (partition, offset) = tag.kafka_position();

            let mut offsets = self.last_offsets.lock().await;
            let last = offsets.entry(partition).or_insert(0i64);
            if offset > *last {
                *last = offset;
            }

            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(&self.topic, partition, rdkafka::Offset::Offset(*last + 1))
                .context("Failed to set offset for commit")?;
            self.consumer
                .commit(&tpl, CommitMode::Async)
                .context("Failed to commit Kafka offset")
        }

        async fn nack(&self, tag: DeliveryTag, requeue: bool) -> Result<()> {
            if !requeue {
                self.ack(tag).await?;
            }
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::KafkaConsumer;
        use crate::consumer::r#trait::DeliveryTag;

        #[tokio::test]
        async fn consumer_config_fetch_bounds_accepted_by_librdkafka() {
            let consumer: std::result::Result<super::StreamConsumer, _> =
                KafkaConsumer::consumer_config("127.0.0.1:1", "pgx-test")
                    .unwrap()
                    .create();
            assert!(consumer.is_ok(), "config rejected: {:?}", consumer.err());
        }

        #[test]
        fn message_id_prefers_record_key() {
            assert_eq!(
                KafkaConsumer::kafka_message_id(None, Some("order-42"), 0, 17),
                "order-42"
            );
        }

        #[test]
        fn message_id_prefers_pgx_event_id_header_over_table_key() {
            // replicate kafka keys by table name: distinct changes on one
            // table must not share a dedupe identity.
            assert_eq!(
                KafkaConsumer::kafka_message_id(Some("0/1A2B3C#0"), Some("orders"), 0, 17),
                "0/1A2B3C#0"
            );
            assert_eq!(
                KafkaConsumer::kafka_message_id(Some(""), Some("orders"), 0, 17),
                "orders"
            );
        }

        #[test]
        fn message_id_falls_back_to_partition_offset() {
            assert_eq!(KafkaConsumer::kafka_message_id(None, None, 3, 42), "3:42");
        }

        #[test]
        fn message_id_ignores_empty_key() {
            assert_eq!(
                KafkaConsumer::kafka_message_id(None, Some(""), 3, 42),
                "3:42"
            );
        }

        #[test]
        fn delivery_tag_round_trips_partition_offset() {
            // The packed convention splits the u64 as (partition << 32) | offset,
            // so offsets must fit in 32 bits — mirroring the original encoding.
            let cases = [(0, 0), (3, 42), (1024, u32::MAX as i64), (i32::MAX, 5)];
            for (partition, offset) in cases {
                let tag = DeliveryTag::kafka(partition, offset);
                assert_eq!(tag.kafka_position(), (partition, offset));
            }
        }
    }
}
