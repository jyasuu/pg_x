use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;

/// A message received from a broker.
#[allow(dead_code)]
pub struct BrokerMessage {
    /// The queue/topic this message arrived on.
    pub topic: String,
    /// Raw payload body.
    pub payload: String,
    /// Message headers/metadata.
    pub headers: HashMap<String, String>,
    /// Stable identity for this message across redeliveries, when the broker
    /// provides one (Kafka record key or `<partition>:<offset>`; RabbitMQ AMQP
    /// `message_id` property). `None` means no native identity — the payload is
    /// deliberately not hashed, since two distinct identical-bodied messages
    /// would falsely dedupe.
    pub message_id: Option<String>,
    /// Opaque handle for ack/nack (delivery tag, offset, etc.).
    pub delivery_tag: DeliveryTag,
}

/// Opaque handle for ack/nack. Brokers encode their native tag into this, so
/// the packed `(partition, offset)` convention stays out of the interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryTag(u64);

impl DeliveryTag {
    /// Wrap a broker-native tag that fits in a `u64` (e.g. an AMQP delivery tag
    /// or a JetStream stream sequence).
    #[cfg(any(feature = "rabbitmq", feature = "nats", test))]
    pub fn from_u64(tag: u64) -> Self {
        Self(tag)
    }

    #[cfg(any(feature = "rabbitmq", feature = "nats"))]
    pub fn as_u64(&self) -> u64 {
        self.0
    }

    /// Encode a Kafka `(partition, offset)` record position.
    #[cfg(feature = "kafka")]
    pub fn kafka(partition: i32, offset: i64) -> Self {
        Self(((partition as u64) << 32) | (offset as u64))
    }

    /// Decode a Kafka `(partition, offset)` record position.
    #[cfg(feature = "kafka")]
    pub fn kafka_position(&self) -> (i32, i64) {
        ((self.0 >> 32) as i32, (self.0 & 0xFFFF_FFFF) as i64)
    }
}

/// Hard cap on one broker message (payload + key + headers) the consume
/// session will materialize. Matches the replication framing cap
/// (`MAX_MESSAGE_SIZE`): pgx-produced CDC events never exceed it, and the
/// session's JSON `Value` tree would otherwise amplify a hostile or broken
/// producer's message several-fold in memory. The broker client has
/// already allocated the raw bytes when this fires — the cap stops the
/// copy/parse/DLQ amplification and gives the message a settle outcome
/// instead of a poison redelivery loop.
pub const MAX_BROKER_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// A broker message over [`MAX_BROKER_MESSAGE_BYTES`], reported without
/// its body so the session can settle it (dead-letter note + nack, or
/// abort under the strict policy) without copying or parsing it.
pub struct OversizeMessage {
    pub topic: String,
    /// Total measured size (payload + key + headers where applicable).
    pub size: usize,
    pub message_id: Option<String>,
    pub delivery_tag: DeliveryTag,
}

/// `Some(RecvOutcome::Oversize)` when `size` exceeds the cap. A
/// `message_id` longer than 256 bytes is dropped rather than retained:
/// it would otherwise be copied into logs and the DLQ record.
#[cfg(any(feature = "rabbitmq", feature = "nats", feature = "kafka", test))]
pub fn oversize_outcome(
    topic: String,
    size: usize,
    message_id: Option<String>,
    delivery_tag: DeliveryTag,
) -> Option<RecvOutcome> {
    if size <= MAX_BROKER_MESSAGE_BYTES {
        return None;
    }
    Some(RecvOutcome::Oversize(OversizeMessage {
        topic,
        size,
        message_id: message_id.filter(|id| id.len() <= 256),
        delivery_tag,
    }))
}

/// Outcome of [`Consumer::recv`]: a message, or a closed consumer.
#[allow(dead_code)]
pub enum RecvOutcome {
    /// A message arrived.
    Message(BrokerMessage),
    /// A message arrived but exceeds [`MAX_BROKER_MESSAGE_BYTES`]; its
    /// body was not materialized. The session settles it like a poison
    /// (parse-stage) message.
    Oversize(OversizeMessage),
    /// The consumer ended (connection/channel closed); no more messages.
    Closed,
}

/// Consumer pulls messages from a broker.
#[async_trait]
pub trait Consumer: Send + Sync {
    fn name(&self) -> &str;
    /// Receive the next message, blocking until one arrives. `Err` and
    /// [`RecvOutcome::Closed`] both mean no more messages will come and the
    /// session should escalate to reconnect; `Err` additionally carries the
    /// broker error.
    async fn recv(&self) -> Result<RecvOutcome>;
    /// Acknowledge successful processing.
    async fn ack(&self, tag: DeliveryTag) -> Result<()>;
    /// Negative acknowledgement (requeue = true to redeliver, false to discard/dead-letter).
    async fn nack(&self, tag: DeliveryTag, requeue: bool) -> Result<()>;
}

/// Sink receives a fully composed GraphQL document.
#[async_trait]
pub trait ConsumeSink: Send + Sync {
    fn name(&self) -> &str;
    /// Deliver `doc` to the sink. `msg_id` is `Some` only when idempotent mode
    /// is active, and lets the sink derive a stable key when it has no explicit
    /// document field to key on.
    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversize_boundary_and_id_guard() {
        let tag = DeliveryTag::from_u64(1);
        assert!(oversize_outcome("t".into(), MAX_BROKER_MESSAGE_BYTES, None, tag).is_none());
        match oversize_outcome(
            "t".into(),
            MAX_BROKER_MESSAGE_BYTES + 1,
            Some("x".repeat(300)),
            tag,
        ) {
            Some(RecvOutcome::Oversize(m)) => {
                assert_eq!(m.size, MAX_BROKER_MESSAGE_BYTES + 1);
                assert_eq!(m.message_id, None, "oversized id must not be retained");
            }
            _ => panic!("expected Oversize"),
        }
    }
}
