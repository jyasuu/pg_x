# Backpressure and resource bounds

What happens when a downstream is slower than the source, per path.
The design rule: **bounded buffers, blocking by default, drops only
where the source itself is lossy and the drop is counted, logged, and
dead-lettered** — never an unbounded queue and never a silent drop.
No path spawns a task per event; delivery is sequential per stream,
which is what makes the bounds below meaningful.

## `replicate` (WAL → sink)

| Stage | Bound | When full |
| --- | --- | --- |
| WAL worker → delivery loop | `--buffer-events` (env `PGX_BUFFER_EVENTS`, config `buffer_events`), default **8192 events** | The worker blocks on send; backpressure propagates over the replication connection to PostgreSQL. Slot lag / retained WAL grows (see `--max-retained-wal-bytes` and the `pgx_slot_*` gauges) instead of memory growing or events dropping. |
| Sink delivery | One event at a time, ack after confirm, bounded retries then DLQ | A slow sink stalls the stream (by design — ordering and at-least-once are preserved); it does not accumulate an in-process backlog beyond the buffer above. |
| Postgres sink | `--batch-size` (default 1000) pre-allocates the per-transaction statement buffer | Target transactions follow source WAL boundaries and are never split; a single huge source transaction is buffered whole. That is a correctness choice, and it means one giant transaction's memory is not bounded by `--batch-size`. |
| Parquet / Iceberg sinks | `max_rows` (default 100000) and `flush_interval` (default 300 s) per table buffer | Flush to a file; the stream waits for the write. Until a flush lands, the slot ack is capped at the last flushed position, so retained WAL — not memory — is the crash buffer for the unflushed batch; a failed flush rebuffers and the ack stays capped. |
| Snapshot / backfill copy | Chunked copy (1000-row applier chunks; backfill cursor at chunk boundaries) | Rows stream through the same sink path; the table is never loaded into memory whole. |

Caveats, stated plainly:

- `--buffer-events` bounds event **count**, not bytes. 8192 events of
  small rows is a few MB; 8192 events carrying large TOAST values can
  be far more. Lower it when rows are large.
- There is no byte-based cap today. If you need a hard memory ceiling,
  combine a small `--buffer-events` with a container memory limit and
  watch slot lag — the failure mode is lag, not loss.
- `--buffer-events 0` is rejected at startup (a zero-capacity channel
  could never make progress).

## `listen` (NOTIFY → sink)

NOTIFY itself is not durable, so this path offers a choice
(`--channel-full-behavior`, buffer 1024 notifications):

| Behavior | When full |
| --- | --- |
| `block` | The listener blocks; backpressure propagates to PostgreSQL. Nothing is dropped, but one slow sink stalls every channel on the connection. |
| `drop_oldest` (default) | The incoming notification is dropped — counted, logged, and dead-lettered when the DLQ is enabled (it is by default), so it is replayable rather than silent. |
| `grow` | A large bounded buffer (100,000); beyond that, same counted/logged/dead-lettered drop as `drop_oldest`. |

## `consume` (broker → GraphQL → sink)

| Source | Bound | When full |
| --- | --- | --- |
| RabbitMQ | `--prefetch-count`, default **100** unacknowledged messages | The broker stops delivering until acks free capacity; the backlog stays in the broker, not in this process. Explicit `--prefetch-count 0` opts into AMQP "no limit" — the broker may then push an unbounded unacked backlog into this process, which is why it is no longer the default. |
| Kafka / NATS | Sequential fetch → process → ack/commit per message | No in-process queue beyond the client's own fetch buffer. |
| Elasticsearch sink | Bulk buffer flushes at 500 documents; confirmed pushes resolve only on the `_bulk` response | Callers block on confirmation, so a slow Elasticsearch backpressures the source ack instead of buffering. |

## What is deliberately not here

- No unbounded channel anywhere in the delivery paths (verified by
  inventory: the only channels are the bounded ones above plus
  watch/oneshot signalling).
- No task-per-event fan-out; concurrency would break per-stream
  ordering, which the delivery guarantees rely on.
- No spill-to-disk queue: the replication slot (source side) and the
  broker (consume side) are already the durable buffers. Adding a
  local queue would duplicate them and weaken the ack semantics.
