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
| WAL worker → delivery loop | `--buffer-events` (env `PGX_BUFFER_EVENTS`, config `buffer_events`), default **8192 events**, plus a fixed **64 MiB byte budget** on queued raw payload | The worker blocks on send; backpressure propagates over the replication connection to PostgreSQL. Slot lag / retained WAL grows (see `--max-retained-wal-bytes` and the `pgx_slot_*` gauges) instead of memory growing or events dropping. |
| Sink delivery | One event at a time, ack after confirm, bounded retries then DLQ | A slow sink stalls the stream (by design — ordering and at-least-once are preserved); it does not accumulate an in-process backlog beyond the buffer above. |
| Postgres sink | `--batch-size` (default 1000) pre-allocates the per-transaction statement buffer | Target transactions follow source WAL boundaries and are never split; a single huge source transaction is buffered whole. That is a correctness choice, and it means one giant transaction's memory is not bounded by `--batch-size`. |
| Parquet / Iceberg sinks | `--max-rows` (default 100000, total across tables), `--flush-interval` (default 300 s), and a fixed 64 MiB buffered-JSON byte budget, whichever hits first | Flush to a file; the stream waits for the write. Until a flush lands, the slot ack is capped at the last flushed position, so retained WAL — not memory — is the crash buffer for the unflushed batch; a failed flush rebuffers and the ack stays capped. |
| Snapshot / backfill copy | Chunked copy (1000-row applier chunks; backfill cursor at chunk boundaries) | Rows stream through the same sink path; the table is never loaded into memory whole. |

Caveats, stated plainly:

- The two bounds compose: 8192 small events is a few MB and hits the
  count bound first; large-TOAST events hit the 64 MiB byte budget
  first (charged per KiB of raw pgoutput payload, released as
  delivery takes each event; keepalive/boundary events are not
  charged). Overshoot is at most the event the worker holds while
  waiting for budget plus the one delivery is processing, each at
  most the 64 MiB framing cap. The failure mode past either bound
  is slot lag, not loss.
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
| Kafka / NATS | Sequential fetch → process → ack/commit per message | Kafka's librdkafka fetch queue is capped (`queued.max.messages.kbytes=65536`, `fetch.max.bytes=67108864`; the defaults buffer ~1 GiB). NATS pull fetch is one message at a time in this session. |
| Any broker message | 64 MiB per-message cap (payload + key + headers), matching the replication framing cap | Oversize messages are settled as parse-stage poison without copying/parsing the body: lenient mode dead-letters a size note (body not retained) and nacks without requeue; strict mode aborts with requeue. The broker client has already allocated the raw bytes — the cap stops the String/JSON-tree/DLQ amplification. RabbitMQ prefetch bounds count, not bytes (AMQP prefetch-size is ignored by RabbitMQ), so 100 in-flight near-cap messages remain the worst case there. |
| Dedupe cache (`--idempotent`) | 500,000 ids across two generations, ids over 1 KiB not recorded; TTL (`--dedup-ttl`, default 900 s) still applies | TTL alone bounds by rate × TTL, so at high message rate the oldest generation is evicted whole (logged) and the effective dedupe window shrinks below the TTL instead of memory growing. A redelivery older than the window reprocesses; idempotent sink keys absorb it. |
| GraphQL resolver queries (enrichment/composition, also `graphql` command) | One query's result is capped at **100,000 rows / 64 MiB raw**, counted while streaming | Past either cap the query fails loud (never silently truncated — that would corrupt the assembled document); narrow the resolver with LIMIT/WHERE. The cross-message DataLoader cache holds at most 256 entries and refuses entries over 100,000 child rows. Prepared-statement caches are keyed by resolver SQL from config, so they are bounded by the config, not by data. The **assembled document** across all resolvers in one execution is additionally capped at a 256 MiB estimated-size budget, charged where rows enter from each query — a non-batched child resolver runs one capped query per parent and nested levels multiply, so per-query caps alone did not bound the total. |
| Embed template rendering (`consume --embed-*`) | Rendered text capped at **1 MiB**, enforced by a capped writer during rendering | The template is operator-supplied but the document is not: a loop over a document array repeating a large field would otherwise amplify output far beyond the capped input message. Past the cap the embed stage fails and the consume error policy applies (DLQ/abort). Embedding API responses are separately capped at 16 MiB, and the returned vector at 16,384 dimensions with finite values only, so a hostile or broken provider cannot amplify a capped body into a multi-million-element document field. |
| Operator files (config, `--file` SQL, GraphQL schema/query, TLS material, backfill state) | 16 MiB per file, read through one capped helper; GraphQL schema/query directory scans additionally bounded at **64 MiB total / 4096 files** | Operator assets, but a mistyped path (huge log, `/dev/zero`) previously buffered until OOM; oversized files fail loud naming path and cap. The per-file cap alone did not bound a directory of many just-under-cap files, which the schema loader retains whole. |
| MCP `query` tool | 1000 rows **and 8 MiB raw result**, counted while streaming; cells displayed truncated at 8 KiB | The row cap alone did not bound memory (1000 large text/TOAST values). Past either cap the stream stops and the result is marked truncated with the cap that fired. A single row over the budget is received once (the client allocates it before it can be measured) but not retained. `info`/`doctor` catalog queries are operator-run and bounded by schema size, not data volume; `doctor` subprocess probes (`psql --version`, `ldconfig`, `pkg-config`) and the `pgx psql` candidate lookup share a bounded probe (5 s deadline, capped retained output; a candidate exiting non-zero on `--version` is skipped), and `doctor`'s database checks run under a 10 s query deadline, so a wedged probe or blackholed database cannot hang the diagnostic or the lookup. The interactive `psql` session itself keeps inherited stdio with no deadline — it is the operator's own session. |
| Elasticsearch sink | Bulk buffer flushes at 500 documents; confirmed pushes resolve only on the `_bulk` response | Callers block on confirmation, so a slow Elasticsearch backpressures the source ack instead of buffering. |

## `query` / `export` (operator SQL → terminal / file / sink)

| Source | Bound | When full |
| --- | --- | --- |
| `query --limit` (default 500), `export --limit` (default 0 = unlimited) | Enforced **while streaming** (`query_raw`), not after collecting the result | Reading stops at the limit and the output says more rows exist; the server stops sending. File formats (Excel/CSV/JSON) and Iceberg still hold the kept rows in memory to build the output, so `--limit 0` on a huge result is an explicit unbounded collect. The writers do not multiply that: CSV streams row by row and JSON streams a pretty array row by row (no whole-result `Value` tree or output string); Excel worksheets use rust_xlsxwriter constant-memory mode (rows flush to a temp file, strings inline), so the workbook does not retain a second copy of every cell; the collected rows themselves remain the operator's `--limit` choice. Elasticsearch/RabbitMQ export publish per row as they stream. |

## What is deliberately not here

- No unbounded channel anywhere in the delivery paths (verified by
  inventory: the only channels are the bounded ones above plus
  watch/oneshot signalling).
- No task-per-event fan-out; concurrency would break per-stream
  ordering, which the delivery guarantees rely on.
- No spill-to-disk queue: the replication slot (source side) and the
  broker (consume side) are already the durable buffers. Adding a
  local queue would duplicate them and weaken the ack semantics.
