# Running pgx under systemd

[`pgx.service`](pgx.service) is a template unit for the common
deployment: one `pgx replicate` process streaming a publication to
one sink, supervised by systemd. pgx needs no other service of its
own — progress lives in the PostgreSQL replication slot, failed
events in a local DLQ file — so the unit is the whole deployment.

## Install

```bash
# Binary (default build includes webhook/rabbitmq/elasticsearch/nats;
# --no-default-features is the minimal shell/stdout build)
cargo build --release
sudo install -m 0755 target/release/pgx /usr/local/bin/pgx

# Dedicated user and secrets file (mode 0600: it holds credentials)
sudo useradd --system --home-dir /var/lib/pgx --shell /usr/sbin/nologin pgx
sudo install -d -m 0750 /etc/pgx
sudo install -m 0600 /dev/null /etc/pgx/pgx.env
sudoedit /etc/pgx/pgx.env
```

`/etc/pgx/pgx.env`:

```ini
DATABASE_URL=postgres://pgx:secret@db.internal:5432/mydb
WEBHOOK_URL=https://hooks.example.com/orders
PGX_LOG_JSON=1
```

Then edit the `ExecStart` sink and `--publication` in the unit for
your deployment and enable it:

```bash
sudo install -m 0644 docs/pgx.service /etc/systemd/system/pgx.service
sudoedit /etc/systemd/system/pgx.service   # publication + sink
sudo systemctl daemon-reload
sudo systemctl enable --now pgx
journalctl -u pgx -f
```

## Why the unit looks like this

- **Secrets in `EnvironmentFile`, not the unit.** `DATABASE_URL`,
  `WEBHOOK_URL`, `AMQP_URL`, `KAFKA_BROKERS`, `NATS_URL`, `ES_URL`,
  `PGX_TLS_CA` / `PGX_TLS_CERT` / `PGX_TLS_KEY` / `PGX_TLS_P12` and
  the other `PGX_*` knobs are all environment-read, so the unit file
  itself stays shareable and the env file can be `0600`.
- **`StateDirectory=pgx` is the only writable path.** The DLQ
  (`PGX_DLQ_PATH=/var/lib/pgx/dlq.jsonl`, created `0600` on the
  first failed event) and `HOME` (for `~/.pgx/config.toml` if you
  use named connections) live there; `ProtectSystem=strict` makes
  everything else read-only.
- **`Restart=on-failure`, not `always`.** pgx reconnects to
  PostgreSQL and to its sink by itself, forever by default
  (`--max-reconnect-attempts 0`), so a broker or database outage is
  not a process exit. systemd restart covers the process actually
  dying; a clean `systemctl stop` exits `0` and stays stopped.
- **`TimeoutStopSec=150s`.** `SIGTERM` is the graceful stop: the
  in-flight delivery finishes (including its bounded retries), the
  sink is flushed, and the slot resumes from the last confirmed LSN
  on the next start — anything delivered but unacknowledged is
  redelivered under the same `event_id`. But shutdown is only
  observed between deliveries, and a single slow send bounds stop
  latency: a Kafka send against a dead broker can take its full
  120 s delivery timeout. 150 s lets that finish instead of
  escalating to `SIGKILL` mid-delivery (which is still safe —
  at-least-once redelivery — just less clean). Lower it if your
  sink's worst send is faster and you prefer quicker stops.
- **Metrics on loopback.** The unit sets
  `PGX_METRICS_ADDR=127.0.0.1:9464`; the endpoint has no auth, so
  keep it on loopback (or a private interface) and let Prometheus
  scrape `/metrics` locally. `GET /readyz` returns `200` only while
  a replication session is streaming — usable as an external probe,
  e.g. from a monitoring check; systemd itself does not need it
  because pgx stays up and reconnecting through outages.
- **Hardening is on by default.** `NoNewPrivileges`,
  `ProtectSystem=strict`, `PrivateDevices`, an empty capability
  bounding set, and address families limited to `AF_INET`,
  `AF_INET6`, `AF_UNIX` (DNS/NSS). One exception to review: the
  `shell` sink executes operator commands as the `pgx` user under
  these restrictions — if your command needs devices, home
  directories, or other address families, loosen the specific
  setting rather than dropping the block. `MemoryDenyWriteExecute`
  is fine for pgx itself; a shell command that JITs may need it
  removed.

## Operating notes

- **Logs** go to stdout/stderr, so `journalctl -u pgx` is the log;
  `PGX_LOG_JSON=1` switches to newline-delimited JSON for
  aggregators.
- **DLQ replay** is a separate one-shot command, run by hand or from
  a timer once the sink is fixed — it reads the same file the unit
  writes:

  ```bash
  sudo -u pgx PGX_DLQ_PATH=/var/lib/pgx/dlq.jsonl \
    /usr/local/bin/pgx dlq list
  sudo -u pgx env PGX_DLQ_PATH=/var/lib/pgx/dlq.jsonl \
    WEBHOOK_URL=https://hooks.example.com/orders \
    /usr/local/bin/pgx dlq replay webhook
  ```

- **Upgrading** is replacing the binary and `systemctl restart pgx`;
  the slot position is in PostgreSQL, not in the process, and the
  DLQ/event formats stay readable across versions (see
  [compatibility.md](compatibility.md)). Events delivered during
  the restart window are redelivered under the same `event_id`.
- **Multiple publications/sinks**: run one unit instance per stream
  (`pgx@orders.service`, `pgx@billing.service` with a templated
  unit and per-instance env files), each with its own slot
  (`--slot`) and DLQ path. Instances are independent processes;
  there is no shared state to coordinate.
