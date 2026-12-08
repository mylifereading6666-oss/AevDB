# AevDB Observability

AevDB provides three separate observability paths. They are opt-in and do not make the embedded library depend on a server.

## Durable database event log

The Rust API can append database lifecycle events to a JSON Lines file. Each event is synchronously written and synced before the listener returns.

```rust
use aevdb::{Database, PersistentEventLog};

let mut db = Database::open("./data/aevdb.wal")?;
let event_log = PersistentEventLog::open("./data/aevdb-events.jsonl")?;
db.set_event_listener(event_log.listener());

// Perform writes, checkpoints, and backups here.

if let Some(error) = event_log.last_error() {
    eprintln!("event log write failed: {error}");
}
event_log.sync()?;
```

Events currently include committed WAL mutations, completed checkpoints, and completed backups. The sink uses append-only JSONL. Applications should rotate/archive this file using their normal log-retention process. A listener write failure is retained in `last_error()`; it does not roll back an already committed graph mutation.

## Prometheus

The optional HTTP server exposes authenticated Prometheus text metrics at:

```text
GET /metrics
```

Metrics include current nodes, edges, property indexes, WAL bytes, committed WAL records, and database health. Configure Prometheus to scrape the endpoint with the same bearer credential used by the API. Do not expose this endpoint publicly without TLS and network restrictions.

## OpenTelemetry OTLP metrics

Set `AEVDB_OTLP_ENDPOINT` to an OTLP/HTTP metrics endpoint, for example:

```bash
export AEVDB_OTLP_ENDPOINT=http://127.0.0.1:4318/v1/metrics
cargo run --release -p aevdb-server
```

When configured, the HTTP server exports request counts and request-duration histograms using the OpenTelemetry OTLP HTTP binary protocol. Without this variable, no OTLP exporter is created and no telemetry is sent externally. The SDK export interval can be configured with `OTEL_METRIC_EXPORT_INTERVAL` (milliseconds).

The OpenTelemetry SDK exports telemetry; a Collector or compatible backend is responsible for storage, querying, dashboards, and alerting. See the [official Rust OpenTelemetry documentation](https://opentelemetry.io/docs/languages/rust/) and [OTLP exporter documentation](https://docs.rs/opentelemetry-otlp/latest/opentelemetry_otlp/).

## HTTP security and audit trail

The optional server supports:
- `AEVDB_ADMIN_TOKEN` (legacy alias: `AEVDB_SERVER_TOKEN`): administrator token.
- `AEVDB_READ_TOKEN`: read-only token; defaults to the administrator token on first initialization.
- `AEVDB_READ_TOKEN_HASH_FILE`: persisted SHA-256 hash for the reader token.
- `AEVDB_AUDIT_LOG`: append-only JSONL request and administrator-action audit log.
- `AEVDB_OTLP_ENDPOINT`: optional OTLP metrics endpoint.

Every token must contain at least 32 bytes. Reader tokens can access health, stats, Prometheus metrics, and read-only queries. Administrator tokens can additionally checkpoint the database and rotate the reader token. The rotation endpoint returns the new token once; only its SHA-256 hash is persisted. The server applies a per-token limit of 120 requests per 60 seconds and synchronizes each audit record before continuing.

The administrator token is environment-configured and is not rotated by the reader-token endpoint. Keep all token material and hash/audit files outside source control, restrict filesystem permissions, and use a TLS-terminating reverse proxy for non-loopback access.
