# AevDB Optional HTTP API

The server is an optional adapter over the embedded database. The Rust library does not depend on it and can be used without opening a network listener.

## Start

Use a strong random bearer token and keep it outside source control:

```bash
export AEVDB_SERVER_TOKEN="$(openssl rand -hex 32)"
export AEVDB_PATH="./data/aevdb.wal"
export AEVDB_BIND="127.0.0.1:8787"
cargo run --release -p aevdb-server
```

Environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `AEVDB_SERVER_TOKEN` | required | Bearer token, minimum 32 bytes |
| `AEVDB_PATH` | `./data/aevdb.wal` | Database WAL path |
| `AEVDB_BIND` | `127.0.0.1:8787` | Listener address |

The listener binds to loopback by default. To expose it beyond the local machine, place it behind a TLS-terminating reverse proxy, restrict network access, and manage the bearer token as a secret. The server does not implement TLS itself.

## Authentication

Every endpoint requires:

```http
Authorization: Bearer YOUR_TOKEN
```

Unauthenticated requests receive HTTP 401. The server does not provide user accounts or per-user roles; the configured token grants access to all available endpoints and must be protected as an administrator credential.

## Endpoints

### `GET /v1/health`

Returns the embedded engine health state.

### `GET /v1/stats`

Returns graph counts, WAL size and sequence, health, and current-process recovery/commit/checkpoint/backup counters.

### `POST /v1/query` and the administrator routes described above

Executes the read-only AevQL subset.

Request:

```json
{
  "query": "MATCH (n:Person) WHERE n.status = \"active\" RETURN n"
}
```

Response contains matching node IDs, labels, properties, and result count.

## Limits and current constraints

- Request body limit: 64 KiB.
- Query text limit: 16 KiB.
- Request timeout: 15 seconds.
- Only read-only AevQL queries are exposed. There are no HTTP mutation endpoints.
- One process owns the database path; a second server process cannot open the same path concurrently.
- All routes use one bearer token. Fine-grained authorization, token rotation, audit-log persistence, TLS termination, rate limiting, and API compatibility guarantees are not implemented.
- This server is an early optional adapter, not a production deployment recommendation.
