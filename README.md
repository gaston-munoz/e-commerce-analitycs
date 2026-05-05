# Escalafy — Analytics Pipeline

High-throughput event pipeline for an e-commerce analytics platform. Built with hexagonal architecture so the message broker, database driver, or HTTP framework can be swapped behind their respective ports without touching domain logic.

The full architectural reasoning lives in [`design.md`](./design.md) (layout, patterns applied, trade-offs). The decisions on the data model and the queue choice live in [`ideas.md`](./ideas.md).

---

## 1. Architecture overview

Five long-running components, all independently deployable:

| Component              | Port                             | Role                                                                                                         |
| ---------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `ingestion-api`      | `8080` (→ container `5000`) | Validates events, publishes to broker, returns `202 Accepted`. Never blocks on processing.                 |
| `event-consumer`     | —                               | Drains the broker in batches, persists raw events with `ON CONFLICT DO NOTHING` for dedup.                 |
| `identity-worker`    | —                               | Periodic union-find pass — links anonymous sessions into canonical users via `user_ip` + `checkout_id`. |
| `aggregation-worker` | —                               | Periodic recomputation of `daily_store_stats` so the reporting API never scans raw events.                 |
| `reporting-api`      | `8081` (→ container `5001`) | Reads from `daily_store_stats` (funnel) and a small bounded join (journey).                                |

> **macOS note:** host ports `8080`/`8081` are used because AirPlay Receiver squats on `:5000` (and Docker often holds `:5001`). The container ports inside the network remain `5000`/`5001`. To map back to `5000`/`5001` on the host, disable *System Settings → General → AirDrop & Handoff → AirPlay Receiver* and edit `docker-compose.yml`.

Internal flow:

```
HTTP client ──► ingestion-api ──► RabbitMQ ──► event-consumer ──► Postgres (events)
                                                                       │
                                              identity-worker ◄────────┤  (every N seconds)
                                                                       │
                                              aggregation-worker ◄─────┘  (every N seconds)
                                                  │
                                                  ▼
                                           daily_store_stats
                                                  ▲
                                                  │
                                            reporting-api ◄── HTTP client
```

Hexagonal layout (per service):

- **Domain** — pure dataclasses + business rules (`shared/domain`, `*/domain/*`)
- **Application** — use cases + ports (`*/application/*`)
- **Adapters (inbound)** — FastAPI routers, broker consumer loops
- **Adapters (outbound)** — Postgres repositories, RabbitMQ publisher/consumer

The two ports that decouple the broker live in `src/shared/application/ports/`:
`EventPublisher` and `EventConsumer`. The RabbitMQ implementation is in `src/shared/infrastructure/messaging/rabbitmq/`. An in-memory implementation (`.../inmemory/`) backs the unit tests.

---

## 2. Running locally

Requirements: Docker + Docker Compose (v2). Python 3.12+ if running tests or the load script outside the containers.

```bash
docker compose up --build
```

That single command:

1. starts Postgres and runs the SQL migrations from `./migrations` (mounted into Postgres' init dir),
2. starts RabbitMQ (with the management UI at `http://localhost:15672`, guest/guest),
3. builds one image used by all five Python services,
4. starts the ingestion API (host `:8080` → container `:5000`), reporting API (host `:8081` → container `:5001`), and the three workers.


```bash
curl http://localhost:8080/health
curl http://localhost:8081/health
```

Send an event:

```bash
curl -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "page_view",
    "session_id": "sess_456",
    "timestamp": "2024-01-15T10:23:45.123Z",
    "user_ip": "192.168.1.100",
    "event_object_id": "/products"
  }'
```

Send a batch (max 100 per request):

```bash
curl -X POST http://localhost:8080/events/batch \
  -H 'Content-Type: application/json' \
  -d '[ { ... }, { ... } ]'
```

Read endpoints (after the workers have ticked, default ~10s for identity, ~60s for aggregation):

```bash
curl 'http://localhost:8081/stores/store_123/report?from=2024-01-15&to=2024-01-15'
curl 'http://localhost:8081/conversions/checkout_123/journey'
```

Load test (the script described in the spec):

```bash
python load_test_example.py http://localhost:8080 --duration 300 --target-rps 20
```

---

## 3. Component interaction

- **Ingestion → Broker**: each accepted event becomes one AMQP message published to `events.exchange` with routing key `events.queue`. The `message_id` is a deterministic UUIDv5 derived from the event content; identical retries collapse downstream.
- **Broker → Consumer**: the consumer pulls in batches (`CONSUMER_BATCH_SIZE`, default 100) with a soft deadline (`CONSUMER_MAX_WAIT_MS`, default 500ms). Successful inserts → ACK; un-parseable bodies → NACK without requeue → DLX → `events.dlq`; transient DB failures → NACK with requeue.
- **Identity worker → events table**: pulls unprocessed rows with `FOR UPDATE SKIP LOCKED`, runs an in-memory union-find against signals (`ip`, `checkout_id`), persists canonical users / sessions / signals in one transaction, then flips `processed = TRUE`. Safe to run concurrently with the consumer.
- **Aggregation worker → events + sessions**: rebuilds the `(store_id, day)` rows touched by recently ingested events (`UPSERT`). Idempotent — running twice yields the same output.
- **Reporting → daily_store_stats / sessions / events**: funnel reads only the aggregate; journey is a tight bounded join scoped to one user's sessions.

---

## 4. Queue choice — why RabbitMQ

Picked **RabbitMQ** for this volume (~23 events/s mean, ~50/s peak):

- **Native dead-letter exchanges** — perfect fit for the *poison-pill* requirement. NACK without requeue moves the message to the DLQ atomically.
- **Manual ACK** — straight-line implementation of *at-least-once*. We ACK only after the row hits Postgres.
- **Operational overhead is low** — single Docker image, no ZooKeeper/KRaft to manage.

Trade-offs and alternatives:

- **Redis Streams** — fewer moving parts (Redis is often already in the stack), but no first-class DLX. Would re-implement DLQ on top of `XADD` to a `_dead` stream. Acceptable for this volume.
- **Kafka** — what we'd reach for at 10× the volume. Per-partition ordering by `store_id`, replayability, retention. Overkill for ~50 events/s and the operational footprint would dominate the build effort.

The broker is **swap-ready by design**: `EventPublisher` and `EventConsumer` are protocols in `src/shared/application/ports/`; flipping `BROKER=rabbitmq|inmemory` (or future `kafka`) in env selects the implementation in one place — `src/shared/infrastructure/messaging/factory.py`.

---

## 5. At-least-once delivery

Three guarantees stack:

1. **Publisher confirms** are enabled on the RabbitMQ channel (`RabbitMQFactory.publisher`). The publish returns only after the broker persists the message.
2. **Manual ACK after DB write**. The consumer's `RabbitMQConsumer` only `ack()`s a delivery tag once `PersistBatch` returns it in `BatchOutcome.acked`. If the consumer crashes mid-batch, the connection drops and RabbitMQ requeues every un-ACKed message automatically.
3. **Dedup on insert**. `event_uuid` is a deterministic `uuid5(NAMESPACE, store_id|type|session|ts|object)` — retried publishes and re-deliveries collapse on the `UNIQUE (event_uuid)` constraint via `ON CONFLICT DO NOTHING`. At-least-once at the broker becomes effectively-exactly-once in the DB.

Failure modes covered:

- **Poison pill** (un-parseable JSON or missing fields) — rejected, sent to DLQ. Does not block the batch.
- **Transient DB failure** (pool exhaustion, network blip) — entire batch left un-ACKed, requeued by RabbitMQ on connection close, retried on the next pull.
- **Application crash mid-batch** — same as transient DB failure: messages are not ACKed, broker requeues.

---

## 6. Schema highlights

See `migrations/`. Key design notes (full rationale in `ideas.md`):

- `events.event_uuid UNIQUE` — dedup key.
- `idx_events_unprocessed` — partial index keeps the identity worker's scan tight.
- `users.id` is internal-only — merging two users is safe because nothing external references the ID.
- `identity_signals (store_id, signal_type, signal_value, session_id) UNIQUE` — the junction table that drives the union-find.
- `daily_store_stats (store_id, day) PRIMARY KEY` — the read model the funnel endpoint hits. O(days-in-range) reads regardless of raw event volume.

---

## 7. One thing I'd change with more time

**Make `aggregation-worker` strictly incremental.** Today it rebuilds full `(store_id, day)` rows touched by recent events — correct, but recomputes whole days even if a single event arrives late. With more time I'd add an `events_aggregated` cursor (or per-day high-water mark) and apply deltas, which would let "today's" stats refresh in near real-time without a periodic full rescan.

Other near-the-line items I'd add:

- **Outbox pattern** in the ingestion API to survive a broker outage (write to `events_outbox` in the same DB transaction as the HTTP ack; a relay drains it).
- **Cache-aside in Redis** in the reporting API for closed days (24h TTL) and journeys (10 min TTL), with write-through invalidation by the aggregation worker.
- **Browser fingerprint signal** alongside IP for identity resolution — IP-only causes false positives behind shared NATs.
- **Circuit breaker** around the broker publisher and DB pool, plus separate pools for ingestion vs reporting (bulkhead).

<pre class="vditor-reset" placeholder="" contenteditable="true" spellcheck="false"><hr data-block="0"/></pre>

## 8. Tests

```bash
pip install -e ".[dev]"
pytest tests/                    # full suite — needs Docker for the Postgres integration tests
pytest tests/unit/               # pure unit tests — no Docker needed
```

- **Unit** (`tests/unit/`, ~30ms): union-find transitivity, validation chain, deterministic UUID.
- **Integration** (`tests/integration/`, ~4s): in-memory broker semantics, Postgres repositories (dedup, merge cascades, aggregate recompute, journey ordering), and an end-to-end `ingest → broker → consumer → DB → identity worker` test. Postgres is provisioned per session via `testcontainers`; tests gracefully `pytest.skip` if Docker is unreachable.

## 9. Formatting

[Black](https://black.readthedocs.io/) is the formatter. Config lives in `pyproject.toml` (line length 100, target Py 3.12).

```bash
black src tests           # apply formatting
black --check src tests   # CI-style check, exits non-zero on diffs
```

Black is a formatter, not a linter. To add real static analysis, drop in `ruff` (it covers pyflakes + pycodestyle + isort + a long tail of bug-finders) and run `ruff check src tests`.
