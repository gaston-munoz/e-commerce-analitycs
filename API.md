# API Reference

Two HTTP services. Both serve JSON, both expose a `GET /health`.

| Service | Host port | Container port | Base URL |
|---|---|---|---|
| **Ingestion API** | `8080` | `5000` | `http://localhost:8080` |
| **Reporting API** | `8081` | `5001` | `http://localhost:8081` |

> Host ports differ from container ports because macOS AirPlay Receiver squats `:5000`. See `README.md` §1 if you want to map back.

Bring everything up first:

```bash
docker compose up
```

---

## Ingestion API

> Validates events at the HTTP boundary, publishes to the broker, returns `202 Accepted` immediately. **Never blocks on processing.**

### `GET /health`

```bash
curl -s http://localhost:8080/health
```

```json
{ "status": "ok", "component": "ingestion-api" }
```

---

### `POST /events` — single event

#### Required fields

| Field | Type | Notes |
|---|---|---|
| `store_id` | string | tenant identifier |
| `event_type` | string | one of `page_view`, `add_to_cart`, `checkout_start`, `checkout_success` |
| `session_id` | string | anonymous browser session |
| `timestamp` | string | ISO 8601 (e.g. `2024-01-15T10:23:45.123Z`) |
| `user_ip` | string | valid IPv4 or IPv6 |
| `event_object_id` | string | URL path for `page_view`, product ID for `add_to_cart`, checkout ID for `checkout_*` |

#### Example — page view

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "page_view",
    "session_id": "sess_456",
    "timestamp": "2024-01-15T10:23:45.123Z",
    "user_ip": "192.168.1.100",
    "event_object_id": "/products/electronics"
  }'
```

Response (`202 Accepted`):

```json
{ "event_uuid": "0a55b6f1-2c43-5fa3-9c6f-9a87d2e9c4a1" }
```

The `event_uuid` is **deterministic** — re-sending the same payload (e.g. on retry) produces the same UUID and dedups at the database. Safe to retry without idempotency keys.

#### Example — add to cart

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "add_to_cart",
    "session_id": "sess_456",
    "timestamp": "2024-01-15T10:24:50.456Z",
    "user_ip": "192.168.1.100",
    "event_object_id": "prod_789"
  }'
```

#### Example — checkout start

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "checkout_start",
    "session_id": "sess_456",
    "timestamp": "2024-01-15T10:25:00.789Z",
    "user_ip": "192.168.1.100",
    "event_object_id": "checkout_123"
  }'
```

#### Example — checkout success

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "checkout_success",
    "session_id": "sess_456",
    "timestamp": "2024-01-15T10:25:30.000Z",
    "user_ip": "192.168.1.100",
    "event_object_id": "checkout_123"
  }'
```

#### Validation errors (`400 Bad Request`)

Missing required field:

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{ "store_id": "store_123", "event_type": "page_view" }'
```

```json
{ "detail": [ /* pydantic field-validation errors */ ] }
```

Unknown `event_type`:

```bash
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "store_id": "store_123",
    "event_type": "page_lick",
    "session_id": "sess_1",
    "timestamp": "2024-01-15T10:00:00Z",
    "user_ip": "1.1.1.1",
    "event_object_id": "/x"
  }'
```

```json
{ "detail": { "field": "event_type", "reason": "unknown event_type: 'page_lick'" } }
```

Bad timestamp / bad IP follow the same shape with `field` and `reason`.

---

### `POST /events/batch` — up to 100 events per request

Send a JSON array (no wrapping object). Partial validation: valid events are forwarded, invalid ones are reported per-index.

```bash
curl -s -X POST http://localhost:8080/events/batch \
  -H 'Content-Type: application/json' \
  -d '[
    {
      "store_id": "store_123",
      "event_type": "page_view",
      "session_id": "sess_456",
      "timestamp": "2024-01-15T10:23:45.123Z",
      "user_ip": "192.168.1.100",
      "event_object_id": "/products"
    },
    {
      "store_id": "store_123",
      "event_type": "add_to_cart",
      "session_id": "sess_456",
      "timestamp": "2024-01-15T10:23:50.456Z",
      "user_ip": "192.168.1.100",
      "event_object_id": "prod_789"
    },
    {
      "store_id": "store_123",
      "event_type": "checkout_start",
      "session_id": "sess_456",
      "timestamp": "2024-01-15T10:24:00.789Z",
      "user_ip": "192.168.1.100",
      "event_object_id": "checkout_123"
    }
  ]'
```

Response (`202 Accepted`):

```json
{
  "accepted_count": 3,
  "rejected_count": 0,
  "accepted": [
    "0a55b6f1-2c43-5fa3-9c6f-9a87d2e9c4a1",
    "1b66c7e2-3d54-6gb4-ad7g-0b98e3faf5b2",
    "2c77d8f3-4e65-7hc5-be8h-1c09f4gbg6c3"
  ],
  "errors": []
}
```

#### Mixed batch (some invalid)

```bash
curl -s -X POST http://localhost:8080/events/batch \
  -H 'Content-Type: application/json' \
  -d '[
    {"store_id":"s1","event_type":"page_view","session_id":"a","timestamp":"2024-01-15T10:00:00Z","user_ip":"1.1.1.1","event_object_id":"/p"},
    {"store_id":"s1","event_type":"page_view","session_id":"a","timestamp":"not-a-date","user_ip":"1.1.1.1","event_object_id":"/p"},
    {"store_id":"s1","event_type":"unknown_type","session_id":"a","timestamp":"2024-01-15T10:00:01Z","user_ip":"1.1.1.1","event_object_id":"/p"}
  ]'
```

```json
{
  "accepted_count": 1,
  "rejected_count": 2,
  "accepted": ["..."],
  "errors": [
    { "index": 1, "field": "timestamp",  "reason": "not a valid ISO 8601 datetime" },
    { "index": 2, "field": "event_type", "reason": "unknown event_type: 'unknown_type'" }
  ]
}
```

#### Batch too large (`400 Bad Request`)

> 100 items → server rejects the whole request without publishing anything.

```json
{ "detail": { "field": "batch", "reason": "batch of 250 exceeds max of 100" } }
```

---

## Reporting API

> Reads only pre-computed aggregates and bounded joins. Independent of raw event volume.

### `GET /health`

```bash
curl -s http://localhost:8081/health
```

```json
{ "status": "ok", "component": "reporting-api" }
```

---

### `GET /stores/{store_id}/report?from=YYYY-MM-DD&to=YYYY-MM-DD`

Daily funnel for a store across a date range. Reads from the `daily_store_stats` table populated by the aggregation worker (default tick: every 60s).

```bash
curl -s 'http://localhost:8081/stores/store_123/report?from=2024-01-15&to=2024-01-15' | jq
```

Response (`200 OK`):

```json
{
  "store_id": "store_123",
  "from": "2024-01-15",
  "to": "2024-01-15",
  "days": [
    {
      "date": "2024-01-15",
      "unique_users": 1,
      "sessions": 1,
      "page_views": 1,
      "add_to_carts": 1,
      "checkouts_started": 1,
      "checkouts_completed": 1
    }
  ]
}
```

Days with zero events do not appear in the array. Range is inclusive on both ends. Maximum range: 366 days.

#### Invalid range (`400 Bad Request`)

```bash
curl -s 'http://localhost:8081/stores/store_123/report?from=2024-02-01&to=2024-01-01'
```

```json
{ "detail": "`from` must be <= `to`" }
```

---

### `GET /conversions/{checkout_id}/journey`

Full session history of the user who completed a given checkout, ordered chronologically. Use `event_object_id` from the `checkout_success` event as the path parameter.

```bash
curl -s http://localhost:8081/conversions/checkout_123/journey | jq
```

Response (`200 OK`):

```json
{
  "checkout_id": "checkout_123",
  "store_id": "store_123",
  "conversion_date": "2024-01-15T10:25:30+00:00",
  "sessions": [
    {
      "session_id": "sess_111",
      "first_seen": "2024-01-15T08:00:00+00:00",
      "last_seen":  "2024-01-15T08:15:00+00:00",
      "events": [
        { "type": "page_view", "object_id": "/products" },
        { "type": "page_view", "object_id": "/products/electronics" }
      ]
    },
    {
      "session_id": "sess_222",
      "first_seen": "2024-01-15T09:00:00+00:00",
      "last_seen":  "2024-01-15T09:45:00+00:00",
      "events": [
        { "type": "page_view",   "object_id": "/products/electronics" },
        { "type": "add_to_cart", "object_id": "prod_456" }
      ]
    },
    {
      "session_id": "sess_456",
      "first_seen": "2024-01-15T10:23:45+00:00",
      "last_seen":  "2024-01-15T10:25:30+00:00",
      "events": [
        { "type": "page_view",         "object_id": "/products" },
        { "type": "add_to_cart",       "object_id": "prod_789" },
        { "type": "checkout_start",    "object_id": "checkout_123" },
        { "type": "checkout_success",  "object_id": "checkout_123" }
      ]
    }
  ]
}
```

Sessions appear in `first_seen` order, events within a session in `occurred_at` order.

#### Unknown checkout (`404 Not Found`)

```bash
curl -s http://localhost:8081/conversions/does_not_exist/journey
```

```json
{ "detail": "checkout_id not found" }
```

---

## End-to-end smoke test

A complete sequence you can paste into a terminal to exercise the whole pipeline. Times are deliberately spaced so each worker has a chance to catch up.

```bash
# 1. Health checks
curl -s http://localhost:8080/health
curl -s http://localhost:8081/health

# 2. Ingest a converting user journey across three sessions on the same IP.
#    The identity worker will collapse the three sessions into one user.
curl -s -X POST http://localhost:8080/events/batch \
  -H 'Content-Type: application/json' \
  -d '[
    {"store_id":"store_demo","event_type":"page_view",       "session_id":"sess_111","timestamp":"2024-01-15T08:00:00Z","user_ip":"203.0.113.7","event_object_id":"/products"},
    {"store_id":"store_demo","event_type":"page_view",       "session_id":"sess_111","timestamp":"2024-01-15T08:15:00Z","user_ip":"203.0.113.7","event_object_id":"/products/electronics"},
    {"store_id":"store_demo","event_type":"page_view",       "session_id":"sess_222","timestamp":"2024-01-15T09:00:00Z","user_ip":"203.0.113.7","event_object_id":"/products/electronics"},
    {"store_id":"store_demo","event_type":"add_to_cart",     "session_id":"sess_222","timestamp":"2024-01-15T09:30:00Z","user_ip":"203.0.113.7","event_object_id":"prod_456"},
    {"store_id":"store_demo","event_type":"page_view",       "session_id":"sess_333","timestamp":"2024-01-15T10:00:00Z","user_ip":"203.0.113.7","event_object_id":"/cart"},
    {"store_id":"store_demo","event_type":"checkout_start",  "session_id":"sess_333","timestamp":"2024-01-15T10:15:00Z","user_ip":"203.0.113.7","event_object_id":"checkout_demo"},
    {"store_id":"store_demo","event_type":"checkout_success","session_id":"sess_333","timestamp":"2024-01-15T10:30:00Z","user_ip":"203.0.113.7","event_object_id":"checkout_demo"}
  ]'

# 3. Wait for consumer + identity worker (~10s) and aggregation worker (~60s).
sleep 75

# 4. Funnel for the demo day.
curl -s 'http://localhost:8081/stores/store_demo/report?from=2024-01-15&to=2024-01-15' | jq

# 5. Full journey for the conversion.
curl -s http://localhost:8081/conversions/checkout_demo/journey | jq
```

Expected after step 4 (funnel):

```json
{
  "days": [{
    "date": "2024-01-15",
    "unique_users": 1,
    "sessions": 3,
    "page_views": 4,
    "add_to_carts": 1,
    "checkouts_started": 1,
    "checkouts_completed": 1
  }]
}
```

Expected after step 5 (journey): three sessions in order — `sess_111` → `sess_222` → `sess_333` — with all events listed under each.

---

## Load testing

```bash
python load_test_example.py http://localhost:8080 --duration 300 --target-rps 20
```

The script generates random valid events of every type with realistic spikes (5–50/s). Use it to stress the ingestion path and verify the consumer drains without backlog.

---

## Useful peeks

| What | Where |
|---|---|
| RabbitMQ management UI | `http://localhost:15672` (guest / guest) |
| Postgres (psql) | `psql postgresql://analytics:analytics@localhost:5432/analytics` |
| Dead-lettered messages | RabbitMQ UI → Queues → `events.dlq` |
| Container logs | `docker compose logs -f ingestion-api` (or any service name) |
