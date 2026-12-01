# livegift

[![CI](https://github.com/ezhang316/livegift/actions/workflows/ci.yml/badge.svg)](https://github.com/ezhang316/livegift/actions/workflows/ci.yml)

A backend for **live-stream gifting**: viewers top up a coin wallet and send
virtual gifts to creators mid-stream, creators earn a share, and a top-gifters
leaderboard updates live.

It's built around the problems a real gifting system faces: concurrent spends
from one wallet, retried requests that must not double-charge, and thousands of
viewers gifting **the same creator** at once.

**Stack:** Python 3.12 · Django 5.2 + Django REST Framework · PostgreSQL 16 ·
Redis 7 · Kafka 3.9 · Docker Compose · GitHub Actions · uv

---

## Highlights

- **No overspending under concurrency.** The sender's wallet row is locked
  (`SELECT … FOR UPDATE`), and Postgres `CHECK` constraints back up the app
  logic. Tested with 50 real threads racing on one wallet.
- **Idempotency keys** on every money-moving `POST`. 20 simultaneous identical
  requests → one charge, 20 identical responses.
- **Hot-creator bottleneck removed.** The request path never touches the
  creator's row: a **transactional outbox** feeds a worker that credits
  **sharded, batched** earnings. At 64 concurrent transactions on one creator
  this gives **2.1× the throughput and 6.6× lower p99** than
  crediting inside the request, and 3.1× / 7.9× at 128 ([benchmarks](#benchmarks)).
- **At-least-once Kafka delivery with an idempotent consumer**, so events are
  applied effectively once. Offsets are committed only after the DB commit.
- **Redis sorted-set leaderboard**, treated as a rebuildable view of Postgres.
- **Reconciliation job** proves balances, ledger, gifts and earnings agree, and
  exits non-zero on any drift.
- **Operability**: request IDs, Prometheus latency histograms by route,
  `/healthz`, rate limiting, graceful worker shutdown, Docker Compose stack.
- **48 tests**, including multi-threaded concurrency tests on real Postgres and
  a Kafka round trip against a real broker in CI.

The reasoning behind each choice, the alternatives and the failure modes are
in the **[design doc](docs/design.md)**.

## Architecture

```mermaid
flowchart LR
    C[Mobile app] -->|"POST /gifts<br/>Idempotency-Key"| API[Django API<br/>gunicorn]
    API -->|"one transaction:<br/>lock sender wallet, debit,<br/>ledger, gift event, outbox"| PG[(PostgreSQL)]
    API -.->|gift catalog cache,<br/>rate limits| R[(Redis)]
    RELAY[Outbox relay] -->|"FOR UPDATE SKIP LOCKED"| PG
    RELAY -->|gift.sent| K[[Kafka<br/>12 partitions]]
    K --> CONS[Consumers<br/>group: earnings-credit]
    CONS -->|"dedupe + batched upsert<br/>into sharded earnings"| PG
    CONS -->|ZINCRBY| R
    API -->|leaderboard ZREVRANGE| R
```

**Request path** (synchronous, strongly consistent): authenticate → claim the
idempotency key → lock the sender's wallet → check the balance → write the gift
event, ledger entry and outbox event → commit.

**Async path** (eventually consistent, typically under a second): relay → Kafka
→ consumer dedupes by event ID → one upsert per `(creator, shard)` per batch →
commit → update the Redis leaderboard → commit Kafka offsets.

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/api/auth/register/` | `{username, password}` → token; creates a wallet |
| `POST` | `/api/auth/token/` | Log in → token |
| `GET` | `/api/wallet/` | Balance. Never cached |
| `GET` | `/api/wallet/transactions/` | Ledger, cursor-paginated |
| `POST` | `/api/wallet/top-up/` | `{amount}`, **Idempotency-Key** required, rate limited |
| `GET` | `/api/gifts/` | Gift catalog |
| `GET`/`POST` | `/api/streams/` | List live streams / go live |
| `POST` | `/api/streams/{id}/end/` | Creator only |
| `POST` | `/api/streams/{id}/gifts/` | `{gift, quantity}`, **Idempotency-Key** required, rate limited |
| `GET` | `/api/streams/{id}/leaderboard/` | Top gifters from Redis |
| `GET` | `/api/creator/earnings/` | Sum over earnings shards |
| `GET` | `/healthz`, `/metrics` | Health check, Prometheus |

Errors have one shape, carrying the request ID for tracing:

```json
{"error": {"code": "insufficient_funds", "detail": "Not enough coins for this gift.", "request_id": "c2c1455009fc42a5"}}
```

```bash
TOKEN=$(curl -s localhost:8000/api/auth/register/ -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"a-strong-pass-9"}' | jq -r .token)

curl -s localhost:8000/api/wallet/top-up/ -H "Authorization: Token $TOKEN" \
  -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' -d '{"amount": 500}'

curl -s localhost:8000/api/streams/1/gifts/ -H "Authorization: Token $TOKEN" \
  -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' -d '{"gift":"doughnut","quantity":3}'
# {"gift_event_id":"a9366e48-…","gift":"doughnut","quantity":3,"coins":90,"balance":410}
```

## Design decisions (summary)

| Problem | Decision | Trade-off |
|---|---|---|
| Two requests spend from one wallet at once | `SELECT … FOR UPDATE` on the sender's row + `CHECK (balance >= 0)` | Serialises one user's own requests, which is rarely contended |
| Client retries / double taps | Idempotency key inserted **in the same transaction**; replay the stored response | One extra write per request; keys need a TTL |
| Thousands gifting one creator | Request writes an **outbox** row, never the creator's row | Creator earnings are eventually consistent |
| Hot row even in the worker | **Sharded** earnings rows + **batched** upserts, partition → shard | Balance read is `SUM` over N rows |
| DB write + Kafka publish can't be atomic | Transactional outbox relay | A worker to operate |
| Kafka redelivers | `processed_event` dedupe in the credit's transaction | Table needs time-based cleanup |
| Leaderboard reads at scale | Redis sorted set, rebuildable from Postgres | Can briefly undercount after a crash |
| Deep ledger pages | Cursor (keyset) pagination | No "jump to page N" |
| Money maths | Integer coins; earnings in coin × basis points | Display needs a division |

Full reasoning, alternatives considered and failure modes: **[docs/design.md](docs/design.md)**.

## Benchmarks

All numbers come from one **2 vCPU / 7 GB** cloud VM running Postgres 16,
Redis, the app and the load generator together, so absolute numbers are
small. What matters is the *comparison* between designs on the same box.
Reproduce with `bench/run_benchmarks.sh`. Raw JSON: [`bench/results/raw`](bench/results/raw).

### 1. The hot-creator bottleneck (database level)

[`bench/hot_row.py`](bench/hot_row.py) runs the send-gift transaction's SQL
from N concurrent connections, with every gift going to **one creator**. It
compares three designs:

| Concurrent txns | Credit creator in the request (1 row) | Sharded rows (16) in the request | **Outbox, credit async** |
|---:|---|---|---|
| 8   | 1,262 tx/s · p99 25 ms   | 1,817 tx/s · p99 10 ms  | **1,697 tx/s · p99 11 ms** |
| 32  | 748 tx/s · p99 239 ms    | 1,204 tx/s · p99 51 ms  | **1,236 tx/s · p99 47 ms** |
| 64  | 528 tx/s · p99 658 ms    | 1,254 tx/s · p99 103 ms | **1,120 tx/s · p99 100 ms** |
| 128 | 374 tx/s · p99 **1,671 ms** | 1,031 tx/s · p99 424 ms | **1,148 tx/s · p99 212 ms** |

- **Crediting one row inside the request gets *slower* as load rises.** Every
  transaction queues on the creator row's lock until COMMIT, so adding clients
  adds only waiting: throughput falls 3.4× from 8 to 128 connections, and p99
  hits 1.7 s.
- **Moving the credit off the request path** removes the shared lock.
  Throughput stays flat around 1.1–1.2k tx/s (the 2 vCPUs are the limit), and
  at 128 connections it's **3.1× the throughput with 7.9× lower p99**.
- **Sharding alone recovers most of the throughput.** The async design still
  wins on tail latency under heavy load (p99 212 ms vs 424 ms), and it keeps
  the request path independent of how creators' balances are stored.

### 2. End to end over HTTP

32 concurrent clients, 4 gunicorn workers, 20 s per run, zero errors, and
`reconcile` passed after every run.

| Scenario | Design | Gifts/s | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|
| 1 hot creator | credit in request | 160 | 199 ms | 233 ms | 252 ms |
| 1 hot creator | outbox + worker | 158 | 203 ms | 239 ms | 269 ms |
| 100 creators | credit in request | 152 | 205 ms | 268 ms | 300 ms |
| 100 creators | outbox + worker | 164 | 195 ms | 237 ms | 264 ms |

**Here the two designs are the same, and that's expected.** On 2 vCPUs the
Django request path (about 14 ms per gift at concurrency 1) saturates the CPU
at ~160 gifts/s. With 4 workers there are at most 4 transactions in flight,
far below the concurrency where the hot row starts to bite in benchmark 1. In production you'd scale the app tier horizontally until the
database is the limit. At that point the single-row design is capped by one
lock, however many app servers you add, and the outbox design isn't. That's
why benchmark 1 isolates the database.

### 3. Worker throughput

The relay plus batched consumer cleared each run's backlog at **13–16k events/s**
(3,586 events in 0.23 s). That's 80–100× the API's write rate on the same
box, so creator earnings lag gifts by milliseconds. Batching is what makes this
possible: 500 gifts to one creator become one upsert.

## Running it

### With Docker (everything)

```bash
docker compose up --build        # API on :8000, plus relay, 2 consumers, Postgres, Redis, Kafka
docker compose exec api python manage.py seed_demo      # gift catalog, a creator, a funded viewer
```

### Locally (for development)

Requires [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d postgres redis      # or your own Postgres 16 + Redis 7
uv sync
uv run python manage.py migrate
uv run python manage.py seed_demo
uv run python manage.py runserver
uv run python manage.py run_outbox_relay  # in a second terminal (EVENT_BUS=local by default)
```

Configuration is all environment variables; see [`.env.example`](.env.example).

### Tests and checks

```bash
uv run pytest                                  # 47 tests; Kafka test skipped without a broker
KAFKA_TEST=1 KAFKA_BOOTSTRAP_SERVERS=localhost:9094 uv run pytest   # with `docker compose up -d kafka`
uv run ruff check . && uv run ruff format --check .
uv run python manage.py reconcile              # balances, ledger, gifts, earnings all agree?
```

### Operational commands

| Command | Purpose |
|---|---|
| `run_outbox_relay [--bus kafka]` | Publish outbox events. Safe to run several (SKIP LOCKED) |
| `consume_gift_events` | Kafka consumer: credit earnings, update the leaderboard |
| `reconcile` | Exit 1 if any money doesn't add up |
| `rebuild_leaderboard [stream_id…]` | Recompute Redis boards from Postgres |
| `seed_demo` / `seed_bench` | Demo data / load-test data |

## Project layout

```
config/     settings (12-factor, env-driven), URLs
core/       platform: idempotency keys, outbox + event bus, middleware, metrics, errors
wallets/    wallet + append-only ledger, top-up
gifting/    gifts, streams, send-gift service, consumer, leaderboard, reconciliation
bench/      load generator, hot-row benchmark, results
docs/       design doc
```
