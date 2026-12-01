# Design: live-stream gifting

## Problem

Viewers buy coins and spend them on virtual gifts during a creator's live
stream. The creator earns a share of every gift. A top-gifters leaderboard
updates live on screen.

The hard part is a popular stream: thousands of viewers gifting **the same
creator** at once, during a traffic spike, with mobile clients that retry on
flaky networks. Money must never be created, lost or double-charged.

## Requirements

**Must**
- A gift either fully happens (sender debited, gift recorded, creator credited)
  or not at all. No negative balances.
- A retried request never charges twice.
- Sending a gift stays fast when one creator is receiving most of the traffic.
- Every coin can be accounted for (an audit trail plus automated reconciliation).

**Can be eventually consistent**
- Creator earnings and the leaderboard may lag the gift by milliseconds to
  seconds. The sender's balance may not.

**Out of scope**
- Payments (top-up stands in for a payment provider's webhook), creator
  payouts to a bank, fraud detection, multi-currency.

## Data model

| Table | Purpose |
|---|---|
| `wallets_wallet` | One row per user. `balance BIGINT CHECK (balance >= 0)` |
| `wallets_transaction` | Append-only ledger: signed `amount`, `balance_after`, `reference` |
| `gifting_gift` | Catalog: code, price in coins |
| `gifting_stream` | A creator's live session |
| `gifting_giftevent` | Immutable record of each gift (UUID primary key) |
| `gifting_creatorearnings` | Creator balance split across `(creator, shard)` rows |
| `core_outboxevent` | Events written in the same transaction as the change they describe |
| `gifting_processedevent` | Event IDs the consumer has already applied |
| `core_idempotencykey` | `(user, key)` unique, plus the stored response |

Amounts are integer coins. Earnings are stored in *units* (`coins × share
basis points`, so 10,000 units = 1 coin). That makes the 50% split exact with
no rounding, even for a 1-coin gift.

## Send-gift flow

```
POST /api/streams/{id}/gifts/   Idempotency-Key: 7f3c...

BEGIN
  INSERT idempotency_key (user, key, hash)          -- duplicate waits here, then replays
  SELECT ... FROM wallet WHERE user = sender FOR UPDATE
  -- balance check; 409 insufficient_funds rolls everything back
  INSERT gift_event
  UPDATE wallet SET balance = balance - cost
  INSERT ledger entry (-cost, balance_after, reference = gift_event.id)
  INSERT outbox_event ('gift.sent', payload)
  UPDATE idempotency_key SET response = ...
COMMIT  -> 201 { balance, gift_event_id }

later, worker:
  relay:    SELECT outbox ... FOR UPDATE SKIP LOCKED LIMIT 500 -> publish -> mark published
  consumer: BEGIN
              INSERT processed_event ... ON CONFLICT DO NOTHING RETURNING id  -- dedupe
              INSERT earnings (creator, shard) ... ON CONFLICT DO UPDATE units = units + n
            COMMIT; commit Kafka offsets; ZINCRBY leaderboard
```

## Key decisions

### 1. Pessimistic row lock on the sender's wallet

`SELECT ... FOR UPDATE` serialises concurrent spends **from one wallet**. One
user is rarely gifting from two devices at once, so this lock is almost never
contended in practice.

*Alternatives*
- **Conditional update**: `UPDATE wallet SET balance = balance - n WHERE id = ? AND balance >= n`.
  It's one round trip shorter. I'd switch to it if profiling showed the lock
  mattered, but it needs `RETURNING` to get `balance_after` for the ledger.
- **Optimistic locking** with a version column and retry. Worse here: retries
  under contention waste work, and the ledger insert would have to be redone.

`test_naive_read_modify_write_loses_updates` shows the bug the lock prevents:
10 concurrent debits with no lock produce **one** charge.

### 2. Don't touch the creator's row on the request path

If the request transaction also credited the creator, every gift to a popular
creator would wait on one row lock until COMMIT. Throughput would be capped at
`1 / lock-hold-time` however many servers you add, and that's exactly the moment
(a big stream) when traffic peaks. The benchmark shows this:
[bench/results](../bench/results/README.md).

Instead the request writes an **outbox** row in the same transaction. That's
the transactional outbox pattern. It avoids the *dual-write problem*: if we
wrote to Postgres and then published to Kafka separately, a crash in between
would lose the event, and publishing first could announce a gift that then
rolled back.

*Cost*: creator earnings are eventually consistent (lag is normally under a
second), and there's a worker to operate. The sender's balance, the thing a
user would notice being wrong, stays strongly consistent.

### 3. Sharded, batched creator earnings

Even off the request path, one consumer doing one `UPDATE` per gift on one
row would cap throughput. So:
- **Batching**: the consumer takes up to 500 events, sums them per
  `(creator, shard)`, and writes one upsert per key. 500 gifts to one creator
  become 1 row write.
- **Sharding**: each creator's balance is spread across N rows. With Kafka,
  shard = partition mod N. Each partition is owned by exactly one consumer in
  the group, so two consumers never write the same row. The balance is
  `SUM(units)` over the shards.
- **Lock ordering**: upserts are sorted by `(creator, shard)`, so two
  transactions can't deadlock by locking the same rows in opposite orders.

Kafka messages are keyed by **event ID**, not creator ID. Crediting is
addition, which is commutative, so per-creator ordering doesn't matter. Keying
by creator would put a mega-creator's whole stream on one partition, and so on
one consumer: a hot partition.

### 4. At-least-once delivery + idempotent consumer

The relay marks events published only after Kafka acknowledges them. A crash in
between re-sends them. The consumer commits offsets only after its DB
transaction commits. A crash in between re-delivers them. Both failures create
duplicates, never losses. The consumer dedupes by inserting event IDs into
`processed_event` **in the same transaction** as the credit, so a duplicate is
skipped and the credit happens effectively once.

`ProcessedEvent` grows forever as written. In production I'd partition it by
day and drop partitions older than Kafka's retention, since redelivery can't
reach further back than that.

### 5. Idempotency keys stored in the same transaction

The key row is inserted at the start of the request's transaction. A
concurrent duplicate blocks on the unique index until the first commits, then
replays the stored response (`test_concurrent_duplicates_charge_exactly_once`:
20 simultaneous identical requests → 1 charge, 20 identical `201`s). Reusing a
key with a different body returns `422`. A **failed** request (e.g. insufficient
funds) rolls back and leaves no key, so the client can fix the problem and
retry with the same key. Keys are scoped per user.

*Production gap*: keys need a TTL (e.g. 24 h) and a cleanup job. The
`created_at` index is there for that.

### 6. Redis leaderboard as a rebuildable view

A sorted set per stream: `ZINCRBY` is O(log N), top-10 is O(log N + 10).
Postgres stays the source of truth. Redis is updated in `on_commit`, so it
never shows a gift that rolled back. If the worker dies between the DB commit
and the Redis write, the board undercounts until `rebuild_leaderboard`
recomputes it from `gift_event` (built in a temp key, then `RENAME`d so
readers never see a half-built board).

### 7. What's cached, and what isn't

- **Gift catalog**: cached in Redis (5 min). Read on every gift, changes rarely.
- **Balances**: never cached. A stale balance is a correctness bug, and the
  primary-key lookup is already fast.

## Failure modes

| Failure | Effect | Recovery |
|---|---|---|
| Client times out and retries | Same key → stored response replayed | Automatic |
| API crashes mid-transaction | Postgres rolls back: no debit, no event | Client retries |
| Relay crashes after publish, before marking | Events re-published | Consumer dedupes |
| Consumer crashes before offset commit | Batch re-delivered | Consumer dedupes |
| Kafka down | Outbox grows; gifts still succeed | Relay drains when back |
| Redis down | Leaderboard and cache unavailable; gifting still works* | `rebuild_leaderboard` |
| Bug writes a balance without a ledger row | `reconcile` fails | Alert; investigate |

\* The rate limiter also uses Redis. In production I'd make it fail open with
an alert, rather than fail closed and block all gifting.

## Scaling limits and next steps

- **Postgres write capacity** is the ceiling. Each gift is about 6 writes in one
  transaction. Next steps: shard wallets by user ID across database instances
  (a gift touches only the sender's wallet, so this partitions cleanly), and
  use a connection pooler (PgBouncer) in front.
- **The idempotency key table** is an extra write per request. It could move
  to Redis with `SET NX` and a TTL, trading some durability.
- **Leaderboard reads** for a mega-stream: cache the top-N response for
  ~500 ms. Nobody notices, and Redis load drops by orders of magnitude.
- **Python/Django overhead**: a gift takes about 14 ms end to end at
  concurrency 1, and on a 2-vCPU box the HTTP path is CPU-bound. More instances scale this linearly,
  because the request path shares no hot rows. That was the point of decision 2.
