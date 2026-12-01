"""Database-level benchmark of the hot-creator problem.

Runs the exact SQL of the send-gift transaction from many concurrent
connections, with no HTTP or Django overhead, to isolate lock contention:

  sync  : debit sender + credit ONE creator earnings row in the same transaction
          (every transaction queues on that row's lock until COMMIT)
  sharded: debit sender + credit one of 16 shard rows for that creator
          (still synchronous, but writers spread across 16 locks)
  async : debit sender + insert an outbox row
          (transactions touch only their own sender's row, so they run in parallel)

    uv run python bench/hot_row.py --mode sync  --concurrency 64 --duration 15
    uv run python bench/hot_row.py --mode async --concurrency 64 --duration 15
    uv run python bench/hot_row.py --mode sharded --concurrency 64 --duration 15

Requires `manage.py seed_bench` to have been run (uses its viewers and stream).
"""

import argparse
import asyncio
import json
import os
import time
import uuid
from pathlib import Path

import psycopg

SQL_LOCK = "SELECT id, balance FROM wallets_wallet WHERE user_id = %s FOR UPDATE"
SQL_EVENT = """INSERT INTO gifting_giftevent (id, sender_id, creator_id, stream_id, gift_id, quantity, coins,
               created_at) VALUES (%s, %s, %s, %s, %s, 1, 1, now())"""
SQL_DEBIT = "UPDATE wallets_wallet SET balance = balance - 1, updated_at = now() WHERE id = %s"
SQL_LEDGER = """INSERT INTO wallets_transaction
                (wallet_id, kind, amount, balance_after, reference, created_at)
                VALUES (%s, 'GIFT_SENT', -1, %s, %s, now())"""
SQL_CREDIT = """INSERT INTO gifting_creatorearnings (creator_id, shard, units, updated_at)
                VALUES (%s, %s, %s, now())
                ON CONFLICT (creator_id, shard) DO UPDATE
                SET units = gifting_creatorearnings.units + EXCLUDED.units, updated_at = now()"""
SQL_OUTBOX = """INSERT INTO core_outboxevent (id, topic, payload, created_at)
                VALUES (%s, 'gift.sent', %s, now())"""


async def worker(dsn, mode, senders, creator_id, stream_id, gift_id, deadline, latencies, units):
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        i = 0
        while time.perf_counter() < deadline:
            sender = senders[i % len(senders)]
            i += 1
            event_id = uuid.uuid4()
            start = time.perf_counter()
            async with conn.transaction(), conn.cursor() as cur:
                await cur.execute(SQL_LOCK, (sender,))
                wallet_id, balance = await cur.fetchone()
                await cur.execute(SQL_EVENT, (event_id, sender, creator_id, stream_id, gift_id))
                await cur.execute(SQL_DEBIT, (wallet_id,))
                await cur.execute(SQL_LEDGER, (wallet_id, balance - 1, event_id))
                if mode == "sync":
                    await cur.execute(SQL_CREDIT, (creator_id, 0, units))
                elif mode == "sharded":
                    await cur.execute(SQL_CREDIT, (creator_id, event_id.int % 16, units))
                else:
                    payload = json.dumps({"event_id": str(event_id), "creator_id": creator_id, "coins": 1})
                    await cur.execute(SQL_OUTBOX, (event_id, payload))
            latencies.append(time.perf_counter() - start)


async def main_async(args):
    dsn = os.environ.get("DATABASE_URL", "postgres://postgres:postgres@127.0.0.1:5432/livegift")
    async with await psycopg.AsyncConnection.connect(dsn) as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT s.id, s.creator_id FROM gifting_stream s ORDER BY s.id LIMIT 1"
        )
        stream_id, creator_id = await cur.fetchone()
        await cur.execute("SELECT id FROM gifting_gift WHERE code = 'rose'")
        (gift_id,) = await cur.fetchone()
        await cur.execute("SELECT id FROM auth_user WHERE username LIKE 'bench-viewer-%%' ORDER BY id")
        viewers = [row[0] for row in await cur.fetchall()]

    # Give each connection its own disjoint set of senders: sender rows never
    # contend, so any queueing measured is on the creator row.
    per_conn = [viewers[i :: args.concurrency] for i in range(args.concurrency)]
    latencies = []
    deadline = time.perf_counter() + args.duration
    await asyncio.gather(
        *[
            worker(dsn, args.mode, senders, creator_id, stream_id, gift_id, deadline, latencies, 5000)
            for senders in per_conn
        ]
    )
    latencies.sort()

    def pct(p):
        return round(latencies[min(len(latencies) - 1, int(len(latencies) * p))] * 1000, 2)

    summary = {
        "label": f"hot-row-{args.mode}-c{args.concurrency}",
        "mode": args.mode,
        "concurrency": args.concurrency,
        "duration_s": args.duration,
        "transactions": len(latencies),
        "tps": round(len(latencies) / args.duration, 1),
        "p50_ms": pct(0.50),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{summary['label']}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sync", "sharded", "async"], required=True)
    parser.add_argument("--concurrency", type=int, default=64)
    parser.add_argument("--duration", type=float, default=15)
    parser.add_argument("--out-dir", default="bench/results/raw")
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
