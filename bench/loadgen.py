"""Closed-loop load generator for POST /api/streams/{id}/gifts/.

Each of --concurrency workers sends a gift, waits for the response, then sends
the next, for --duration seconds. Work is split across --procs processes so the
generator itself isn't the bottleneck.

    uv run python bench/loadgen.py --concurrency 64 --duration 30 --label async-hot
"""

import argparse
import asyncio
import json
import multiprocessing as mp
import statistics
import time
import uuid
from collections import Counter
from pathlib import Path

import httpx


async def worker(client, url_for, token, deadline, latencies, statuses):
    headers = {"Authorization": f"Token {token}"}
    body = {"gift": "rose", "quantity": 1}
    while time.perf_counter() < deadline:
        headers["Idempotency-Key"] = uuid.uuid4().hex
        start = time.perf_counter()
        try:
            res = await client.post(url_for(), json=body, headers=headers)
            statuses[res.status_code] += 1
        except httpx.HTTPError as exc:
            statuses[type(exc).__name__] += 1
            continue
        latencies.append(time.perf_counter() - start)


async def run_proc(args, tokens, stream_ids, proc_index):
    latencies, statuses = [], Counter()
    deadline = time.perf_counter() + args.duration
    counter = iter(range(10**12))

    def url_for():
        stream = stream_ids[next(counter) % len(stream_ids)]
        return f"{args.base_url}/api/streams/{stream}/gifts/"

    limits = httpx.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency)
    async with httpx.AsyncClient(limits=limits, timeout=30) as client:
        await asyncio.gather(
            *[
                worker(
                    client,
                    url_for,
                    tokens[(proc_index * args.concurrency + i) % len(tokens)],
                    deadline,
                    latencies,
                    statuses,
                )
                for i in range(args.concurrency)
            ]
        )
    return latencies, dict(statuses)


def proc_main(args, tokens, stream_ids, proc_index, queue):
    queue.put(asyncio.run(run_proc(args, tokens, stream_ids, proc_index)))


def pct(sorted_values, p):
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * p))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--fixtures", default="bench/fixtures.json")
    parser.add_argument("--concurrency", type=int, default=64, help="total in-flight requests")
    parser.add_argument("--procs", type=int, default=4)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--label", default="run")
    parser.add_argument("--out-dir", default="bench/results/raw")
    args = parser.parse_args()

    fixtures = json.loads(Path(args.fixtures).read_text())
    per_proc = argparse.Namespace(**{**vars(args), "concurrency": args.concurrency // args.procs})

    queue = mp.Queue()
    procs = [
        mp.Process(target=proc_main, args=(per_proc, fixtures["tokens"], fixtures["stream_ids"], i, queue))
        for i in range(args.procs)
    ]
    for p in procs:
        p.start()
    results = [queue.get() for _ in procs]
    for p in procs:
        p.join()

    latencies = sorted(lat for lats, _ in results for lat in lats)
    statuses = Counter()
    for _, s in results:
        statuses.update(s)
    ok = statuses.get(201, 0)

    summary = {
        "label": args.label,
        "concurrency": args.concurrency,
        "duration_s": args.duration,
        "requests": len(latencies),
        "successful": ok,
        "throughput_rps": round(ok / args.duration, 1),
        "p50_ms": round(pct(latencies, 0.50) * 1000, 1),
        "p95_ms": round(pct(latencies, 0.95) * 1000, 1),
        "p99_ms": round(pct(latencies, 0.99) * 1000, 1),
        "max_ms": round(latencies[-1] * 1000, 1),
        "mean_ms": round(statistics.fmean(latencies) * 1000, 1),
        "statuses": {str(k): v for k, v in statuses.items()},
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{args.label}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
