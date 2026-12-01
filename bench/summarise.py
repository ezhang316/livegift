"""Turn bench/results/raw/*.json into the markdown table in bench/results/README.md."""

import json
from pathlib import Path

RAW = Path("bench/results/raw")
OUT = Path("bench/results/README.md")

SCENARIOS = [
    ("sync-hot-creator", "1 creator", "sync: credit creator in request"),
    ("async-hot-creator", "1 creator", "async: outbox + worker"),
    ("sync-100-creators", "100 creators", "sync: credit creator in request"),
    ("async-100-creators", "100 creators", "async: outbox + worker"),
]


def load(label):
    path = RAW / f"{label}.json"
    return json.loads(path.read_text()) if path.exists() else None


def hot_row_table():
    rows = [
        "| Concurrent txns | Design | Throughput (tx/s) | p50 | p95 | p99 |",
        "|---:|---|---:|---:|---:|---:|",
    ]
    names = {
        "sync": "sync: credit 1 creator row in txn",
        "sharded": "sync, 16 sharded rows",
        "async": "async: outbox only",
    }
    for c in (8, 32, 64, 128):
        for mode in ("sync", "sharded", "async"):
            r = load(f"hot-row-{mode}-c{c}")
            if r:
                rows.append(
                    f"| {c} | {names[mode]} | {r['tps']:,.0f} | {r['p50_ms']} ms "
                    f"| {r['p95_ms']} ms | {r['p99_ms']} ms |"
                )
    return "\n".join(rows) if len(rows) > 2 else ""


def main():
    rows = [
        "| Scenario | Design | Throughput (gifts/s) | p50 | p95 | p99 | Errors |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for label, scenario, design in SCENARIOS:
        r = load(label)
        if not r:
            continue
        errors = r["requests"] - r["successful"]
        rows.append(
            f"| {scenario} | {design} | {r['throughput_rps']:,.0f} | {r['p50_ms']} ms "
            f"| {r['p95_ms']} ms | {r['p99_ms']} ms | {errors} |"
        )

    drains = [load(f"{label}-drain") for label, *_ in SCENARIOS if label.startswith("async")]
    drain_rows = [
        f"| {d['label']} | {d['backlog']:,} | {d['seconds']} s | {d['events_per_second']:,.0f} |"
        for d in drains
        if d
    ]

    text = "\n".join(rows)
    hot = hot_row_table()
    if hot:
        text = "Database level, one hot creator:\n\n" + hot + "\n\nEnd to end over HTTP:\n\n" + text
    if drain_rows:
        text += (
            "\n\nWorker backlog drain (relay + batched consumer, local bus):\n\n"
            "| Run | Events | Time | Events/s |\n|---|---:|---:|---:|\n" + "\n".join(drain_rows)
        )
    OUT.write_text(text + "\n")
    print(text)


if __name__ == "__main__":
    main()
