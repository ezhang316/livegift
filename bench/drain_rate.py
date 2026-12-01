"""Measure how fast the outbox relay + consumer applies a backlog of gift events.

    CREATOR_CREDIT_MODE=async uv run python bench/drain_rate.py --label async-drain
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from core.events import LocalBus, drain  # noqa: E402
from core.models import OutboxEvent  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", default="drain")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--out-dir", default="bench/results/raw")
    args = parser.parse_args()

    backlog = OutboxEvent.objects.filter(published_at__isnull=True).count()
    start = time.perf_counter()
    applied = drain(LocalBus(), batch_size=args.batch_size)
    elapsed = time.perf_counter() - start

    summary = {
        "label": args.label,
        "backlog": backlog,
        "applied": applied,
        "seconds": round(elapsed, 2),
        "events_per_second": round(applied / elapsed, 1) if elapsed else None,
        "batch_size": args.batch_size,
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{args.label}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
