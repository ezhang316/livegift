"""Prometheus metrics.

Under gunicorn each worker is a separate process with its own memory, so
counters must be aggregated across processes. If PROMETHEUS_MULTIPROC_DIR is
set, prometheus_client writes per-process files there and /metrics merges them.
"""

import os

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
    multiprocess,
)

# Buckets chosen around the latency we care about for an interactive API.
LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)

HTTP_REQUEST_DURATION = Histogram(
    "livegift_http_request_duration_seconds",
    "HTTP request latency",
    ["method", "route", "status"],
    buckets=LATENCY_BUCKETS,
)

GIFTS_SENT = Counter("livegift_gifts_sent_total", "Gifts sent", ["gift"])
GIFT_COINS = Counter("livegift_gift_coins_total", "Coins spent on gifts")

OUTBOX_PUBLISHED = Counter("livegift_outbox_published_total", "Outbox events published")
EVENTS_PROCESSED = Counter(
    "livegift_events_processed_total", "Gift events applied by the consumer", ["result"]
)


def render():
    """Return (body, content_type) for the /metrics endpoint."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        return generate_latest(registry), CONTENT_TYPE_LATEST
    return generate_latest(), CONTENT_TYPE_LATEST
