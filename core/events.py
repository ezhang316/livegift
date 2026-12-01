"""Outbox relay and event bus.

Delivery guarantee: at-least-once. The relay marks events published only
after the bus accepts them, so a crash in between re-sends them. Consumers
are therefore required to be idempotent (see gifting.ProcessedEvent).
"""

import json
import logging

from django.conf import settings
from django.db import transaction
from django.utils import timezone

from .metrics import OUTBOX_PUBLISHED
from .models import OutboxEvent

log = logging.getLogger(__name__)

# topic -> callable(list_of_payloads). Apps register handlers in AppConfig.ready().
HANDLERS = {}


def register_handler(topic, handler):
    HANDLERS[topic] = handler


class LocalBus:
    """Delivers events in-process, inside the relay's transaction.

    Because the handler's writes and the 'published' flag commit together,
    this mode is effectively exactly-once. Good for development, tests and a
    single-node deployment.
    """

    def publish(self, events):
        by_topic = {}
        for event in events:
            by_topic.setdefault(event.topic, []).append(event.payload)
        for topic, payloads in by_topic.items():
            HANDLERS[topic](payloads)


class KafkaBus:
    """Publishes to Kafka. Consumers run separately (manage.py consume_gift_events).

    Messages are keyed by event ID, so a hot creator's events spread across
    all partitions. Crediting is addition, which is commutative, so we don't
    need per-creator ordering.
    """

    def __init__(self, bootstrap_servers=None):
        from confluent_kafka import Producer

        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers or settings.KAFKA_BOOTSTRAP_SERVERS,
                "enable.idempotence": True,  # no duplicates from producer retries
                "acks": "all",
                "linger.ms": 5,  # small batching window for throughput
                "compression.type": "lz4",
            }
        )

    def publish(self, events):
        errors = []

        def on_delivery(err, _msg):
            if err is not None:
                errors.append(err)

        for event in events:
            self.producer.produce(
                event.topic,
                key=str(event.id),
                value=json.dumps(event.payload).encode(),
                on_delivery=on_delivery,
            )
        remaining = self.producer.flush(timeout=30)
        if errors or remaining:
            raise RuntimeError(f"Kafka publish failed: {errors or f'{remaining} unflushed'}")


def ensure_topic(topic, partitions=12, bootstrap_servers=None):
    """Create the Kafka topic if missing. Partition count caps consumer parallelism."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers or settings.KAFKA_BOOTSTRAP_SERVERS})
    if topic in admin.list_topics(timeout=10).topics:
        return False
    for future in admin.create_topics([NewTopic(topic, partitions, 1)]).values():
        try:
            future.result()
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    return True


def get_bus(name=None):
    name = name or settings.EVENT_BUS
    if name == "kafka":
        return KafkaBus()
    if name == "local":
        return LocalBus()
    raise ValueError(f"unknown EVENT_BUS {name!r}")


def relay_once(bus, batch_size=500):
    """Publish one batch of unpublished outbox events. Returns how many.

    FOR UPDATE SKIP LOCKED lets several relay processes run at once: each
    grabs a different batch instead of blocking on rows another one holds.
    """
    with transaction.atomic():
        batch = list(
            OutboxEvent.objects.select_for_update(skip_locked=True)
            .filter(published_at__isnull=True)
            .order_by("created_at")[:batch_size]
        )
        if not batch:
            return 0
        bus.publish(batch)
        OutboxEvent.objects.filter(id__in=[e.id for e in batch]).update(published_at=timezone.now())
    OUTBOX_PUBLISHED.inc(len(batch))
    return len(batch)


def drain(bus, batch_size=500):
    """Relay until the outbox is empty. Returns the total published."""
    total = 0
    while n := relay_once(bus, batch_size):
        total += n
    return total
