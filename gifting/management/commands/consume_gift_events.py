import json
import logging
import signal
import time

from django.conf import settings
from django.core.management.base import BaseCommand

from core.events import ensure_topic
from gifting.services import GIFT_TOPIC, apply_gift_events

log = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Consume gift.sent events from Kafka and credit creator earnings."

    def add_arguments(self, parser):
        parser.add_argument("--group", default="earnings-credit")
        parser.add_argument("--batch-size", type=int, default=500)
        parser.add_argument(
            "--max-idle", type=float, default=0, help="Exit after N idle seconds (0 = never)."
        )

    def handle(self, *args, group, batch_size, max_idle, **options):
        from confluent_kafka import Consumer

        ensure_topic(GIFT_TOPIC)
        consumer = Consumer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": group,
                "auto.offset.reset": "earliest",
                # Commit offsets ourselves, only after the DB transaction commits.
                # Crash before commit -> messages are redelivered -> deduped.
                "enable.auto.commit": False,
            }
        )
        assigned = False

        def on_assign(_consumer, partitions):
            nonlocal assigned, idle_since
            assigned = True
            idle_since = time.monotonic()  # idle clock starts once we own partitions
            log.info("assigned partitions %s", [p.partition for p in partitions])

        consumer.subscribe([GIFT_TOPIC], on_assign=on_assign)

        stopping = False

        def stop(*_):
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)

        shards = settings.EARNINGS_SHARDS
        started = idle_since = time.monotonic()
        try:
            while not stopping:
                messages = consumer.consume(num_messages=batch_size, timeout=1.0)
                good = [m for m in messages if m.error() is None]
                for m in messages:
                    if m.error() is not None:
                        log.warning("kafka error: %s", m.error())
                if not good:
                    # Joining the consumer group takes a few seconds; don't count
                    # that as idle, or --max-idle can exit before any messages arrive.
                    if max_idle and assigned and time.monotonic() - idle_since > max_idle:
                        break
                    if max_idle and not assigned and time.monotonic() - started > max(30, 6 * max_idle):
                        log.error("no partitions assigned; giving up")
                        break
                    continue
                idle_since = time.monotonic()

                payloads = []
                for m in good:
                    payload = json.loads(m.value())
                    # Each partition is owned by exactly one consumer in the group,
                    # so mapping partition -> shard means two consumers never
                    # write the same earnings row.
                    payload["_shard"] = m.partition() % shards
                    payloads.append(payload)

                applied = apply_gift_events(payloads, shard_for=lambda p: p["_shard"])
                consumer.commit(asynchronous=False)
                log.info("batch=%s applied=%s", len(payloads), applied)
        finally:
            consumer.close()
