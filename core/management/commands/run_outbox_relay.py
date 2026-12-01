import logging
import signal
import time

from django.conf import settings
from django.core.management.base import BaseCommand

from core.events import drain, ensure_topic, get_bus, relay_once

log = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Publish transactional-outbox events to the event bus (local or Kafka)."

    def add_arguments(self, parser):
        parser.add_argument("--bus", default=None, help="local | kafka (default: EVENT_BUS)")
        parser.add_argument("--batch-size", type=int, default=500)
        parser.add_argument("--idle-sleep", type=float, default=0.05)
        parser.add_argument("--once", action="store_true", help="Drain the outbox, then exit.")

    def handle(self, *args, bus=None, batch_size=500, idle_sleep=0.05, once=False, **options):
        bus_name = bus or settings.EVENT_BUS
        if bus_name == "kafka":
            from gifting.services import GIFT_TOPIC

            ensure_topic(GIFT_TOPIC)
        event_bus = get_bus(bus_name)

        if once:
            self.stdout.write(f"published {drain(event_bus, batch_size)}")
            return

        stopping = False

        def stop(*_):
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        log.info("outbox relay started bus=%s batch_size=%s", bus_name, batch_size)

        # Finish the current batch on SIGTERM, then exit: no half-published batch.
        while not stopping:
            try:
                if relay_once(event_bus, batch_size) == 0:
                    time.sleep(idle_sleep)
            except Exception:
                log.exception("relay batch failed; retrying")
                time.sleep(1)
        log.info("outbox relay stopped")
