from django.core.management.base import BaseCommand

from gifting import leaderboard
from gifting.models import Stream


class Command(BaseCommand):
    help = "Recompute Redis leaderboards from Postgres (e.g. after a Redis failure)."

    def add_arguments(self, parser):
        parser.add_argument("stream_ids", nargs="*", type=int, help="Default: all live streams.")

    def handle(self, *args, stream_ids, **options):
        ids = stream_ids or list(Stream.objects.filter(is_live=True).values_list("id", flat=True))
        for stream_id in ids:
            n = leaderboard.rebuild(stream_id)
            self.stdout.write(f"stream {stream_id}: {n} gifters")
