from django.contrib.auth import get_user_model
from django.core.management.base import BaseCommand
from django.db import transaction
from rest_framework.authtoken.models import Token

from gifting.models import Gift, Stream
from wallets.services import get_or_create_wallet, top_up

User = get_user_model()

GIFTS = [
    ("rose", "Rose", 1),
    ("finger-heart", "Finger Heart", 5),
    ("doughnut", "Doughnut", 30),
    ("hat-and-mustache", "Hat and Mustache", 99),
    ("lion", "Lion", 29_999),
]


def ensure_gifts():
    for code, name, price in GIFTS:
        Gift.objects.update_or_create(code=code, defaults={"name": name, "price_coins": price})


class Command(BaseCommand):
    help = "Create the gift catalog, a creator with a live stream, and a funded viewer."

    @transaction.atomic
    def handle(self, *args, **options):
        ensure_gifts()
        creator, _ = User.objects.get_or_create(username="creator")
        creator.set_password("creator-pass-123")
        creator.save()
        viewer, _ = User.objects.get_or_create(username="viewer")
        viewer.set_password("viewer-pass-123")
        viewer.save()
        for user in (creator, viewer):
            get_or_create_wallet(user)
        top_up(user=viewer, amount=10_000)
        stream, _ = Stream.objects.get_or_create(
            creator=creator, title="Demo stream", defaults={"is_live": True}
        )
        for user in (creator, viewer):
            token, _ = Token.objects.get_or_create(user=user)
            self.stdout.write(f"{user.username:8} token={token.key}")
        self.stdout.write(f"stream id={stream.id}")
