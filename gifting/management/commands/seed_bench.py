import json

from django.contrib.auth import get_user_model
from django.core.management.base import BaseCommand
from django.db import transaction
from rest_framework.authtoken.models import Token

from gifting.management.commands.seed_demo import ensure_gifts
from gifting.models import Stream
from wallets.models import Transaction, Wallet

User = get_user_model()


class Command(BaseCommand):
    help = "Create funded viewers and live streams for load testing; write tokens to a JSON file."

    def add_arguments(self, parser):
        parser.add_argument("--viewers", type=int, default=500)
        parser.add_argument("--streams", type=int, default=1, help="1 = every viewer gifts one hot creator")
        parser.add_argument("--balance", type=int, default=1_000_000)
        parser.add_argument("--out", default="bench/fixtures.json")

    @transaction.atomic
    def handle(self, *args, viewers, streams, balance, out, **options):
        ensure_gifts()
        stream_ids = []
        for i in range(streams):
            creator, _ = User.objects.get_or_create(username=f"bench-creator-{i}")
            Wallet.objects.get_or_create(user=creator)
            stream, _ = Stream.objects.get_or_create(creator=creator, title=f"bench {i}")
            stream_ids.append(stream.id)

        tokens = []
        for i in range(viewers):
            user, _ = User.objects.get_or_create(username=f"bench-viewer-{i}")
            wallet, _ = Wallet.objects.get_or_create(user=user)
            if wallet.balance < balance:
                topup = balance - wallet.balance
                wallet.balance = balance
                wallet.save(update_fields=["balance"])
                Transaction.objects.create(
                    wallet=wallet, kind=Transaction.Kind.TOP_UP, amount=topup, balance_after=balance
                )
            tokens.append(Token.objects.get_or_create(user=user)[0].key)

        with open(out, "w") as f:
            json.dump({"stream_ids": stream_ids, "tokens": tokens}, f)
        self.stdout.write(f"{viewers} viewers, streams {stream_ids} -> {out}")
