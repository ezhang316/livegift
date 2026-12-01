"""Gifting: the request path (send_gift) and the async path (apply_gift_events).

Request path, CREATOR_CREDIT_MODE="async" (default)
    BEGIN
      SELECT wallet FOR UPDATE            -- lock the *sender's* row only
      check balance, debit, append ledger
      INSERT gift_event, INSERT outbox    -- same transaction as the debit
    COMMIT
  The hot creator's row is never touched on the request path, so 10,000
  viewers gifting one streamer don't queue behind a single row lock.

Async path (worker)
    BEGIN
      INSERT processed_event ... ON CONFLICT DO NOTHING RETURNING id  -- dedupe
      UPSERT earnings shard SET units = units + n                     -- batched
    COMMIT
    then ZINCRBY the Redis leaderboard

CREATOR_CREDIT_MODE="sync" credits a single earnings row inside the request
transaction instead. It exists as the naive baseline for the benchmark.
"""

from collections import defaultdict

from django.conf import settings
from django.core.cache import cache
from django.db import connection, transaction

from core.exceptions import CannotGiftSelf, InsufficientFunds, StreamNotLive
from core.metrics import EVENTS_PROCESSED, GIFT_COINS, GIFTS_SENT
from core.models import OutboxEvent
from wallets.models import Transaction, Wallet
from wallets.services import apply_change, lock_wallet

from . import leaderboard
from .models import CreatorEarnings, Gift, GiftEvent, Stream

GIFT_TOPIC = "gift.sent"
GIFT_CACHE_TTL = 300
MAX_QUANTITY = 999
UNITS_PER_COIN = 10_000  # earnings units are coins * basis points


def get_gift(code):
    """Gift catalog lookup, cached: it's read on every gift and almost never changes."""
    cache_key = f"gift:{code}"
    gift = cache.get(cache_key)
    if gift is None:
        gift = Gift.objects.filter(code=code, active=True).first()
        if gift is None:
            return None
        cache.set(cache_key, gift, GIFT_CACHE_TTL)
    return gift


def creator_units(coins):
    return coins * settings.CREATOR_SHARE_BPS


def send_gift(*, sender, stream_id, gift_code, quantity):
    gift = get_gift(gift_code)
    if gift is None:
        raise Gift.DoesNotExist(gift_code)
    if not 0 < quantity <= MAX_QUANTITY:
        raise ValueError(f"quantity must be between 1 and {MAX_QUANTITY}")

    stream = Stream.objects.only("id", "creator_id", "is_live").get(pk=stream_id)
    if not stream.is_live:
        raise StreamNotLive()
    if stream.creator_id == sender.pk:
        raise CannotGiftSelf()

    coins = gift.price_coins * quantity

    with transaction.atomic():
        try:
            wallet = lock_wallet(sender)
        except Wallet.DoesNotExist:
            raise InsufficientFunds() from None
        if wallet.balance < coins:
            raise InsufficientFunds()

        event = GiftEvent.objects.create(
            sender=sender,
            creator_id=stream.creator_id,
            stream=stream,
            gift=gift,
            quantity=quantity,
            coins=coins,
        )
        apply_change(wallet, -coins, Transaction.Kind.GIFT_SENT, reference=event.id)

        payload = event_payload(event)
        if settings.CREATOR_CREDIT_MODE == "sync":
            # Naive baseline: every gift to this creator updates the same row.
            _upsert_earnings({(stream.creator_id, 0): creator_units(coins)})
            transaction.on_commit(lambda: leaderboard.record([_lb_increment(payload)]))
        else:
            OutboxEvent.objects.create(topic=GIFT_TOPIC, payload=payload)

    GIFTS_SENT.labels(gift.code).inc(quantity)
    GIFT_COINS.inc(coins)
    return event, wallet.balance


def event_payload(event):
    return {
        "event_id": str(event.id),
        "stream_id": event.stream_id,
        "creator_id": event.creator_id,
        "sender_id": event.sender_id,
        "gift": event.gift.code,
        "quantity": event.quantity,
        "coins": event.coins,
        "created_at": event.created_at.isoformat(),
    }


def _lb_increment(payload):
    return (payload["stream_id"], payload["sender_id"], payload["coins"])


def default_shard(payload):
    return int(payload["event_id"].replace("-", ""), 16) % settings.EARNINGS_SHARDS


def apply_gift_events(payloads, shard_for=default_shard):
    """Credit creators for a batch of gift.sent events. Safe to call repeatedly.

    Returns the number of events applied (duplicates are skipped).
    """
    if not payloads:
        return 0
    by_id = {p["event_id"]: p for p in payloads}

    with transaction.atomic():
        new_ids = _claim_event_ids(list(by_id))
        fresh = [by_id[i] for i in new_ids]

        # Aggregate first: 500 gifts to one creator become one UPDATE per shard.
        deltas = defaultdict(int)
        for p in fresh:
            deltas[(p["creator_id"], shard_for(p))] += creator_units(p["coins"])
        _upsert_earnings(deltas)

        increments = [_lb_increment(p) for p in fresh]
        transaction.on_commit(lambda: leaderboard.record(increments))

    EVENTS_PROCESSED.labels("applied").inc(len(fresh))
    EVENTS_PROCESSED.labels("duplicate").inc(len(by_id) - len(fresh))
    return len(fresh)


def _claim_event_ids(event_ids):
    """Insert event IDs; return only those not seen before (one round trip)."""
    with connection.cursor() as cur:
        cur.execute(
            """
            INSERT INTO gifting_processedevent (event_id, processed_at)
            SELECT unnest(%s::uuid[]), now()
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            [event_ids],
        )
        return [str(row[0]) for row in cur.fetchall()]


def _upsert_earnings(deltas):
    """Add units to (creator, shard) rows, creating them if needed.

    Rows are updated in sorted key order. Two transactions that lock the same
    rows in the same order can't deadlock each other.
    """
    if not deltas:
        return
    keys = sorted(deltas)
    with connection.cursor() as cur:
        cur.execute(
            """
            INSERT INTO gifting_creatorearnings (creator_id, shard, units, updated_at)
            SELECT c, s, u, now()
            FROM unnest(%s::bigint[], %s::smallint[], %s::bigint[]) AS t(c, s, u)
            ON CONFLICT (creator_id, shard)
            DO UPDATE SET units = gifting_creatorearnings.units + EXCLUDED.units,
                          updated_at = now()
            """,
            [[k[0] for k in keys], [k[1] for k in keys], [deltas[k] for k in keys]],
        )


def earnings_units(creator_id):
    from django.db.models import Sum

    total = CreatorEarnings.objects.filter(creator_id=creator_id).aggregate(t=Sum("units"))["t"]
    return total or 0
