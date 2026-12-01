import uuid

from django.conf import settings
from django.db import models


class Gift(models.Model):
    """Catalog of virtual gifts (Rose, Lion, ...). Changes rarely, so cached."""

    code = models.SlugField(max_length=50, unique=True)
    name = models.CharField(max_length=100)
    price_coins = models.PositiveIntegerField()
    active = models.BooleanField(default=True)

    class Meta:
        ordering = ["price_coins"]
        constraints = [
            models.CheckConstraint(condition=models.Q(price_coins__gt=0), name="gift_price_positive")
        ]

    def __str__(self):
        return f"{self.name} ({self.price_coins} coins)"


class Stream(models.Model):
    creator = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="streams")
    title = models.CharField(max_length=200)
    is_live = models.BooleanField(default=True)
    started_at = models.DateTimeField(auto_now_add=True)
    ended_at = models.DateTimeField(null=True, blank=True)

    def __str__(self):
        return f"{self.title} (#{self.id})"


class GiftEvent(models.Model):
    """One gift sent by a viewer during a stream. Immutable."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    sender = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="gifts_sent")
    creator = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="gifts_received"
    )
    stream = models.ForeignKey(Stream, on_delete=models.PROTECT, related_name="gift_events")
    gift = models.ForeignKey(Gift, on_delete=models.PROTECT)
    quantity = models.PositiveIntegerField()
    coins = models.BigIntegerField()  # price * quantity, frozen at send time
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        indexes = [
            models.Index(fields=["stream", "sender"]),  # leaderboard rebuild
            models.Index(fields=["creator", "-created_at"]),
        ]
        constraints = [
            models.CheckConstraint(condition=models.Q(coins__gt=0), name="gift_event_coins_positive"),
            models.CheckConstraint(condition=models.Q(quantity__gt=0), name="gift_event_quantity_positive"),
        ]

    def __str__(self):
        return f"{self.quantity}x {self.gift_id} -> stream {self.stream_id}"


class CreatorEarnings(models.Model):
    """A creator's earnings, split across N shard rows.

    A popular creator can receive thousands of gifts per second. If every gift
    updated one row, every write would queue on that row's lock. Spreading the
    balance across shards lets writers update different rows in parallel; the
    total is SUM(units) over the creator's shards.

    units = coins * CREATOR_SHARE_BPS, so the revenue split is exact integer
    maths (no rounding). 10_000 units = 1 coin.
    """

    creator = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="earnings_shards"
    )
    shard = models.PositiveSmallIntegerField()
    units = models.BigIntegerField(default=0)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["creator", "shard"], name="earnings_creator_shard_unique"),
            models.CheckConstraint(condition=models.Q(units__gte=0), name="earnings_units_non_negative"),
        ]

    def __str__(self):
        return f"creator {self.creator_id} shard {self.shard}: {self.units}"


class ProcessedEvent(models.Model):
    """Event IDs the consumer has already applied (for idempotent consumption).

    Kafka delivers at-least-once, so the consumer may see an event twice. It
    records the ID in the same transaction as the credit; a duplicate is skipped.
    """

    event_id = models.UUIDField(primary_key=True)
    processed_at = models.DateTimeField(auto_now_add=True)

    def __str__(self):
        return str(self.event_id)
