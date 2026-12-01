from django.conf import settings
from django.db import models


class Wallet(models.Model):
    """A user's coin balance.

    Balances are stored as integer coins (like cents), never floats,
    so arithmetic is exact.
    """

    user = models.OneToOneField(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="wallet")
    balance = models.BigIntegerField(default=0)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.CheckConstraint(condition=models.Q(balance__gte=0), name="wallet_balance_non_negative")
        ]

    def __str__(self):
        return f"{self.user} ({self.balance} coins)"


class Transaction(models.Model):
    """Append-only ledger entry. Every balance change writes one of these."""

    class Kind(models.TextChoices):
        TOP_UP = "TOP_UP", "Top up"
        GIFT_SENT = "GIFT_SENT", "Gift sent"
        GIFT_RECEIVED = "GIFT_RECEIVED", "Gift received"

    wallet = models.ForeignKey(Wallet, on_delete=models.PROTECT, related_name="transactions")
    kind = models.CharField(max_length=20, choices=Kind.choices)
    # Signed: positive credits the wallet, negative debits it.
    amount = models.BigIntegerField()
    balance_after = models.BigIntegerField()
    # ID of the business event behind this entry (e.g. a GiftEvent), for tracing.
    reference = models.UUIDField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        indexes = [models.Index(fields=["wallet", "-created_at"])]
        constraints = [
            models.CheckConstraint(condition=~models.Q(amount=0), name="transaction_amount_non_zero")
        ]

    def __str__(self):
        return f"{self.kind} {self.amount:+} -> {self.balance_after}"
