"""Wallet operations. All balance changes go through here.

Rule: every change locks the wallet row, updates the balance and appends a
ledger row in the same transaction, so balance == SUM(ledger amounts) always.
"""

from django.db import transaction

from .models import Transaction, Wallet

MAX_TOP_UP = 1_000_000


def get_or_create_wallet(user):
    wallet, _ = Wallet.objects.get_or_create(user=user)
    return wallet


def lock_wallet(user):
    """SELECT ... FOR UPDATE on the user's wallet. Must be called inside atomic()."""
    return Wallet.objects.select_for_update().get(user=user)


def apply_change(wallet, amount, kind, reference=None):
    """Change a *locked* wallet's balance and append the ledger entry."""
    wallet.balance += amount
    wallet.save(update_fields=["balance", "updated_at"])
    return Transaction.objects.create(
        wallet=wallet,
        kind=kind,
        amount=amount,
        balance_after=wallet.balance,
        reference=reference,
    )


def top_up(*, user, amount, reference=None):
    """Credit coins to a user's wallet.

    In production this would be driven by a payment provider's webhook, not
    called directly by the client.
    """
    if not 0 < amount <= MAX_TOP_UP:
        raise ValueError(f"amount must be between 1 and {MAX_TOP_UP}")
    with transaction.atomic():
        get_or_create_wallet(user)
        wallet = lock_wallet(user)
        return apply_change(wallet, amount, Transaction.Kind.TOP_UP, reference)
