import pytest
from django.contrib.auth import get_user_model
from django.db import IntegrityError

from wallets.models import Transaction, Wallet

User = get_user_model()


@pytest.fixture
def wallet(db):
    user = User.objects.create_user(username="alice", password="pw")
    return Wallet.objects.create(user=user)


def test_new_wallet_starts_empty(wallet):
    assert wallet.balance == 0


def test_database_rejects_negative_balance(wallet):
    wallet.balance = -1
    with pytest.raises(IntegrityError):
        wallet.save()


def test_user_can_only_have_one_wallet(wallet):
    with pytest.raises(IntegrityError):
        Wallet.objects.create(user=wallet.user)


def test_database_rejects_zero_amount_transaction(wallet):
    with pytest.raises(IntegrityError):
        Transaction.objects.create(
            wallet=wallet, kind=Transaction.Kind.TOP_UP, amount=0, balance_after=0
        )
