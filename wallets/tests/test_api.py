import pytest

from conftest import idem
from wallets.models import Transaction, Wallet

pytestmark = pytest.mark.django_db


def test_register_creates_wallet_and_returns_token(api):
    res = api().post("/api/auth/register/", {"username": "newbie", "password": "a-strong-pass-9"})
    assert res.status_code == 201
    assert res.data["token"]
    assert Wallet.objects.get(user__username="newbie").balance == 0


def test_endpoints_require_authentication(api):
    assert api().get("/api/wallet/").status_code == 401


def test_get_wallet(api, make_user):
    user = make_user(balance=250)
    res = api(user).get("/api/wallet/")
    assert res.status_code == 200
    assert res.data["balance"] == 250


def test_top_up_credits_wallet_and_writes_ledger(api, make_user):
    user = make_user()
    res = api(user).post("/api/wallet/top-up/", {"amount": 500}, format="json", **idem())
    assert res.status_code == 201
    assert res.data["balance"] == 500
    entry = Transaction.objects.get(wallet__user=user)
    assert (entry.kind, entry.amount, entry.balance_after) == ("TOP_UP", 500, 500)


@pytest.mark.parametrize("amount", [0, -5, 1_000_001, "abc"])
def test_top_up_rejects_invalid_amounts(api, make_user, amount):
    res = api(make_user()).post("/api/wallet/top-up/", {"amount": amount}, format="json", **idem())
    assert res.status_code == 400


def test_transactions_only_show_callers_ledger(api, make_user):
    alice = make_user(balance=100)
    make_user(balance=999)  # someone else's ledger must not leak
    res = api(alice).get("/api/wallet/transactions/")
    assert [t["amount"] for t in res.data["results"]] == [100]


def test_transactions_use_cursor_pagination(api, make_user):
    user = make_user()
    client = api(user)
    for _ in range(5):
        client.post("/api/wallet/top-up/", {"amount": 10}, format="json", **idem())

    page1 = client.get("/api/wallet/transactions/?page_size=2")
    assert [t["balance_after"] for t in page1.data["results"]] == [50, 40]  # newest first
    assert "cursor=" in page1.data["next"]

    page2 = client.get(page1.data["next"])
    assert [t["balance_after"] for t in page2.data["results"]] == [30, 20]
