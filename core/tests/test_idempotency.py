import threading
import uuid

import pytest
from django.db import connection

from core.models import IdempotencyKey
from gifting.models import GiftEvent
from wallets.models import Wallet


def gift(client, stream, key, gift_code="doughnut", quantity=1):
    return client.post(
        f"/api/streams/{stream.id}/gifts/",
        {"gift": gift_code, "quantity": quantity},
        format="json",
        HTTP_IDEMPOTENCY_KEY=key,
    )


@pytest.mark.django_db
def test_retry_with_same_key_replays_response_and_charges_once(api, make_user, stream, gifts):
    viewer = make_user(balance=100)
    client = api(viewer)

    first = gift(client, stream, "key-1")
    second = gift(client, stream, "key-1")

    assert first.status_code == second.status_code == 201
    assert second.data == first.data
    assert second["Idempotent-Replayed"] == "true"
    assert Wallet.objects.get(user=viewer).balance == 70
    assert GiftEvent.objects.count() == 1


@pytest.mark.django_db
def test_same_key_with_different_body_is_rejected(api, make_user, stream, gifts):
    client = api(make_user(balance=100))
    gift(client, stream, "key-1", quantity=1)
    res = gift(client, stream, "key-1", quantity=2)
    assert res.status_code == 422
    assert res.data["error"]["code"] == "idempotency_key_reused"


@pytest.mark.django_db
def test_missing_key_is_rejected(api, make_user, stream, gifts):
    res = api(make_user(balance=100)).post(
        f"/api/streams/{stream.id}/gifts/", {"gift": "rose"}, format="json"
    )
    assert res.status_code == 400
    assert res.data["error"]["code"] == "idempotency_key_missing"


@pytest.mark.django_db
def test_keys_are_scoped_per_user(api, make_user, stream, gifts):
    alice, bob = make_user(balance=100), make_user(balance=100)
    assert gift(api(alice), stream, "shared").status_code == 201
    assert gift(api(bob), stream, "shared").status_code == 201
    assert GiftEvent.objects.count() == 2


@pytest.mark.django_db
def test_failed_request_does_not_burn_the_key(api, make_user, stream, gifts):
    """A rejected request rolls back its key, so the client can fix and retry."""
    viewer = make_user(balance=10)
    client = api(viewer)

    assert gift(client, stream, "key-1").status_code == 409  # doughnut costs 30
    assert not IdempotencyKey.objects.exists()

    client.post("/api/wallet/top-up/", {"amount": 50}, format="json", HTTP_IDEMPOTENCY_KEY="t1")
    assert gift(client, stream, "key-1").status_code == 201


@pytest.mark.django_db(transaction=True)
def test_concurrent_duplicates_charge_exactly_once(api, make_user, stream, gifts):
    """20 threads fire the same request with the same key at the same moment."""
    viewer = make_user(balance=1000)
    key = uuid.uuid4().hex
    barrier = threading.Barrier(20)
    statuses = []

    def worker():
        try:
            client = api(viewer)
            barrier.wait()
            statuses.append(gift(client, stream, key).status_code)
        finally:
            connection.close()

    threads = [threading.Thread(target=worker) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert statuses == [201] * 20  # every caller sees success...
    assert GiftEvent.objects.count() == 1  # ...but only one gift happened
    assert Wallet.objects.get(user=viewer).balance == 970
