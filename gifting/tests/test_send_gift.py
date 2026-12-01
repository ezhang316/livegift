import pytest
from rest_framework.throttling import SimpleRateThrottle

from conftest import idem
from core.models import OutboxEvent
from gifting.models import GiftEvent, Stream
from wallets.models import Transaction, Wallet

pytestmark = pytest.mark.django_db


def send(client, stream_id, gift="doughnut", quantity=1):
    return client.post(
        f"/api/streams/{stream_id}/gifts/", {"gift": gift, "quantity": quantity}, format="json", **idem()
    )


def test_send_gift_debits_sender_and_records_everything(api, make_user, stream, gifts):
    viewer = make_user(balance=100)
    res = send(api(viewer), stream.id, "doughnut", 2)

    assert res.status_code == 201
    assert res.data["coins"] == 60
    assert res.data["balance"] == 40
    event = GiftEvent.objects.get()
    assert (event.sender, event.creator, event.coins) == (viewer, stream.creator, 60)

    entry = Transaction.objects.get(wallet__user=viewer, kind="GIFT_SENT")
    assert (entry.amount, entry.balance_after, entry.reference) == (-60, 40, event.id)

    outbox = OutboxEvent.objects.get()
    assert outbox.topic == "gift.sent"
    assert outbox.payload["event_id"] == str(event.id)
    assert outbox.published_at is None


def test_insufficient_funds_changes_nothing(api, make_user, stream, gifts):
    viewer = make_user(balance=20)
    res = send(api(viewer), stream.id, "doughnut")
    assert res.status_code == 409
    assert res.data["error"]["code"] == "insufficient_funds"
    assert Wallet.objects.get(user=viewer).balance == 20
    assert not GiftEvent.objects.exists()
    assert not OutboxEvent.objects.exists()


def test_cannot_gift_ended_stream(api, make_user, stream, gifts):
    api(stream.creator).post(f"/api/streams/{stream.id}/end/")
    res = send(api(make_user(balance=100)), stream.id)
    assert res.status_code == 409
    assert res.data["error"]["code"] == "stream_not_live"


def test_only_creator_can_end_stream(api, make_user, stream):
    assert api(make_user()).post(f"/api/streams/{stream.id}/end/").status_code == 403
    assert Stream.objects.get(pk=stream.pk).is_live


def test_creator_cannot_gift_own_stream(api, stream, gifts):
    stream.creator.wallet.balance = 100
    stream.creator.wallet.save()
    res = send(api(stream.creator), stream.id)
    assert res.status_code == 400
    assert res.data["error"]["code"] == "cannot_gift_self"


def test_unknown_gift_and_stream(api, make_user, stream, gifts):
    client = api(make_user(balance=100))
    assert send(client, stream.id, gift="unicorn").status_code == 400
    assert send(client, 999_999).status_code == 404


@pytest.mark.parametrize("quantity", [0, -1, 1000])
def test_invalid_quantity(api, make_user, stream, gifts, quantity):
    assert send(api(make_user(balance=100)), stream.id, quantity=quantity).status_code == 400


def test_gift_endpoint_is_rate_limited(api, make_user, stream, gifts, monkeypatch):
    monkeypatch.setattr(SimpleRateThrottle, "THROTTLE_RATES", {"gifts": "3/minute"})
    client = api(make_user(balance=100))
    codes = [send(client, stream.id, "rose").status_code for _ in range(4)]
    assert codes == [201, 201, 201, 429]


def test_go_live_and_list_streams(api, make_user):
    creator = make_user()
    res = api(creator).post("/api/streams/", {"title": "Cooking"}, format="json")
    assert res.status_code == 201
    assert res.data["creator"] == creator.username
    listed = api(make_user()).get("/api/streams/")
    assert [s["title"] for s in listed.data["results"]] == ["Cooking"]


def test_gift_catalog(api, make_user, gifts):
    res = api(make_user()).get("/api/gifts/")
    assert [g["code"] for g in res.data][:2] == ["rose", "finger-heart"]
