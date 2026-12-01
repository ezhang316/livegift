import os
import uuid

import pytest
from django.core.management import call_command

from core.events import KafkaBus, LocalBus, drain
from core.models import OutboxEvent
from gifting import leaderboard
from gifting.models import CreatorEarnings, GiftEvent, ProcessedEvent
from gifting.services import apply_gift_events, earnings_units, event_payload, send_gift

pytestmark = pytest.mark.django_db


def test_relay_publishes_and_marks_outbox(make_user, stream, gifts):
    viewer = make_user(balance=100)
    send_gift(sender=viewer, stream_id=stream.id, gift_code="doughnut", quantity=1)

    assert drain(LocalBus()) == 1
    assert OutboxEvent.objects.filter(published_at__isnull=True).count() == 0
    assert earnings_units(stream.creator_id) == 30 * 5000
    assert drain(LocalBus()) == 0  # nothing left


def test_consumer_is_idempotent(make_user, stream, gifts):
    """Kafka is at-least-once: applying the same events twice must not double-credit."""
    viewer = make_user(balance=100)
    event, _ = send_gift(sender=viewer, stream_id=stream.id, gift_code="doughnut", quantity=1)
    payload = event_payload(event)

    assert apply_gift_events([payload]) == 1
    assert apply_gift_events([payload]) == 0  # redelivery
    assert apply_gift_events([payload, payload]) == 0  # duplicate within a batch
    assert earnings_units(stream.creator_id) == 30 * 5000
    assert ProcessedEvent.objects.count() == 1


def test_earnings_are_spread_across_shards(make_user, stream, gifts, settings):
    settings.EARNINGS_SHARDS = 8
    viewer = make_user(balance=1000)
    for _ in range(40):
        send_gift(sender=viewer, stream_id=stream.id, gift_code="rose", quantity=1)
    drain(LocalBus())

    shards = CreatorEarnings.objects.filter(creator=stream.creator)
    assert shards.count() > 1  # writes went to several rows, not one hot row
    assert sum(s.units for s in shards) == 40 * 5000


def test_leaderboard_ranks_top_gifters(api, make_user, stream, gifts, django_capture_on_commit_callbacks):
    small, big = make_user("small", balance=100), make_user("big", balance=1000)
    send_gift(sender=small, stream_id=stream.id, gift_code="rose", quantity=3)
    send_gift(sender=big, stream_id=stream.id, gift_code="doughnut", quantity=10)
    # Redis is updated only after the DB commit; run those callbacks here.
    with django_capture_on_commit_callbacks(execute=True):
        drain(LocalBus())

    res = api().get(f"/api/streams/{stream.id}/leaderboard/")
    assert res.data == [
        {"rank": 1, "user": "big", "coins": 300},
        {"rank": 2, "user": "small", "coins": 3},
    ]


def test_leaderboard_rebuilds_from_postgres(make_user, stream, gifts):
    viewer = make_user(balance=100)
    send_gift(sender=viewer, stream_id=stream.id, gift_code="doughnut", quantity=2)
    drain(LocalBus())

    leaderboard.client().flushdb()  # simulate losing Redis
    assert leaderboard.top(stream.id) == []

    call_command("rebuild_leaderboard", str(stream.id))
    assert leaderboard.top(stream.id) == [(viewer.id, 60)]


def test_reconcile_detects_tampering(make_user, stream, gifts):
    viewer = make_user(balance=100)
    send_gift(sender=viewer, stream_id=stream.id, gift_code="rose", quantity=1)
    drain(LocalBus())
    call_command("reconcile")  # clean

    viewer.wallet.balance += 1_000  # a bug writes the balance without a ledger entry
    viewer.wallet.save()
    with pytest.raises(SystemExit) as exc:
        call_command("reconcile")
    assert exc.value.code == 1


@pytest.mark.skipif(not os.environ.get("KAFKA_TEST"), reason="needs a Kafka broker (set KAFKA_TEST=1)")
@pytest.mark.django_db(transaction=True)
def test_kafka_round_trip(make_user, stream, gifts, settings):
    """Outbox -> Kafka -> consumer -> earnings, against a real broker (runs in CI)."""
    viewer = make_user(balance=1000)
    for _ in range(25):
        send_gift(sender=viewer, stream_id=stream.id, gift_code="rose", quantity=2)

    assert drain(KafkaBus()) == 25
    call_command("consume_gift_events", group=f"test-{uuid.uuid4().hex}", batch_size=10, max_idle=5)

    assert earnings_units(stream.creator_id) == 25 * 2 * 5000
    assert ProcessedEvent.objects.filter(event_id__in=GiftEvent.objects.values("id")).count() == 25
