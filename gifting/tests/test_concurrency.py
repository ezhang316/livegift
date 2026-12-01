"""Concurrency tests. These use real threads and real Postgres transactions
(transaction=True), because row locking can't be tested inside a single
rolled-back test transaction."""

import threading

import pytest
from django.core.management import call_command
from django.db import connection

from core.events import LocalBus, drain
from gifting.services import earnings_units, send_gift
from wallets.models import Wallet

pytestmark = pytest.mark.django_db(transaction=True)


def run_threads(n, target):
    barrier = threading.Barrier(n)
    results, lock = [], threading.Lock()

    def wrapper(i):
        try:
            barrier.wait()  # release every thread at the same instant
            outcome = target(i)
        except Exception as exc:
            outcome = exc
        finally:
            connection.close()  # each thread has its own DB connection
        with lock:
            results.append(outcome)

    threads = [threading.Thread(target=wrapper, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def test_naive_read_modify_write_loses_updates(make_user):
    """The bug we're preventing, demonstrated. Without a row lock, every thread
    reads 1000, subtracts 30 and writes 970: 10 'successful' gifts, one charge."""
    user = make_user(balance=1000)
    read_done = threading.Barrier(10)

    def naive_debit(_):
        wallet = Wallet.objects.get(user=user)  # no FOR UPDATE
        read_done.wait()  # force every read to happen before any write
        wallet.balance -= 30
        wallet.save()

    run_threads(10, naive_debit)
    assert Wallet.objects.get(user=user).balance == 970  # should be 700: 9 updates lost


def test_concurrent_gifts_never_overspend(make_user, stream, gifts):
    """50 simultaneous 30-coin gifts against a 1000-coin balance: exactly 33
    succeed (990 coins), the rest fail cleanly, and nothing goes negative."""
    viewer = make_user(balance=1000)

    results = run_threads(
        50, lambda _: send_gift(sender=viewer, stream_id=stream.id, gift_code="doughnut", quantity=1)
    )

    succeeded = [r for r in results if not isinstance(r, Exception)]
    failed = [r for r in results if isinstance(r, Exception)]
    assert len(succeeded) == 33
    assert {type(e).__name__ for e in failed} == {"InsufficientFunds"}
    assert Wallet.objects.get(user=viewer).balance == 10
    call_command("reconcile")  # exits non-zero (raises SystemExit) on any mismatch


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_many_viewers_gifting_one_creator(make_user, stream, gifts, settings, mode):
    """The hot-creator case: 40 viewers gift the same stream at once. Both credit
    modes must end with the creator's earnings exactly matching the gifts."""
    settings.CREATOR_CREDIT_MODE = mode
    viewers = [make_user(balance=100) for _ in range(40)]

    results = run_threads(
        40,
        lambda i: send_gift(sender=viewers[i], stream_id=stream.id, gift_code="finger-heart", quantity=2),
    )
    assert not [r for r in results if isinstance(r, Exception)]

    if mode == "async":
        assert earnings_units(stream.creator_id) == 0  # nothing credited yet...
        drain(LocalBus())  # ...until the worker runs

    assert earnings_units(stream.creator_id) == 40 * 10 * settings.CREATOR_SHARE_BPS
    call_command("reconcile")


def test_parallel_relays_publish_each_event_once(make_user, stream, gifts):
    """SKIP LOCKED: four relays draining the same outbox never double-process."""
    viewers = [make_user(balance=50) for _ in range(30)]
    for v in viewers:
        send_gift(sender=v, stream_id=stream.id, gift_code="rose", quantity=1)

    published = run_threads(4, lambda _: drain(LocalBus(), batch_size=5))

    assert sum(published) == 30
    assert earnings_units(stream.creator_id) == 30 * 1 * 5000
