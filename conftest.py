import os
import uuid

import pytest
from django.contrib.auth import get_user_model
from rest_framework.authtoken.models import Token
from rest_framework.test import APIClient

from gifting import leaderboard
from gifting.management.commands.seed_demo import ensure_gifts
from gifting.models import Stream
from wallets.services import get_or_create_wallet, top_up

User = get_user_model()

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/15")


@pytest.fixture(autouse=True)
def isolated_redis(settings):
    """Point Redis at a dedicated DB and wipe it, so tests never share state."""
    settings.REDIS_URL = TEST_REDIS_URL
    settings.CACHES = {
        "default": {
            "BACKEND": "django.core.cache.backends.redis.RedisCache",
            "LOCATION": TEST_REDIS_URL,
        }
    }
    leaderboard.client.cache_clear()
    leaderboard.client().flushdb()
    yield
    leaderboard.client.cache_clear()


@pytest.fixture(autouse=True)
def relaxed_throttles(monkeypatch):
    """Rate limits are tested explicitly; everywhere else they'd just add noise."""
    from rest_framework.throttling import SimpleRateThrottle

    monkeypatch.setattr(
        SimpleRateThrottle, "THROTTLE_RATES", {"gifts": "10000/second", "topups": "10000/second"}
    )


@pytest.fixture
def gifts(db):
    ensure_gifts()


@pytest.fixture
def make_user(db):
    def _make(username=None, balance=0):
        user = User.objects.create_user(username=username or f"u-{uuid.uuid4().hex[:8]}", password="pw")
        get_or_create_wallet(user)
        if balance:
            top_up(user=user, amount=balance)
        return user

    return _make


@pytest.fixture
def creator(make_user):
    return make_user("creator")


@pytest.fixture
def stream(creator):
    return Stream.objects.create(creator=creator, title="test stream")


@pytest.fixture
def api():
    def _client(user=None):
        client = APIClient()
        if user is not None:
            token, _ = Token.objects.get_or_create(user=user)
            client.credentials(HTTP_AUTHORIZATION=f"Token {token.key}")
        return client

    return _client


def idem():
    """A fresh Idempotency-Key header."""
    return {"HTTP_IDEMPOTENCY_KEY": uuid.uuid4().hex}
