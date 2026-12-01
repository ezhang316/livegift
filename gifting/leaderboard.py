"""Per-stream gift leaderboard in a Redis sorted set.

Key: lb:stream:<stream_id>   member: sender user ID   score: coins gifted

Redis is a *derived view*, not the source of truth. GiftEvent rows in
Postgres are. If Redis loses data, or an increment is missed because the
worker crashed between the DB commit and the Redis write, `rebuild()`
recomputes the board from Postgres.
"""

from functools import lru_cache

import redis
from django.conf import settings
from django.db.models import Sum

KEY = "lb:stream:{}"
TTL_SECONDS = 7 * 24 * 3600  # boards for ended streams expire on their own


@lru_cache(maxsize=1)
def client():
    return redis.Redis.from_url(settings.REDIS_URL)


def record(increments):
    """Apply [(stream_id, sender_id, coins), ...] in one round trip."""
    if not increments:
        return
    pipe = client().pipeline(transaction=False)
    for stream_id, sender_id, coins in increments:
        key = KEY.format(stream_id)
        pipe.zincrby(key, coins, sender_id)
        pipe.expire(key, TTL_SECONDS)
    pipe.execute()


def top(stream_id, limit=10):
    """[(sender_id, coins), ...] highest first. O(log N + limit)."""
    rows = client().zrevrange(KEY.format(stream_id), 0, limit - 1, withscores=True)
    return [(int(member), int(score)) for member, score in rows]


def rebuild(stream_id):
    """Recompute a stream's board from Postgres and swap it in atomically."""
    from .models import GiftEvent

    totals = GiftEvent.objects.filter(stream_id=stream_id).values("sender_id").annotate(total=Sum("coins"))
    key = KEY.format(stream_id)
    tmp = f"{key}:rebuild"
    pipe = client().pipeline(transaction=True)
    pipe.delete(tmp)
    mapping = {row["sender_id"]: row["total"] for row in totals}
    if mapping:
        pipe.zadd(tmp, mapping)
        pipe.rename(tmp, key)  # atomic swap: readers never see a half-built board
        pipe.expire(key, TTL_SECONDS)
    else:
        pipe.delete(key)
    pipe.execute()
    return len(mapping)
