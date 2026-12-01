import uuid

from django.conf import settings
from django.db import models


class IdempotencyKey(models.Model):
    """Remembers the result of a mutating request so a retry can't repeat it.

    The row is inserted in the same database transaction as the operation it
    protects. A concurrent duplicate blocks on the unique index until the first
    request commits, then sees the stored response instead of running again.
    """

    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    key = models.CharField(max_length=255)
    scope = models.CharField(max_length=50)  # e.g. "send_gift", "top_up"
    request_hash = models.CharField(max_length=64)  # sha256 of scope + body
    response_status = models.PositiveSmallIntegerField(null=True)
    response_body = models.JSONField(null=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "key"], name="idempotency_key_unique_per_user")
        ]
        indexes = [models.Index(fields=["created_at"])]  # for TTL cleanup

    def __str__(self):
        return f"{self.scope}:{self.key}"


class OutboxEvent(models.Model):
    """Transactional outbox.

    Written in the same transaction as the state change it describes, then
    published by the relay. This avoids the dual-write problem: we never commit
    the database change without the event, or publish an event for a change
    that rolled back.
    """

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    topic = models.CharField(max_length=100)
    payload = models.JSONField()
    created_at = models.DateTimeField(auto_now_add=True)
    published_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        indexes = [
            # Partial index: the relay only ever scans unpublished rows, so the
            # index stays small no matter how big the table grows.
            models.Index(
                fields=["created_at"],
                name="outbox_unpublished_idx",
                condition=models.Q(published_at__isnull=True),
            )
        ]

    def __str__(self):
        return f"{self.topic} {self.id}"
