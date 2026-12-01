"""Idempotency keys for mutating endpoints.

Clients send `Idempotency-Key: <uuid>` on POSTs that move money. If the same
key arrives again (a retry after a timeout, a double tap), we return the
original response instead of charging twice.

How it stays correct under concurrency:
  1. In one DB transaction, INSERT the key row, run the operation, store the
     response on the key row, COMMIT.
  2. A concurrent request with the same key tries to INSERT the same
     (user, key). Postgres makes it wait on the unique index until the first
     transaction finishes, then raises a unique violation.
  3. The second request then reads the stored response and replays it.

Failed operations (e.g. insufficient funds) raise, roll the transaction back
and leave no key behind, so the client can fix the problem and retry with
the same key.
"""

import hashlib
import json

from django.db import IntegrityError, transaction
from rest_framework.response import Response

from .exceptions import IdempotencyKeyMissing, IdempotencyKeyReused
from .models import IdempotencyKey

HEADER = "Idempotency-Key"
MAX_KEY_LENGTH = 255


def _request_hash(scope, data):
    canonical = json.dumps({"scope": scope, "data": data}, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def run_idempotent(request, scope, operation):
    """Run `operation()` at most once per (user, Idempotency-Key).

    `operation` must do all its database work through the default connection;
    it runs inside the same transaction as the key insert. It returns
    (status_code, body_dict).
    """
    key = request.headers.get(HEADER, "").strip()
    if not key or len(key) > MAX_KEY_LENGTH:
        raise IdempotencyKeyMissing()

    request_hash = _request_hash(scope, request.data)

    with transaction.atomic():
        try:
            # Savepoint, so a unique violation doesn't poison the outer transaction.
            with transaction.atomic():
                record = IdempotencyKey.objects.create(
                    user=request.user, key=key, scope=scope, request_hash=request_hash
                )
        except IntegrityError:
            record = IdempotencyKey.objects.get(user=request.user, key=key)
            if record.request_hash != request_hash:
                raise IdempotencyKeyReused() from None
            replay = Response(record.response_body, status=record.response_status)
            replay["Idempotent-Replayed"] = "true"
            return replay

        status_code, body = operation()
        record.response_status = status_code
        record.response_body = body
        record.save(update_fields=["response_status", "response_body"])

    return Response(body, status=status_code)
