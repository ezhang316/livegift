from rest_framework import status
from rest_framework.exceptions import APIException
from rest_framework.views import exception_handler as drf_exception_handler


class DomainError(APIException):
    """Base class for business-rule failures, mapped to clean API errors."""

    status_code = status.HTTP_409_CONFLICT
    default_code = "conflict"


class InsufficientFunds(DomainError):
    default_detail = "Not enough coins for this gift."
    default_code = "insufficient_funds"


class StreamNotLive(DomainError):
    default_detail = "This stream is not live."
    default_code = "stream_not_live"


class CannotGiftSelf(DomainError):
    status_code = status.HTTP_400_BAD_REQUEST
    default_detail = "Creators can't send gifts to their own stream."
    default_code = "cannot_gift_self"


class IdempotencyKeyMissing(APIException):
    status_code = status.HTTP_400_BAD_REQUEST
    default_detail = "The Idempotency-Key header is required for this request."
    default_code = "idempotency_key_missing"


class IdempotencyKeyReused(APIException):
    status_code = status.HTTP_422_UNPROCESSABLE_ENTITY
    default_detail = "This Idempotency-Key was already used with a different request body."
    default_code = "idempotency_key_reused"


def exception_handler(exc, context):
    """DRF's handler, plus a stable error code and the request ID in every error."""
    response = drf_exception_handler(exc, context)
    if response is None:
        return None
    request = context.get("request")
    detail = response.data
    code = getattr(exc, "default_code", "error")
    if isinstance(exc, APIException):
        codes = exc.get_codes()
        if isinstance(codes, str):
            code = codes
    response.data = {
        "error": {
            "code": code,
            "detail": detail.get("detail", detail) if isinstance(detail, dict) else detail,
            "request_id": getattr(request, "request_id", None),
        }
    }
    return response
