from django.contrib.auth import get_user_model
from django.utils import timezone
from rest_framework import generics, mixins, permissions, status, viewsets
from rest_framework.decorators import action
from rest_framework.exceptions import NotFound, PermissionDenied, ValidationError
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from core.idempotency import run_idempotent

from . import leaderboard
from .models import Gift, Stream
from .serializers import GiftSerializer, SendGiftSerializer, StreamSerializer
from .services import UNITS_PER_COIN, earnings_units, send_gift

User = get_user_model()


class GiftCatalogView(generics.ListAPIView):
    """GET /api/gifts/ — the gifts you can send."""

    queryset = Gift.objects.filter(active=True)
    serializer_class = GiftSerializer
    pagination_class = None


class StreamViewSet(
    mixins.CreateModelMixin, mixins.RetrieveModelMixin, mixins.ListModelMixin, viewsets.GenericViewSet
):
    """
    GET  /api/streams/                    live streams
    POST /api/streams/                    go live {"title": "..."}
    GET  /api/streams/{id}/
    POST /api/streams/{id}/end/           creator ends the stream
    POST /api/streams/{id}/gifts/         send a gift (Idempotency-Key required)
    GET  /api/streams/{id}/leaderboard/   top gifters
    """

    serializer_class = StreamSerializer

    def get_queryset(self):
        qs = Stream.objects.select_related("creator").order_by("-started_at")
        if self.action == "list":
            qs = qs.filter(is_live=True)
        return qs

    def get_throttles(self):
        # Only the money-moving endpoint is rate limited per user.
        if self.action == "gifts":
            self.throttle_scope = "gifts"
            return [ScopedRateThrottle()]
        return super().get_throttles()

    def perform_create(self, serializer):
        serializer.save(creator=self.request.user)

    @action(detail=True, methods=["post"])
    def end(self, request, pk=None):
        stream = self.get_object()
        if stream.creator_id != request.user.pk:
            raise PermissionDenied("Only the creator can end this stream.")
        if stream.is_live:
            stream.is_live = False
            stream.ended_at = timezone.now()
            stream.save(update_fields=["is_live", "ended_at"])
        return Response(StreamSerializer(stream).data)

    @action(detail=True, methods=["post"])
    def gifts(self, request, pk=None):
        serializer = SendGiftSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        def operation():
            try:
                event, balance = send_gift(
                    sender=request.user,
                    stream_id=pk,
                    gift_code=data["gift"],
                    quantity=data["quantity"],
                )
            except Stream.DoesNotExist:
                raise NotFound("Stream not found.") from None
            except Gift.DoesNotExist:
                raise ValidationError({"gift": "Unknown gift."}) from None
            return status.HTTP_201_CREATED, {
                "gift_event_id": str(event.id),
                "gift": data["gift"],
                "quantity": event.quantity,
                "coins": event.coins,
                "balance": balance,
            }

        return run_idempotent(request, "send_gift", operation)

    @action(detail=True, methods=["get"], permission_classes=[permissions.AllowAny])
    def leaderboard(self, request, pk=None):
        try:
            limit = max(1, min(int(request.query_params.get("limit", 10)), 100))
        except ValueError:
            raise ValidationError({"limit": "Must be an integer."}) from None
        rows = leaderboard.top(pk, limit)
        # One query for all usernames, not one per row (the N+1 problem).
        users = User.objects.in_bulk([uid for uid, _ in rows])
        return Response(
            [
                {"rank": i, "user": users[uid].username if uid in users else None, "coins": coins}
                for i, (uid, coins) in enumerate(rows, start=1)
            ]
        )


class CreatorEarningsView(APIView):
    """GET /api/creator/earnings/ — the caller's earnings across all shards."""

    def get(self, request):
        units = earnings_units(request.user.pk)
        return Response({"units": units, "coins": units / UNITS_PER_COIN})
