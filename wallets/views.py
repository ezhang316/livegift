from rest_framework import generics, status
from rest_framework.pagination import CursorPagination
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from core.idempotency import run_idempotent

from .models import Transaction
from .serializers import TopUpSerializer, TransactionSerializer, WalletSerializer
from .services import get_or_create_wallet, top_up


class WalletView(APIView):
    """GET /api/wallet/ — the caller's balance. Read straight from Postgres:
    balances are never cached, because a stale balance is a correctness bug."""

    def get(self, request):
        return Response(WalletSerializer(get_or_create_wallet(request.user)).data)


class LedgerPagination(CursorPagination):
    """Cursor (keyset) pagination: 'WHERE id < last_seen ORDER BY id DESC LIMIT n'.
    Cost stays constant on page 10,000, unlike OFFSET which scans every skipped row."""

    ordering = "-id"
    page_size = 50
    max_page_size = 200
    page_size_query_param = "page_size"


class TransactionListView(generics.ListAPIView):
    """GET /api/wallet/transactions/ — the caller's ledger, newest first."""

    serializer_class = TransactionSerializer
    pagination_class = LedgerPagination

    def get_queryset(self):
        # Always scope to the caller: never return another user's ledger.
        return Transaction.objects.filter(wallet__user=self.request.user)


class TopUpView(APIView):
    """POST /api/wallet/top-up/ {"amount": 500} with an Idempotency-Key header."""

    throttle_classes = [ScopedRateThrottle]
    throttle_scope = "topups"

    def post(self, request):
        serializer = TopUpSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)

        def operation():
            entry = top_up(user=request.user, amount=serializer.validated_data["amount"])
            return status.HTTP_201_CREATED, {
                "transaction_id": entry.id,
                "amount": entry.amount,
                "balance": entry.balance_after,
            }

        return run_idempotent(request, "top_up", operation)
