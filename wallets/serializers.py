from rest_framework import serializers

from .models import Transaction, Wallet
from .services import MAX_TOP_UP


class WalletSerializer(serializers.ModelSerializer):
    class Meta:
        model = Wallet
        fields = ["balance", "updated_at"]


class TransactionSerializer(serializers.ModelSerializer):
    class Meta:
        model = Transaction
        fields = ["id", "kind", "amount", "balance_after", "reference", "created_at"]


class TopUpSerializer(serializers.Serializer):
    amount = serializers.IntegerField(min_value=1, max_value=MAX_TOP_UP)
