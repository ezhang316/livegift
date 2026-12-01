from rest_framework import serializers

from .models import Gift, Stream
from .services import MAX_QUANTITY


class GiftSerializer(serializers.ModelSerializer):
    class Meta:
        model = Gift
        fields = ["code", "name", "price_coins"]


class StreamSerializer(serializers.ModelSerializer):
    creator = serializers.CharField(source="creator.username", read_only=True)

    class Meta:
        model = Stream
        fields = ["id", "title", "creator", "is_live", "started_at", "ended_at"]
        read_only_fields = ["is_live", "started_at", "ended_at"]


class SendGiftSerializer(serializers.Serializer):
    gift = serializers.SlugField()
    quantity = serializers.IntegerField(min_value=1, max_value=MAX_QUANTITY, default=1)
