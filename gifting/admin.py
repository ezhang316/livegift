from django.contrib import admin

from .models import CreatorEarnings, Gift, GiftEvent, Stream


@admin.register(Gift)
class GiftAdmin(admin.ModelAdmin):
    list_display = ("code", "name", "price_coins", "active")


@admin.register(Stream)
class StreamAdmin(admin.ModelAdmin):
    list_display = ("id", "title", "creator", "is_live", "started_at")
    list_filter = ("is_live",)


@admin.register(GiftEvent)
class GiftEventAdmin(admin.ModelAdmin):
    list_display = ("id", "sender", "creator", "stream", "gift", "quantity", "coins", "created_at")
    list_select_related = ("sender", "creator", "stream", "gift")


@admin.register(CreatorEarnings)
class CreatorEarningsAdmin(admin.ModelAdmin):
    list_display = ("creator", "shard", "units", "updated_at")
