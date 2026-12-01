from django.apps import AppConfig


class GiftingConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "gifting"

    def ready(self):
        from core.events import register_handler

        from .services import GIFT_TOPIC, apply_gift_events

        register_handler(GIFT_TOPIC, apply_gift_events)
