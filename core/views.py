from django.contrib.auth import get_user_model
from django.contrib.auth.password_validation import validate_password
from django.db import connection, transaction
from django.http import HttpResponse, JsonResponse
from rest_framework import permissions, serializers, status
from rest_framework.authtoken.models import Token
from rest_framework.response import Response
from rest_framework.views import APIView

from gifting import leaderboard
from wallets.services import get_or_create_wallet

from .metrics import render

User = get_user_model()


class RegisterSerializer(serializers.Serializer):
    username = serializers.CharField(max_length=150)
    password = serializers.CharField(write_only=True, validators=[validate_password])

    def validate_username(self, value):
        if User.objects.filter(username=value).exists():
            raise serializers.ValidationError("Username taken.")
        return value


class RegisterView(APIView):
    """POST /api/auth/register/ — create a user and wallet, return an API token."""

    permission_classes = [permissions.AllowAny]
    authentication_classes = []

    def post(self, request):
        serializer = RegisterSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        with transaction.atomic():
            user = User.objects.create_user(**serializer.validated_data)
            get_or_create_wallet(user)
            token = Token.objects.create(user=user)
        return Response({"username": user.username, "token": token.key}, status=status.HTTP_201_CREATED)


def healthz(request):
    """Liveness/readiness: can we reach Postgres and Redis?"""
    checks = {}
    try:
        with connection.cursor() as cur:
            cur.execute("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc.__class__.__name__}"
    try:
        leaderboard.client().ping()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {exc.__class__.__name__}"
    healthy = all(v == "ok" for v in checks.values())
    return JsonResponse({"status": "ok" if healthy else "degraded", **checks}, status=200 if healthy else 503)


def metrics(request):
    """Prometheus scrape endpoint. In production, expose only on the internal network."""
    body, content_type = render()
    return HttpResponse(body, content_type=content_type)
