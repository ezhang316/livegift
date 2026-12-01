from django.contrib import admin
from django.urls import include, path
from rest_framework.authtoken.views import obtain_auth_token
from rest_framework.routers import DefaultRouter

from core.views import RegisterView, healthz, metrics
from gifting.views import CreatorEarningsView, GiftCatalogView, StreamViewSet
from wallets.views import TopUpView, TransactionListView, WalletView

router = DefaultRouter()
router.register("streams", StreamViewSet, basename="stream")

api = [
    path("auth/register/", RegisterView.as_view(), name="register"),
    path("auth/token/", obtain_auth_token, name="token"),
    path("wallet/", WalletView.as_view(), name="wallet"),
    path("wallet/transactions/", TransactionListView.as_view(), name="transactions"),
    path("wallet/top-up/", TopUpView.as_view(), name="top-up"),
    path("gifts/", GiftCatalogView.as_view(), name="gifts"),
    path("creator/earnings/", CreatorEarningsView.as_view(), name="earnings"),
    path("", include(router.urls)),
]

urlpatterns = [
    path("admin/", admin.site.urls),
    path("api/", include(api)),
    path("healthz", healthz, name="healthz"),
    path("metrics", metrics, name="metrics"),
]
