"""Root URL configuration for TaskForge."""

from __future__ import annotations

from django.contrib import admin
from django.urls import include, path

from api.views import healthz, metrics_view, readyz

urlpatterns = [
    path("healthz", healthz, name="healthz"),
    path("readyz", readyz, name="readyz"),
    path("metrics", metrics_view, name="metrics"),
    path("api/", include("api.urls")),
    path("admin/", admin.site.urls),
]
