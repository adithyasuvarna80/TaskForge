"""API URL routing for TaskForge v1 endpoints."""

from __future__ import annotations

from django.urls import URLPattern, path

from api.views import (
    APIKeyListCreateView,
    APIKeyRevokeView,
    JobBulkCreateView,
    JobDetailView,
    JobListCreateView,
    QueueListView,
    TaskForgeTokenObtainPairView,
    TaskForgeTokenRefreshView,
)

urlpatterns: list[URLPattern] = [
    path("v1/jobs", JobListCreateView.as_view(), name="jobs-list-create"),
    path("v1/jobs/bulk", JobBulkCreateView.as_view(), name="jobs-bulk-create"),
    path("v1/jobs/<str:job_id>", JobDetailView.as_view(), name="jobs-detail"),
    path("v1/queues", QueueListView.as_view(), name="queues-list"),
    path("v1/auth/login", TaskForgeTokenObtainPairView.as_view(), name="auth-login"),
    path("v1/auth/refresh", TaskForgeTokenRefreshView.as_view(), name="auth-refresh"),
    path("v1/api-keys", APIKeyListCreateView.as_view(), name="api-keys-list-create"),
    path("v1/api-keys/<str:key_id>/revoke", APIKeyRevokeView.as_view(), name="api-keys-revoke"),
]
