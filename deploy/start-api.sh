#!/bin/sh
set -e

if [ "${RUN_MIGRATIONS:-true}" = "true" ]; then
  python manage.py migrate --noinput
fi

WORKERS="${WEB_CONCURRENCY:-1}"
if [ "${FORGE_MODE:-distributed}" = "embedded" ]; then
  WORKERS=1
fi

exec uvicorn config.asgi:application \
  --host 0.0.0.0 \
  --port "${PORT:-8000}" \
  --workers "${WORKERS}" \
  --proxy-headers \
  --forwarded-allow-ips="*"
