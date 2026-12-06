FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY backend/pyproject.toml /app/pyproject.toml
COPY backend/ /app/

RUN pip install --upgrade pip \
    && pip install --no-cache-dir -e ".[dev,loadtest]" \
    && groupadd --system taskforge \
    && useradd --system --gid taskforge --create-home taskforge \
    && chown -R taskforge:taskforge /app

USER taskforge

EXPOSE 8000

CMD ["uvicorn", "config.asgi:application", "--host", "0.0.0.0", "--port", "8000"]
