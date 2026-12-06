.PHONY: up down test lint worker chaos load

COMPOSE ?= docker compose

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

test:
	$(COMPOSE) exec -T api pytest

lint:
	$(COMPOSE) exec -T api ruff check .
	$(COMPOSE) exec -T api ruff format --check .
	$(COMPOSE) exec -T api mypy .
	cd dashboard && npm run lint && npm run format:check

worker:
	$(COMPOSE) exec -T api python manage.py forge_worker --queues default,emails,critical --concurrency 4

chaos:
	$(COMPOSE) exec -T api pytest tests/chaos/ -m chaos -v -s
	$(COMPOSE) exec -T api python /app/tests/chaos/db_outage_probe.py --prepare
	$(COMPOSE) pause db
	$(COMPOSE) exec -T api python /app/tests/chaos/db_outage_probe.py --during-outage --seconds 30
	$(COMPOSE) unpause db
	$(COMPOSE) exec -T api python /app/tests/chaos/db_outage_probe.py --verify-recovery

load:
	$(COMPOSE) exec -T api locust -f /loadtest/locustfile.py --headless -u 8 -r 4 -t 15s --host http://127.0.0.1:8000
