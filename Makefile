.PHONY: up down test lint worker load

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
	@echo "TaskForge worker management command will be implemented in Phase 3.3."

load:
	@echo "Locust load tests will be implemented in Phase 7.3."
