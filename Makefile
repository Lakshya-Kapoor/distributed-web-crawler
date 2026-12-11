SHELL := /bin/bash
COMPOSE := docker compose -f deploy/compose/docker-compose.yml --env-file .env
PY_SERVICES := api scheduler worker testsite

.PHONY: help env up down clean logs ps build test unit-test itest frontend-test fmt-check

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-14s %s\n", $$1, $$2}'

env: ## Create .env from .env.example if missing
	@test -f .env || cp .env.example .env

up: env ## Build and start the local stack (dashboard on http://localhost:3000)
	$(COMPOSE) up -d --build

down: ## Stop the local stack (keeps data)
	$(COMPOSE) down

clean: ## Stop the local stack and delete its volumes
	$(COMPOSE) --profile test down -v --remove-orphans

logs: ## Follow logs of all services
	$(COMPOSE) logs -f --tail=100

ps: ## List containers
	$(COMPOSE) ps -a

build: env ## Build all images
	$(COMPOSE) build

unit-test: ## Run every unit test suite inside its Docker test stage
	docker build -q -f libs/common/Dockerfile --target test . >/dev/null && echo "common: ok"
	@for s in $(PY_SERVICES) frontend; do \
	  docker build -q -f services/$$s/Dockerfile --target test . >/dev/null && echo "$$s: ok" || exit 1; \
	done

itest: env ## Run integration tests against the running local stack
	mkdir -p reports
	$(COMPOSE) --profile test run --rm --build --user "$$(id -u):$$(id -g)" -v $(CURDIR)/reports:/reports itest

test: unit-test itest ## Unit + integration tests
