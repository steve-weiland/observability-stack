.DEFAULT_GOAL := help

COMPOSE ?= docker compose

.PHONY: help up down logs rebuild seed lossy poison showcase showcase-long db psql ps

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-12s %s\n", $$1, $$2}'

up: ## Bring the whole V1 stack up (compose build + up -d)
	$(COMPOSE) up -d --build

down: ## Tear it all down (containers + volumes)
	$(COMPOSE) down --volumes --remove-orphans

logs: ## Tail logs from app services only
	$(COMPOSE) logs -f intake-api enrichment-api enricher persister

ps: ## List running services
	$(COMPOSE) ps

rebuild: ## Rebuild + restart only the four Go services
	$(COMPOSE) up -d --build intake-api enrichment-api enricher persister

seed: ## POST 30 events at 1 req/s (Q15)
	@./chaos/seed.sh

lossy: ## F4: drop every 10th enriched message
	@./chaos/lossy.sh

poison: ## F5: publish a malformed body to raw-events
	@./chaos/poison.sh

showcase: ## V3: drive 5 min of demo traffic — every panel does something
	@./chaos/showcase.sh

showcase-long: ## V3: 30 min variant of showcase
	@DURATION_S=1800 ./chaos/showcase.sh

db: ## psql shell into Postgres
	$(COMPOSE) exec postgres psql -U obs -d obs

psql-count: ## SELECT count(*) FROM events
	$(COMPOSE) exec -T postgres psql -U obs -d obs -c 'SELECT count(*) FROM events;'
