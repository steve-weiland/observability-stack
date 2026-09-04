.DEFAULT_GOAL := help

COMPOSE ?= docker compose

.PHONY: help up stop down logs rebuild seed lossy poison smoke test rules-test showcase showcase-long \
	db psql-count ps dlq-counts peek-dlq-raw peek-dlq-enriched \
	purge-dlq-raw purge-dlq-enriched purge-dlq-all

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-12s %s\n", $$1, $$2}'

up: ## Bring the whole V1 stack up (compose build + up -d)
	$(COMPOSE) up -d --build

stop: ## Stop the stack, KEEP volumes (Prometheus history + Postgres rows)
	$(COMPOSE) down --remove-orphans

down: ## Tear it all down — containers AND volumes (metric history included)
	$(COMPOSE) down --volumes --remove-orphans

logs: ## Tail logs from app services only
	$(COMPOSE) logs -f intake-api enrichment-api enricher persister

ps: ## List running services
	$(COMPOSE) ps

rebuild: ## Rebuild + restart only the four Go services
	$(COMPOSE) up -d --build intake-api enrichment-api enricher persister

seed: ## POST 30 events at 1 req/s (Q15)
	@./chaos/seed.sh

lossy: ## F4: publish 10 malformed bodies to enriched-events (nack-drops)
	@./chaos/lossy.sh

poison: ## F5: publish a malformed body to raw-events
	@./chaos/poison.sh

test: rules-test ## Full test gate: promtool rules tests + go test
	go test ./...

smoke: ## End-to-end gate over the running stack (make up first)
	@./chaos/smoke.sh

rules-test: ## promtool unit tests for the SLO recording + alert rules
	@docker run --rm -v $(PWD)/deploy:/deploy:ro --entrypoint /bin/promtool \
		prom/prometheus:v3.11.3 test rules /deploy/prometheus-rules-test.yml

showcase: ## V3: drive 5 min of demo traffic — every panel does something
	@./chaos/showcase.sh

showcase-long: ## V3: 30 min variant of showcase
	@DURATION_S=1800 ./chaos/showcase.sh

db: ## psql shell into Postgres
	$(COMPOSE) exec postgres psql -U obs -d obs

psql-count: ## SELECT count(*) FROM events
	$(COMPOSE) exec -T postgres psql -U obs -d obs -c 'SELECT count(*) FROM events;'

# ─── DLQ management (V3 PR 11) ───────────────────────────────────────────
# rabbitmqadmin's `get` with ackmode=ack_requeue_true is a non-destructive
# peek — the broker requeues the messages we read.

dlq-counts: ## Show depth of both DLQs
	@$(COMPOSE) exec -T rabbitmq rabbitmqctl list_queues name messages 2>/dev/null \
		| awk '$$1 ~ /\.dlq$$/ { printf "  %-24s %s\n", $$1, $$2 }'

peek-dlq-raw: ## Peek (non-destructive) at up to 5 messages on raw-events.dlq
	@$(COMPOSE) exec -T rabbitmq rabbitmqadmin -u guest -p guest \
		get queue=raw-events.dlq count=5 ackmode=ack_requeue_true

peek-dlq-enriched: ## Peek (non-destructive) at up to 5 messages on enriched-events.dlq
	@$(COMPOSE) exec -T rabbitmq rabbitmqadmin -u guest -p guest \
		get queue=enriched-events.dlq count=5 ackmode=ack_requeue_true

purge-dlq-raw: ## DESTRUCTIVE — drop all messages on raw-events.dlq
	@$(COMPOSE) exec -T rabbitmq rabbitmqctl purge_queue raw-events.dlq

purge-dlq-enriched: ## DESTRUCTIVE — drop all messages on enriched-events.dlq
	@$(COMPOSE) exec -T rabbitmq rabbitmqctl purge_queue enriched-events.dlq

purge-dlq-all: purge-dlq-raw purge-dlq-enriched ## DESTRUCTIVE — purge both DLQs
