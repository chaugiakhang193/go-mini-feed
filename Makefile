COMPOSE := docker compose -f deployments/docker-compose.yml

.PHONY: help up down ps logs smoke config gateway processor consumer sim fmt vet test race itest

help: ## List available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-9s %s\n", $$1, $$2}'

up: ## Start RabbitMQ and Redis, wait until healthy
	$(COMPOSE) up -d --wait

down: ## Stop and remove the containers and their volumes
	$(COMPOSE) down -v

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Follow container logs
	$(COMPOSE) logs -f

smoke: ## Check vhosts, the dev user and Redis in the running stack
	$(COMPOSE) exec -T rabbitmq rabbitmqctl -q list_vhosts
	$(COMPOSE) exec -T rabbitmq rabbitmqctl -q list_user_permissions lab
	$(COMPOSE) exec -T rabbitmq rabbitmqctl -q authenticate_user lab lab
	$(COMPOSE) exec -T redis redis-cli ping

config: ## Load and print the gateway configuration
	go run ./cmd/feed-gateway -print-config

gateway: ## Receive the multicast groups and publish them to RabbitMQ (needs make up; Ctrl+C stops)
	go run ./cmd/feed-gateway

processor: ## Decode the raw messages of RabbitMQ (needs make up; Ctrl+C stops)
	go run ./cmd/feed-processor

consumer: ## Pass the trades on to a Redis channel (needs make up; Ctrl+C stops)
	go run ./cmd/feed-consumer

sim: ## Send simulated market data to the multicast groups (Ctrl+C stops)
	go run ./cmd/feed-sim -scenario stream

fmt: ## Format all Go code
	go fmt ./...

vet: ## Run go vet
	go vet ./...

test: ## Run unit tests
	go test ./...

race: ## Run unit tests with the race detector (never cached)
	go test -race -count=1 ./...

itest: ## Run the integration tests, then one tick through all four programs (needs make up)
	RABBITMQ_INTEGRATION=1 go test -race -count=1 -run Integration ./internal/broker/...
	RABBITMQ_INTEGRATION=1 go test -race -count=1 -run Integration ./test/pipeline
