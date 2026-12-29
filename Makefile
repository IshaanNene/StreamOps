.PHONY: up down generate test test-integration test-pipelines site
TEST_STACK = docker compose -f deploy/test/compose.yaml

up: ## Build and start the stack
	docker compose up -d --build

down: ## Stop the stack and keep its data
	docker compose down

generate: ## Regenerate Go and TypeScript types from spec/openapi.yaml
	cd control-plane && go tool oapi-codegen -config internal/api/oapi.yaml ../spec/openapi.yaml
	cd console && pnpm generate

test: ## Unit tests and type checks. Use make -j4 test to run them in parallel
test: test-control-plane test-generator test-jobs test-console test-site
.PHONY: test-control-plane test-generator test-jobs test-console test-site
test-control-plane:
	cd control-plane && go vet ./... && go test -race ./...
test-generator:
	cd generator && go vet ./... && go test -race ./...
test-jobs:
	cd jobs && ./gradlew --quiet test
test-console:
	cd console && pnpm typecheck && pnpm test
test-site:
	cd site && pnpm typecheck && pnpm build && pnpm test

test-integration: ## Tests against a throwaway Kafka and PostgreSQL
	$(TEST_STACK) up -d --wait
	cd control-plane && go test -race -count=1 -tags integration ./internal/integration/

test-pipelines: ## Kills parts of the running stack and checks that no order is lost
	docker compose up -d --build --wait
	python3 deploy/test/pipelines.py
	python3 deploy/test/replay.py

site: ## Run the marketing site at http://localhost:3001
	cd site && pnpm install && pnpm dev
