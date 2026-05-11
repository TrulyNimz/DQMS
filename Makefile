.PHONY: help dev-infra dev-backend dev-frontend migrate seed lint test build clean

SERVICES := auth-service tenant-config-service queue-engine priority-engine \
            notification-service appointment-service signage-service \
            analytics-service integration-service hardware-service

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-25s\033[0m %s\n", $$1, $$2}'

# ─── Infrastructure ──────────────────────────────────────────────────────────

dev-infra: ## Start infrastructure services (postgres, redis, kafka, kong)
	docker compose up -d postgres redis zookeeper kafka kafka-init kong virtual-printer

infra-down: ## Stop infrastructure services
	docker compose down

infra-logs: ## Tail all infra logs
	docker compose logs -f postgres redis kafka kong

# ─── Backend Development ─────────────────────────────────────────────────────

dev-backend: ## Start all backend services with hot reload (requires air)
	@for svc in $(SERVICES); do \
		echo "Starting $$svc..."; \
		(cd services/$$svc && air &); \
	done

dev-auth: ## Start auth-service with hot reload
	cd services/auth-service && air

dev-tenant: ## Start tenant-config-service with hot reload
	cd services/tenant-config-service && air

dev-queue: ## Start queue-engine with hot reload
	cd services/queue-engine && air

dev-priority: ## Start priority-engine with hot reload
	cd services/priority-engine && air

dev-websocket: ## Start websocket-gateway with hot reload
	cd services/websocket-gateway && air

dev-notification: ## Start notification-service with hot reload
	cd services/notification-service && air

dev-customer: ## Start customer web app
	cd apps/customer-web && pnpm dev

# ─── Database Migrations ─────────────────────────────────────────────────────

migrate-up: ## Run all pending migrations
	@for svc in $(SERVICES); do \
		if [ -d "services/$$svc/migrations" ] && [ "$$(ls -A services/$$svc/migrations 2>/dev/null)" ]; then \
			echo "Migrating $$svc..."; \
			cd services/$$svc && go run ./cmd/migrate up && cd ../..; \
		fi \
	done

migrate-down: ## Roll back the last migration for a service (SERVICE=auth-service)
	cd services/$(SERVICE) && go run ./cmd/migrate down 1

migrate-create: ## Create a new migration (SERVICE=auth-service NAME=add_users)
	migrate create -ext sql -dir services/$(SERVICE)/migrations -seq $(NAME)

# ─── Frontend ────────────────────────────────────────────────────────────────

dev-frontend: ## Start all frontend apps in parallel
	pnpm -r --parallel dev

install: ## Install all frontend dependencies
	pnpm install

# ─── Seed Data ───────────────────────────────────────────────────────────────

seed: ## Seed demo data (hospital + bank + airport tenants)
	go run ./scripts/seed/main.go

seed-reset: ## Drop and re-seed all demo data
	go run ./scripts/seed/main.go --reset

# ─── Quality ─────────────────────────────────────────────────────────────────

lint: ## Lint Go code (all services)
	@for svc in $(SERVICES); do \
		echo "Linting $$svc..."; \
		cd services/$$svc && golangci-lint run ./... && cd ../..; \
	done

lint-frontend: ## Lint frontend apps
	pnpm -r lint

test: ## Run all Go tests
	@for svc in $(SERVICES); do \
		echo "Testing $$svc..."; \
		cd services/$$svc && go test -race -cover ./... && cd ../..; \
	done

test-frontend: ## Run all frontend tests
	pnpm -r test

# ─── Build ───────────────────────────────────────────────────────────────────

build: ## Build all Docker images
	@for svc in $(SERVICES); do \
		echo "Building $$svc..."; \
		docker build -t dqms-$$svc:dev services/$$svc; \
	done

build-frontend: ## Build all frontend apps
	pnpm -r build

# ─── Keys & Secrets ──────────────────────────────────────────────────────────

gen-jwt-keys: ## Generate RSA key pair for JWT signing
	@mkdir -p .secrets
	openssl genrsa -out .secrets/jwt_private.pem 4096
	openssl rsa -in .secrets/jwt_private.pem -pubout -out .secrets/jwt_public.pem
	@echo "Keys written to .secrets/"

# ─── Cleanup ─────────────────────────────────────────────────────────────────

clean: ## Remove build artifacts
	@for svc in $(SERVICES); do \
		rm -f services/$$svc/bin/server services/$$svc/bin/migrate; \
	done
	pnpm -r clean 2>/dev/null || true

clean-all: ## Remove all containers, volumes, and build artifacts
	docker compose down -v --remove-orphans
	$(MAKE) clean
