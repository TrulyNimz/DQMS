# DQMS — Digital Queue Management System

DQMS is a multi-tenant, real-time queue management platform built for high-throughput service environments including hospitals, airports, and banks. It issues numbered tokens to customers, routes them through priority-scored queues, notifies staff at service counters via a live dashboard, and delivers SMS and WebSocket updates to customers as their turn approaches. The system is designed for operational resilience — no single infrastructure dependency failure blocks core queue operations.

---

## Architecture Overview

### Services

| Service | HTTP Port | gRPC Port | Description |
|---|---|---|---|
| Auth Service | :8081 | — | JWT login, OTP, token refresh, RBAC |
| Tenant Config Service | :8082 | — | Tenant / branch / queue / counter CRUD |
| Queue Engine | :8091 | — | Token lifecycle, Redis sorted-set queue, Kafka event producer |
| WebSocket Gateway | :8092 | — | Real-time push to staff dashboards and customer tracking pages |
| Priority Engine | :8083 | :9083 | Rule-based priority scoring (hospital triage, airport boarding, bank segment) |
| Notification Service | — | — | Kafka consumer → SMS via Africa's Talking / Twilio |

All services sit behind **Kong API Gateway** on port `:8000` (proxy) / `:8001` (admin).

> **Local dev note:** PostgreSQL runs on `:5433` (not 5432) to avoid conflicts with a local Postgres installation. Redis requires password `dqms_redis_secret` (set via `REDIS_PASSWORD` env var). See `.env.local` at repo root.

### Tech Stack

| Layer | Technology |
|---|---|
| Language | Go 1.22 |
| API Framework | chi v5 |
| Database | PostgreSQL 16 |
| Cache / Pub-Sub | Redis 7 |
| Message Broker | Apache Kafka |
| API Gateway | Kong 3.6 (DB-less declarative) |
| Inter-service RPC | gRPC (Priority Engine hot-path, 50 ms deadline + base-score fallback) |
| Frontend | React 18 + Vite + Tailwind CSS + Zustand |
| Container Runtime | Docker + Docker Compose |

### Communication Protocols

| Protocol | Used for | Rationale |
|---|---|---|
| **gRPC** | Queue Engine → Priority Engine | Score required before token is issued; typed contract, 50 ms deadline, base-score fallback on timeout |
| **Redis pub/sub** | Queue Engine → WebSocket Gateway | Sub-50 ms display updates; bypasses Kafka latency on the live path |
| **Kafka** (`qms.tokens`) | Queue Engine → Notification Service + all future consumers | Durable, replayable, decoupled; every Phase 2–5 service is a new consumer group |

---

## Local Development Setup

### Prerequisites

- Docker Desktop 4.x or later
- `make` (Git Bash / WSL on Windows, or native on macOS/Linux)
- Go 1.22+ (for running services outside Docker)
- Node.js 20+ and pnpm 9+ (for frontend apps)
- OpenSSL (for JWT key generation)

### First-time setup

```bash
# 1. Generate RSA key pair for JWT signing
make gen-jwt-keys
# Creates: .secrets/jwt_private.pem and .secrets/jwt_public.pem

# 2. Start infrastructure (Postgres :5433, Redis :6379, Kafka, Kong)
make dev-infra
# Wait ~15 seconds for containers to become healthy

# 3. Run all service migrations
make migrate-up

# 4. Seed demo data (hospital, bank, airport tenants + staff accounts)
make seed

# 5. Install frontend dependencies
pnpm install
```

### Smoke test (Phase 0 — auth)

```bash
curl -s -X POST http://localhost:8000/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@hospital.demo","password":"demo"}'
# Expected: JSON with accessToken field
```

### Smoke test (Phase 1 — queue)

```bash
# Source env vars (Postgres port, Redis password, service ports)
source .env.local

# Join a queue (use a seeded queueId from make seed output)
curl -s -X POST http://localhost:8091/v1/queues/<queueId>/join \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: <tenantId>" \
  -H "X-Branch-ID: <branchId>" \
  -d '{"channel":"WEB"}'
# Expected: 201 with token object (tokenNumber, priorityScore, estimatedWaitMinutes)
```

### Run individual services (hot reload via air)

```bash
make dev-auth          # auth-service        :8081
make dev-tenant        # tenant-config       :8082
make dev-priority      # priority-engine     :8083 (REST) + :9083 (gRPC)
make dev-queue         # queue-engine        :8091
make dev-websocket     # websocket-gateway   :8092
make dev-notification  # notification-service (Kafka consumer, no HTTP port)
make dev-customer      # customer-web PWA    :5174
```

### Run all services at once

```bash
make dev-backend   # starts all Go services
make dev-frontend  # starts all React apps
```

### Stop infrastructure

```bash
make infra-down
```

---

## Phase Status

| Phase | Scope | Status |
|---|---|---|
| **Phase 0** | Foundation: auth service, tenant config, infra, Kong, migrations, seed data, staff dashboard scaffold | **Complete** |
| **Phase 1** | Core Queue: Priority Engine (gRPC scoring), Queue Engine (token lifecycle), WebSocket Gateway (real-time push), Notification Service (SMS), Customer Web PWA | **Complete** |
| **Phase 2** | Kiosk App, Digital Signage, WhatsApp bot, Appointment Service | Planned |
| **Phase 3** | Supervisor Dashboard, Admin Portal, Analytics Pipeline (TimescaleDB) | Planned |
| **Phase 4** | Hardware integration (thermal printers, display boards), compliance (HIPAA / GDPR column encryption, pen test) | Planned |
| **Phase 5** | AI arrival forecasting, staffing recommendations, multi-region deployment, SLA reporting | Planned |

---

## Repository Structure

```
DQMS/
├── services/
│   ├── auth-service/           # Phase 0 — JWT auth, OTP, RBAC
│   ├── tenant-config-service/  # Phase 0 — Tenant/branch/queue/counter config
│   ├── queue-engine/           # Phase 1 — Token lifecycle + Redis queue state + Kafka producer
│   ├── priority-engine/        # Phase 1 — gRPC scoring engine + REST rule CRUD
│   ├── websocket-gateway/      # Phase 1 — Real-time WebSocket fan-out (staff + customer)
│   ├── notification-service/   # Phase 1 — Kafka consumer → SMS (Africa's Talking / Twilio)
│   └── ...                     # Phase 2–5 service scaffolds
├── apps/
│   ├── staff-dashboard/        # React — agent call-next dashboard (live API + WebSocket)
│   ├── customer-web/           # React PWA — anonymous + OTP queue join, live token tracking
│   └── ...                     # Kiosk, signage, admin, supervisor (Phase 2–3 scaffolds)
├── packages/
│   ├── api-client/             # TypeScript fetch wrappers + typed WebSocket client
│   ├── ui-components/          # Shared React components (TokenCard, PriorityBadge, EWTCountdown)
│   └── shared-types/           # Shared TypeScript types
├── e2e/
│   └── tests/                  # Playwright E2E tests (queue flow + cancel flow)
├── infra/
│   ├── docker/                 # Kong config, Postgres init SQL
│   ├── k8s/                    # Kubernetes manifests (Phase 4)
│   └── terraform/              # Cloud infrastructure (Phase 4)
├── scripts/
│   └── seed/                   # Demo data seeder (hospital, bank, airport tenants)
├── docs/
│   └── superpowers/
│       ├── specs/              # Design specs per phase
│       └── plans/              # Implementation plans per service
├── docker-compose.yml
└── Makefile
```

---

## Design Decisions

- **No single dependency blocks core operations.** Priority Engine unavailable → Queue Engine falls back to base score. Kafka down → Notification Service logs and retries. Redis pub/sub failure → WebSocket Gateway detects via ping and can fall back to polling.
- **Partition key = `branchId` on Kafka.** All events for a branch are ordered; future consumers (analytics, signage) get consistent per-branch streams.
- **`ZREVPOPMAX` atomicity.** Two agents calling call-next simultaneously never receive the same token — Redis sorted set pop is atomic.
- **Tenant isolation from day one.** All Redis keys prefixed `{tenantId}:`. PostgreSQL Row-Level Security will be enforced from Phase 4.
- **No-show enforcement via Redis keyspace expiry.** When a token is called, a TTL key is set. If the customer doesn't proceed within the grace period (default 3 min), the expired key fires a `NO_SHOW` transition with no polling.
- **Proto types shared via Go workspace replace directive.** `queue-engine` imports `priority-engine`'s generated proto types using `replace github.com/dqms/priority-engine => ../priority-engine` — no binary duplication, no sed patching of embedded descriptors.

---

## Testing

### Unit tests (no Docker required)

```bash
# Priority Engine — evaluator rule engine (7 tests)
cd services/priority-engine && go test ./internal/evaluator/... -v

# Queue Engine — state machine transitions (10 tests)
cd services/queue-engine && go test ./internal/service/... -v -run TestValidTransitions

# WebSocket Gateway — hub fan-out (3 tests)
cd services/websocket-gateway && go test ./internal/hub/... -v

# Notification Service — template engine (2 tests)
cd services/notification-service && go test ./internal/template/... -v
```

### Integration tests (requires `make dev-infra`)

```bash
# Priority Engine — full rule lifecycle (testcontainers)
cd services/priority-engine && go test -tags=integration ./internal/repository/... -v -timeout=60s

# Queue Engine — full token lifecycle (Postgres + Redis + Kafka)
cd services/queue-engine && go test -tags=integration ./... -v -timeout=30s
```

### E2E tests (requires all services running)

```bash
make dev-infra && make dev-backend && make dev-frontend

export TEST_QUEUE_ID=$(curl -s http://localhost:8091/v1/queues \
  -H "X-Tenant-ID: <id>" -H "X-Branch-ID: <id>" | jq -r '.data[0].id')

cd e2e && npx playwright test --reporter=list
```

---

## Seeded Demo Accounts

| Vertical | Email | Password | Role |
|---|---|---|---|
| Hospital | `admin@hospital.demo` | `demo` | TENANT_ADMIN |
| Hospital | `agent@hospital.demo` | `demo` | AGENT |
| Bank | `admin@bank.demo` | `demo` | TENANT_ADMIN |
| Airport | `admin@airport.demo` | `demo` | TENANT_ADMIN |
