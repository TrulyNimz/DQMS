# DQMS — Digital Queue Management System

DQMS is a multi-tenant, real-time queue management platform built for high-throughput service environments including hospitals, airports, and banks. It issues numbered tokens to customers, routes them through priority-scored queues, notifies staff at service counters via a live dashboard, and delivers SMS and WebSocket updates to customers as their turn approaches. The system is designed for operational resilience — no single infrastructure dependency failure blocks core queue operations.

---

## Architecture Overview

### Phase 1 Services

| Service | REST Port | gRPC Port | Description |
|---|---|---|---|
| Queue Engine | :8081 | — | Token lifecycle, Redis queue state, Kafka event production |
| WebSocket Gateway | :8082 | — | Real-time push to staff dashboards and customer tracking pages |
| Priority Engine | :8083 | :9083 | Rule-based priority scoring (hospital triage, airport boarding, bank segment) |
| Notification Service | :8084 | — | Kafka consumer → SMS via Africa's Talking / Twilio |

All services sit behind **Kong API Gateway** on port `:8000` (proxy) / `:8001` (admin).

### Tech Stack

| Layer | Technology |
|---|---|
| Language | Go 1.22 |
| API Framework | chi v5 |
| Database | PostgreSQL 16 (TimescaleDB extension) |
| Cache / Pub-Sub | Redis 7 |
| Message Broker | Kafka (Confluent Platform 7.6) |
| Service Mesh | Kong 3.6 (declarative, DB-less) |
| Inter-service RPC | gRPC (Priority Engine hot-path) |
| Frontend | React 18 + Vite + Tailwind + Zustand |
| Observability | Prometheus + Grafana + Loki + Tempo |
| Container Runtime | Docker + Docker Compose |

### Communication Protocols

| Protocol | Used for | Rationale |
|---|---|---|
| **gRPC** | Queue Engine → Priority Engine | Score required before token is issued; typed contract, built-in health probes |
| **Redis pub/sub** | Queue Engine → WebSocket Gateway | Sub-50ms display updates; bypasses Kafka latency on the live display path |
| **Kafka** | Queue Engine → all downstream consumers | Durable, replayable, decoupled; every Phase 2–5 service is a new consumer group |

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

# 2. Start infrastructure (Postgres, Redis, Kafka, Kong)
make dev-infra
# Wait ~15 seconds for containers to become healthy

# 3. Run all service migrations
make migrate-up

# 4. Seed demo data (hospital, bank, airport tenants)
make seed

# 5. (Optional) Install frontend dependencies
make install
```

### Smoke test

```bash
curl -s -X POST http://localhost:8000/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@hospital.demo","password":"demo"}'
# Expected: JSON response with accessToken field
```

### Start backend services (development, with hot reload)

```bash
# All services
make dev-backend

# Individual services
make dev-auth    # auth-service on :8081
make dev-tenant  # tenant-config-service on :8082
make dev-queue   # queue-engine (Phase 1)
```

### Stop infrastructure

```bash
make infra-down
```

---

## Service Map

| Service | Port | Description |
|---|---|---|
| Kong Proxy | :8000 | API gateway — all public traffic enters here |
| Kong Admin | :8001 | Kong declarative config admin API |
| Auth Service | :8081 | JWT login, OTP, token refresh, session management |
| Tenant Config Service | :8082 | Tenant/branch/queue/counter CRUD |
| Queue Engine | :8083 | Token issuance, call-next, state machine |
| WebSocket Gateway | :8084 | Real-time push (staff + customer) |
| Priority Engine | :8085 | gRPC scoring engine + rule CRUD REST |
| Notification Service | :8086 | SMS delivery (Africa's Talking / Twilio) |
| PostgreSQL | :5432 | Primary relational store |
| Redis | :6379 | Queue sorted sets, pub/sub, session store |
| Kafka | :29092 | Event streaming (external listener) |
| Zookeeper | :2181 | Kafka coordination |

---

## Phase Status

| Phase | Scope | Status |
|---|---|---|
| **Phase 0** | Foundation: auth service, tenant config, infra, Kong, migrations, seed data, staff dashboard scaffold | **Complete** |
| **Phase 1** | Core Queue: Queue Engine, Priority Engine, WebSocket Gateway, Notification Service, Customer Web PWA | In Progress |
| **Phase 2** | Kiosk App, Digital Signage, WhatsApp notifications, appointment service | Planned |
| **Phase 3** | Supervisor dashboard, admin portal, analytics pipeline | Planned |
| **Phase 4** | Hardware integration (thermal printers, number displays), Row-Level Security hardening | Planned |
| **Phase 5** | Multi-region deployment, SLA reporting, compliance (HIPAA/GDPR audit tooling) | Planned |

---

## Repository Structure

```
DQMS/
├── services/
│   ├── auth-service/           # Phase 0 — JWT auth, OTP, session management
│   ├── tenant-config-service/  # Phase 0 — Tenant/branch/queue/counter config
│   ├── queue-engine/           # Phase 1 — Token lifecycle + Redis queue state
│   ├── priority-engine/        # Phase 1 — gRPC scoring engine
│   ├── notification-service/   # Phase 1 — Kafka → SMS delivery
│   └── ...                     # Phase 2–5 services (scaffolded)
├── apps/
│   ├── staff-dashboard/        # React — agent call-next dashboard (Phase 0 scaffold)
│   └── customer-web/           # React PWA — token tracking (Phase 1)
├── packages/
│   ├── api-client/             # Generated TypeScript API client
│   └── ui-components/          # Shared React component library
├── infra/
│   ├── docker/                 # Kong config, Postgres init SQL
│   ├── k8s/                    # Kubernetes manifests (Phase 4)
│   └── terraform/              # Cloud infrastructure (Phase 4)
├── scripts/
│   └── seed/                   # Demo data seeder
├── docs/
│   └── superpowers/specs/      # Design specs per phase
├── docker-compose.yml
└── Makefile
```

---

## Design Decisions

- **No single dependency blocks core operations.** Priority Engine failure → Queue Engine uses base score. Kafka down → in-memory buffer with retry. Redis pub/sub failure → WebSocket Gateway falls back to 2s REST polling.
- **Partition key = `branchId` on Kafka.** All events for a branch are ordered; consumers (analytics, signage) get consistent per-branch streams.
- **`ZREVPOPMAX` atomicity.** Two agents calling call-next simultaneously never receive the same token.
- **Tenant isolation from day one.** All Redis keys prefixed `{tenantId}:`. Row-Level Security in Postgres enforced from Phase 4.
