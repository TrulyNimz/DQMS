# DQMS Phase 1 — Core Queue Design Spec

**Date:** 2026-05-10  
**Phase:** 1 — Core Queue (Weeks 5–10)  
**Milestone:** Staff can call tokens; customers can join and track via web  
**Approach:** Hybrid gRPC hot-path + Kafka fan-out, full resilience, no single dependency blocks core operations

---

## Table of Contents

1. [Scope](#1-scope)
2. [Architecture & Service Boundaries](#2-architecture--service-boundaries)
3. [Queue Engine Service](#3-queue-engine-service)
4. [Priority Scoring Engine](#4-priority-scoring-engine)
5. [WebSocket Gateway](#5-websocket-gateway)
6. [Notification Service](#6-notification-service)
7. [Frontend Applications](#7-frontend-applications)
8. [Cross-Cutting Concerns](#8-cross-cutting-concerns)
9. [Phase 0 Prerequisites](#9-phase-0-prerequisites)
10. [Build Order](#10-build-order)

---

## 1. Scope

Phase 1 delivers the full end-to-end queue experience:

| Component | Type | Status |
|---|---|---|
| Queue Engine Service | Go microservice | New |
| Priority Scoring Engine | Go microservice + gRPC | New |
| WebSocket Gateway | Go microservice | New |
| Notification Service | Go microservice | New |
| Staff Agent Dashboard | React (wire-up) | Scaffolded in Phase 0 |
| Customer Web App | React PWA | New |
| SMS via Africa's Talking | Integration | New |

**Out of scope for Phase 1:** Kiosk app, digital signage, WhatsApp/push notifications, appointment service, analytics pipeline, hardware integration, admin portal.

---

## 2. Architecture & Service Boundaries

### 2.1 Communication Protocols

Three deliberate protocols, each chosen for its role:

| Protocol | Used for | Rationale |
|---|---|---|
| **gRPC** (sync) | Queue Engine → Priority Engine | Score required before token is issued. Typed contract, generated client, built-in health probes. Fallback to base score if unavailable — join never fails |
| **Redis pub/sub** (real-time) | Queue Engine → WebSocket Gateway | Sub-50ms display updates. Bypasses Kafka broker latency for the live display path. Fallback: 2s REST polling |
| **Kafka** (async fan-out) | Queue Engine → all downstream consumers | Durable, replayable, decoupled. Every Phase 2–5 service is a new consumer group — Queue Engine never changes |

### 2.2 Service Ports

| Service | REST | gRPC |
|---|---|---|
| Queue Engine | :8081 | — |
| WebSocket Gateway | :8082 | — |
| Priority Engine | :8083 | :9083 |
| Notification Service | :8084 | — |

All services sit behind Kong API Gateway on port 8000 (proxy) / 8001 (admin).

### 2.3 Dependency Failure Matrix

No single dependency failure blocks core queue operations:

| Dependency fails | Impact | Mitigation |
|---|---|---|
| Priority Engine unreachable | Score unavailable | Queue Engine uses configurable base score; token issued normally. Re-score via ScoreBatch when service recovers |
| Kafka broker down | Downstream consumers not notified | Queue Engine buffers events in-memory with exponential backoff retry. Join/call-next succeed (Postgres + Redis are not Kafka-dependent) |
| Redis pub/sub failure | WebSocket updates delayed | WebSocket Gateway detects missed heartbeat, falls back to 2s polling of Queue Engine REST. Auto-switches back on Redis reconnect |
| WebSocket Gateway restart | Client connections dropped | Clients reconnect with exponential backoff (1s→2s→4s→8s→30s max). Re-fetch state from Queue Engine REST on reconnect |
| Notification Service down | SMS not sent | Kafka offset held at last committed position. On restart, consumer replays from offset — no SMS lost. Dead letter queue for persistent failures |

### 2.4 Data Store Ownership

| Store | Owner | Purpose |
|---|---|---|
| PostgreSQL `tokens` table | Queue Engine | Durable source of truth for all token records |
| PostgreSQL `priority_rule_sets` | Priority Engine | Rule definitions, versions, audit |
| Redis sorted sets `queue:{queueId}:waiting` | Queue Engine (exclusive writer) | Live ordered queue state |
| Redis hashes `token:{tokenId}` | Queue Engine | Real-time token fields |
| Redis `ws:conn:{connId}` | WebSocket Gateway | Connection registry (stateless gateway) |
| Kafka `qms.tokens` | Queue Engine (producer) | Token lifecycle event log |
| Kafka `qms.notifications` | WebSocket Gateway (producer) | TOKEN_ALMOST_READY events |
| Kafka `qms.audit` | All services (producers) | Immutable audit trail |

---

## 3. Queue Engine Service

### 3.1 Redis Data Structures

```
SORTED SET  queue:{tenantId}:{queueId}:waiting       score=priorityScore, member=tokenId
HASH        token:{tenantId}:{tokenId}               status, joinedAt, calledAt, score, counterId
STRING      counter:{tenantId}:{counterId}:serving   tokenId currently being served
HASH        branch:{tenantId}:{branchId}:stats       avgServiceSecs, throughputPerHour, ewt
STRING      queue:{tenantId}:{queueId}:seq           INCR → atomic sequential token number
SET         queue:{tenantId}:{queueId}:open          exists=open, absent=closed
STRING      token:{tenantId}:{tokenId}:call_deadline TTL key → keyspace expiry triggers NO_SHOW
```

All Redis keys are prefixed with `{tenantId}:` for multi-tenant isolation.

### 3.2 REST API

```
POST   /v1/queues/{queueId}/join              Issue token (gRPC score → ZADD → Postgres → Kafka)
POST   /v1/queues/{queueId}/next              Call next (ZREVPOPMAX → Postgres → Redis PUBLISH → Kafka)
GET    /v1/queues/{queueId}/status            Queue depth, EWT, open/closed state
PATCH  /v1/tokens/{tokenId}                   Update status: SERVING | SERVED | NO_SHOW | CANCELLED
GET    /v1/tokens/{tokenId}                   Token details + position + EWT
DELETE /v1/tokens/{tokenId}                   Customer cancels (ZREM + status=CANCELLED)
POST   /v1/tokens/{tokenId}/transfer          Move to different queue (ZREM old + ZADD new)
POST   /v1/tokens/{tokenId}/priority-override SUPERVISOR only — ZADD XX with new score
GET    /v1/health                             Liveness probe
GET    /v1/ready                              Readiness probe (checks Postgres + Redis connectivity)
```

### 3.3 Token Status State Machine

```
WAITING ──call-next──► CALLED ──serve──► SERVING ──complete──► SERVED
WAITING ──cancel──────► CANCELLED
CALLED  ──no-show─────► NO_SHOW
CALLED  ──cancel──────► CANCELLED
WAITING ──transfer────► WAITING (new queue, resets position)
```

Invalid transitions return `INVALID_STATUS_TRANSITION` (422). Every transition writes to Postgres, updates Redis, publishes to Kafka `qms.tokens`, and publishes to `qms.audit`.

**No-show enforcement:** On `CALLED`, Queue Engine sets `token:{id}:call_deadline` Redis key with configurable TTL (default 180s). A goroutine subscribes to Redis keyspace expiry events (`__keyevent@0__:expired`) and fires the `NO_SHOW` transition when the key expires.

### 3.4 EWT Algorithm

```
avgServiceSecs  = HGET branch:{tenantId}:{branchId}:stats avgServiceSecs  // default 180s
activeCounters  = COUNT(counters WHERE status = SERVING, tracked in Redis)
position        = ZREVRANK queue:{tenantId}:{queueId}:waiting tokenId

ewt = ceil((position / max(activeCounters, 1)) × avgServiceSecs / 60)  // minutes

// Updated on every SERVED event (exponential moving average):
serviceDuration = serveEndAt - serveStartAt  // seconds
newAvg = (oldAvg × 0.85) + (serviceDuration × 0.15)
HSET branch:{tenantId}:{branchId}:stats avgServiceSecs newAvg
```

### 3.5 Kafka Event Envelope

All events on `qms.tokens` share this versioned envelope. Partition key: `branchId`.

```json
{
  "schemaVersion": "1.0",
  "type": "TOKEN_ISSUED | TOKEN_CALLED | TOKEN_SERVED | TOKEN_NO_SHOW | TOKEN_CANCELLED | TOKEN_TRANSFERRED",
  "tenantId": "uuid",
  "branchId": "uuid",
  "queueId":  "uuid",
  "tokenId":  "uuid",
  "payload":  {},
  "timestamp": "RFC3339",
  "traceId":  "uuid"
}
```

`schemaVersion` bumps minor for additive changes (no consumer breakage), major for breaking changes (consumers check version before processing).

### 3.6 Database Migration

```sql
CREATE TABLE tokens (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  queue_id        UUID NOT NULL REFERENCES queues(id),
  branch_id       UUID NOT NULL,
  tenant_id       UUID NOT NULL,
  token_number    VARCHAR(10) NOT NULL,
  channel         token_channel NOT NULL,
  status          token_status NOT NULL DEFAULT 'WAITING',
  priority_score  DECIMAL(10,2) NOT NULL DEFAULT 0,
  customer_ref    VARCHAR(255),        -- anon SHA-256 hash OR authenticated user UUID
  metadata        JSONB DEFAULT '{}',  -- vertical fields: triage_level, cabin_class, segment
  joined_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  called_at       TIMESTAMPTZ,
  serve_start_at  TIMESTAMPTZ,
  serve_end_at    TIMESTAMPTZ,
  counter_id      UUID REFERENCES counters(id),
  agent_id        UUID REFERENCES users(id)
);

CREATE INDEX idx_tokens_queue_status   ON tokens(queue_id, status);
CREATE INDEX idx_tokens_tenant_branch  ON tokens(tenant_id, branch_id, joined_at DESC);
CREATE INDEX idx_tokens_customer_ref   ON tokens(customer_ref) WHERE customer_ref IS NOT NULL;
```

### 3.7 Key Invariants

- `ZREVPOPMAX` is atomic — two agents calling `/next` simultaneously never receive the same token
- Token number generated via Redis `INCR` — atomic, sequential, no DB round-trip, no gaps per queue
- Postgres written before Kafka published — no event without a durable record
- `ZADD XX` on priority updates — cancelled tokens cannot be re-inserted into sorted set
- All writes carry `tenant_id` — Row-Level Security enforced at DB level (hardened in Phase 4)

---

## 4. Priority Scoring Engine

### 4.1 gRPC Service Contract

```protobuf
service PriorityEngine {
  rpc Score      (ScoreRequest)      returns (ScoreResponse);       // hot path — join
  rpc ScoreBatch (ScoreBatchRequest) returns (ScoreBatchResponse);  // re-score on rule change
  rpc Health     (HealthRequest)     returns (HealthResponse);
}

message ScoreRequest {
  string tenant_id  = 1;
  string queue_id   = 2;
  string vertical   = 3;  // HOSPITAL | AIRPORT | BANK
  double base_score = 4;  // returned as-is if engine unreachable
  google.protobuf.Struct metadata = 5;  // vertical fields
  string joined_at  = 6;  // RFC3339 — time-decay calculation
}

message ScoreResponse {
  double score            = 1;
  string rule_set_id      = 2;  // which rule set was applied (audit)
  repeated string applied_rules = 3;  // ["triageLevel:1:+10000", "isElderly:+200"]
}
```

Queue Engine calls `Score()` synchronously on every join with a 50ms deadline. On deadline exceeded or connection failure, Queue Engine uses `base_score` from the request and logs a warning metric (`priority_engine_fallback_total`).

### 4.2 Rule Types

| Kind | Description | Example |
|---|---|---|
| `EXACT_MATCH` | field == value → add bonus | `triageLevel == 1 → +10000` |
| `THRESHOLD` | field < threshold → add bonus | `minutesToDeparture < 45 → +8000` |
| `RANGE` | min ≤ field ≤ max → add bonus | `age >= 65 → +200` |
| `TIME_DECAY` | score += waitMinutes × multiplier | `waitMinutes × 10` |
| `BOOL_FLAG` | field == true → add bonus | `isElderly == true → +200` |
| `PENALTY` | subtract score | `noShowHistory == true → -500` |

Rules are evaluated in `priority` order (ascending), results summed, capped at `max_score`.

`TIME_DECAY` is recalculated on every `GET /tokens/{id}` call to ensure fairness increases continuously as customers wait.

### 4.3 Rule Storage

```sql
CREATE TABLE priority_rule_sets (
  id           UUID PRIMARY KEY,
  tenant_id    UUID NOT NULL,
  queue_id     UUID,                -- NULL = tenant-wide default
  vertical     VARCHAR(20) NOT NULL,
  name         VARCHAR(100) NOT NULL,
  version      INT NOT NULL DEFAULT 1,
  is_active    BOOLEAN NOT NULL DEFAULT false,
  rules        JSONB NOT NULL,
  max_score    DECIMAL DEFAULT 99999,
  created_by   UUID REFERENCES users(id),
  created_at   TIMESTAMPTZ DEFAULT NOW(),
  activated_at TIMESTAMPTZ
);

-- Only one active rule set per tenant+queue combination
CREATE UNIQUE INDEX idx_one_active_ruleset
  ON priority_rule_sets(tenant_id, COALESCE(queue_id, '00000000-0000-0000-0000-000000000000'))
  WHERE is_active = true;
```

**Resolution:** queue-specific rule set overrides tenant-wide default (CSS specificity pattern).

### 4.4 Admin REST API

```
POST   /v1/rule-sets                   Create draft rule set
GET    /v1/rule-sets/{id}              Fetch rule set + version history
PUT    /v1/rule-sets/{id}              Update draft (bumps version)
POST   /v1/rule-sets/{id}/preview      Score sample tokens without activating
POST   /v1/rule-sets/{id}/activate     Atomically deactivate old, activate new → triggers ScoreBatch
POST   /v1/rule-sets/{id}/rollback     Reactivate previous version → triggers ScoreBatch
DELETE /v1/rule-sets/{id}              Draft only — active rule sets cannot be deleted
GET    /v1/rule-sets/{id}/audit        Full change history (who, what, when)
```

### 4.5 Hot-Reload Mechanism

```go
type RuleCache struct {
    mu    sync.RWMutex
    rules map[tenantID]RuleSet
    ttl   time.Duration  // 60s safety re-fetch even without invalidation signal
}
```

On `activate` or `rollback`:
1. REST handler writes new `is_active` to Postgres atomically
2. Publishes `priority:rules:{tenantId}:reload` to Redis pub/sub — all Priority Engine instances reload cache
3. Publishes `qms.rules.changed` Kafka event (tenantId, queueId, newRuleSetId)
4. Queue Engine subscribes to `qms.rules.changed` → fetches all waiting tokenIds for affected queues → calls Priority Engine's `ScoreBatch` gRPC → receives new scores → applies via `ZADD XX` (update-only, no re-insertion)

`Score()` always reads from the in-memory cache under `RLock` — zero Postgres hits on the hot path.

---

## 5. WebSocket Gateway

### 5.1 Connection Endpoints

```
WS /v1/ws/staff    ?token={jwt}           Staff — receives all branch queue events
WS /v1/ws/customer ?token={jwt}           Authenticated customer — own token + position events
WS /v1/ws/customer ?tokenId={uuid}        Anonymous customer — own token events only
WS /v1/ws/display  ?deviceId={id}         Phase 2 stub — stubbed routing, not implemented
```

### 5.2 Redis Channel Subscriptions

```
qms:{tenantId}:{branchId}:events          All queue events for branch → staff connections
qms:{tenantId}:{branchId}:{queueId}       Queue-level position updates → customer connections
qms:token:{tenantId}:{tokenId}:events     Single token events → anonymous customer connections
```

Queue Engine publishes to these channels on every state change. Gateway subscribes at the branch level (one subscription per branch regardless of connection count).

### 5.3 Message Envelope

```json
{
  "type": "TOKEN_CALLED",
  "payload": {
    "tokenId": "uuid",
    "tokenNumber": "T-042",
    "counterId": "uuid",
    "counterName": "Counter 3",
    "timestamp": "RFC3339"
  },
  "traceId": "uuid"
}
```

Event types: `TOKEN_ISSUED` · `TOKEN_POSITION` · `TOKEN_ALMOST_READY` · `TOKEN_CALLED` · `TOKEN_NO_SHOW` · `TOKEN_CANCELLED` · `QUEUE_STATUS` · `COUNTER_STATUS` · `BROADCAST`

`TOKEN_ALMOST_READY` is fired by the gateway when it detects a customer's `ZRANK` reaches 2 on a `TOKEN_CALLED` event. Gateway publishes this to `qms.notifications` Kafka topic for SMS delivery.

### 5.4 Concurrency Model

```go
type Hub struct {
    mu       sync.RWMutex
    conns    map[connID]*Conn
    byBranch map[branchID]map[connID]struct{}
    byToken  map[tokenID]map[connID]struct{}
}
```

- One goroutine per WebSocket connection (read loop + heartbeat)
- One goroutine per Redis pub/sub subscription per branch (shared across all connections for that branch)
- Broadcast is O(subscribers to branch), not O(total connections)
- N active branches = N Redis subscription goroutines regardless of connection count

### 5.5 Connection Metadata (Redis)

```
HSET ws:conn:{connId}  clientType staff|customer|anon
                        branchId   {uuid}
                        tokenId    {uuid}    // customer only
                        connectedAt {ts}
EXPIRE ws:conn:{connId} 86400
```

Gateway is fully stateless — any instance restart preserves the connection registry in Redis.

### 5.6 Resilience

**Client-side (React `useWebSocket.ts`):**
- Reconnect: exponential backoff 1s→2s→4s→8s→30s max
- On reconnect: `GET /v1/tokens/{tokenId}` to re-sync state before re-subscribing
- Heartbeat: client pings every 25s; server pongs; 60s silence = server-side disconnect

**Server-side Redis pub/sub fallback:**
- Gateway sends Redis `PING` every 10s on subscription connection
- On missed `PONG`: switches to polling mode (`GET /v1/queues/{id}/status` every 2s)
- Broadcasts diffs to connected clients with `fallbackMode: true` flag
- Auto-switches back to pub/sub on Redis reconnect

### 5.7 Horizontal Scaling

- Phase 1: Kong `ip_hash` sticky sessions — same client always routes to same gateway instance
- All connection state in Redis — any instance can inspect any connection
- All instances subscribe to all branch channels — each filters by locally held connections
- Phase 2 upgrade path: consistent hashing on `clientId` via Kong upstream (no gateway code change)

---

## 6. Notification Service

### 6.1 Provider Interface

```go
type SMSProvider interface {
    Send(ctx context.Context, msg SMSMessage) error
    Name() string
    HealthCheck(ctx context.Context) error
}

type SMSMessage struct {
    To       string  // E.164 format: +254712345678
    Body     string
    TenantID string  // for per-tenant provider routing
    TraceID  string
}
```

Implementations: `AfricasTalkingProvider` · `TwilioProvider` · `LogProvider` (dev/test — prints to stdout).

Selected at startup via `SMS_PROVIDER` env var. Tenant-level override via tenant config row. If Africa's Talking health check fails at startup, provider factory selects Twilio automatically.

### 6.2 Kafka Topics Consumed

Consumer group: `notification-service`

| Event | Action |
|---|---|
| `TOKEN_ISSUED` | "Your token is {number}. Est. wait: {ewt} min" |
| `TOKEN_CALLED` | "Token {number} — please proceed to {counterName}" |
| `TOKEN_NO_SHOW` | "You missed your turn. Rejoin: {rejoinUrl}" |
| `TOKEN_ALMOST_READY` (from `qms.notifications`) | "You're 2nd in line. Please make your way now." |
| `TOKEN_CANCELLED` | No SMS (customer cancelled themselves) |

### 6.3 Template Engine

```sql
CREATE TABLE notification_templates (
  id         UUID PRIMARY KEY,
  tenant_id  UUID,              -- NULL = system default
  event_type VARCHAR(50) NOT NULL,
  channel    VARCHAR(20) NOT NULL,  -- SMS | EMAIL | PUSH | WHATSAPP
  locale     VARCHAR(10) NOT NULL DEFAULT 'en',
  body       TEXT NOT NULL,         -- Go template: {{.TokenNumber}}, {{.CounterName}}
  is_active  BOOLEAN DEFAULT true
);
```

Resolution order: `tenant+locale` → `tenant+default` → `system+locale` → `system+default`.

Phase 1: `en` locale only. Phase 2+: `sw`, `ar`, `fr` added via DB insert — no code change.

### 6.4 Delivery Guarantee

```sql
CREATE TABLE notification_log (
  id          UUID PRIMARY KEY,
  token_id    UUID NOT NULL,
  event_type  VARCHAR(50),
  channel     VARCHAR(20),
  recipient   VARCHAR(255),  -- SHA-256 hashed phone (privacy)
  template_id UUID,
  status      VARCHAR(20),   -- PENDING | SENT | FAILED | SKIPPED
  provider    VARCHAR(50),
  attempts    INT DEFAULT 0,
  last_error  TEXT,
  sent_at     TIMESTAMPTZ,
  created_at  TIMESTAMPTZ DEFAULT NOW()
);
```

- **Idempotency:** before every send, check `notification_log` for existing `SENT` record for `(tokenId, eventType)`. Duplicate Kafka delivery → `SKIPPED`, offset committed
- **Retry:** 3 attempts with exponential backoff (1s, 5s, 30s)
- **Dead letter:** after 3 failures, status=`FAILED`, offset committed, event published to `qms.notifications.dlq`

### 6.5 Consent & Opt-out

```sql
CREATE TABLE notification_preferences (
  customer_ref  VARCHAR(255) NOT NULL,
  tenant_id     UUID NOT NULL,
  channel       VARCHAR(20) NOT NULL,
  opted_in      BOOLEAN NOT NULL DEFAULT true,
  opted_in_at   TIMESTAMPTZ,
  opted_out_at  TIMESTAMPTZ,
  PRIMARY KEY (customer_ref, tenant_id, channel)
);
```

- Checked before every send — HIPAA/GDPR requirement
- Anonymous customers: implied consent on join (disclosed at point of entry)
- Authenticated customers: explicit opt-in stored with timestamp
- `STOP` SMS reply → Africa's Talking webhook → sets `opted_in=false`, `opted_out_at=NOW()`

---

## 7. Frontend Applications

### 7.1 Shared Packages

**`packages/api-client`** — generated from `openapi.yaml` via `openapi-typescript`. Both apps import type-safe fetch wrappers. CI fails if generated types drift from spec. Interceptors inject `Authorization`, `X-Tenant-ID`, `X-Branch-ID` headers and handle 401→refresh→retry automatically.

**`packages/ui-components`** — shared React components extracted in Phase 1: `TokenCard`, `QueueStatusBadge`, `EWTCountdown`, `PriorityBadge`. Reused by supervisor dashboard (Phase 3), kiosk (Phase 2), admin portal (Phase 3).

### 7.2 Staff Agent Dashboard (Wire-up)

New Zustand stores:
- `useQueueStore` — live queue state, replaces mock data
- `useCounterStore` — current serving token, counter open/closed status

New API calls wired:
```
callNext(queueId, counterId)     → POST /v1/queues/{id}/next
updateToken(tokenId, status)     → PATCH /v1/tokens/{id}
transferToken(tokenId, targetQ)  → POST /v1/tokens/{id}/transfer
getQueueStatus(queueId)          → GET  /v1/queues/{id}/status
```

`useWebSocket.ts` wired to `WS /v1/ws/staff?token={jwt}`:
- `TOKEN_CALLED` → remove from waiting list, update counter panel
- `TOKEN_POSITION` → update position + EWT for all displayed tokens
- `COUNTER_STATUS` → update counter open/closed indicator
- On reconnect → re-fetch full queue snapshot via REST before re-subscribing

QueuePage additions: priority score badge (colour-coded red/amber/green), vertical metadata chips (triage level, cabin class, customer segment), transfer modal, no-show confirmation dialog.

### 7.3 Customer Web App (New PWA)

**Stack:** React 18 + Vite + Tailwind + `vite-plugin-pwa`  
**Location:** `apps/customer-web`

Routes:
```
/                   Home — join queue or check existing token (localStorage)
/queue/{queueId}    Service selection + join form
/token/{tokenId}    Live tracking: token number, position, EWT countdown, QR code, cancel
/verify             OTP entry screen
/cancelled          Cancellation confirmation
```

**Join flow — anonymous:**
1. Select service → `POST /v1/queues/{id}/join {channel:"WEB"}`
2. Store `tokenId` in `localStorage`
3. Redirect to `/token/{tokenId}`
4. Connect `WS /v1/ws/customer?tokenId={tokenId}`

**Join flow — OTP authenticated:**
1. Enter phone → `POST /v1/auth/otp/send`
2. Enter code → `POST /v1/auth/otp/verify` → JWT issued
3. `POST /v1/queues/{id}/join` with Bearer JWT
4. `customer_ref` = authenticated `userId`
5. Connect `WS /v1/ws/customer?token={jwt}`

**PWA service worker (Workbox via vite-plugin-pwa):**
- `NetworkFirst` for all API calls — fresh data preferred, cache as fallback
- `CacheFirst` for static assets (shell, icons, fonts)
- Offline: app shell loads from cache, last-known token status shown with "Offline" badge
- Web Push: registered on authenticated join — browser notification on `TOKEN_CALLED` even if tab closed

---

## 8. Cross-Cutting Concerns

### 8.1 Observability

All Go services export:
- **Metrics:** Prometheus via `promhttp` on `/metrics`
- **Traces:** OpenTelemetry SDK → Grafana Tempo. `traceId` propagated via gRPC metadata, Kafka headers, HTTP `X-Trace-ID` header
- **Logs:** `zerolog` JSON to stdout → Loki. Every log line includes `traceId`, `tenantId`, `tokenId` where applicable

Key alerts:
- `queue_depth > 50` for any queue
- `sms_failed_total` rate > 5% over 5 minutes
- `p99 join_duration_ms > 500`
- `priority_engine_fallback_total` rate > 0 (fallback to base score in use)
- `ws_fallback_mode_gauge > 0` (WebSocket gateway in polling mode)

Grafana dashboards provisioned as code in `infra/grafana/`.

### 8.2 Error Codes

All services return the standard envelope:

```json
{ "success": false, "error": { "code": "SNAKE_CASE", "message": "human text" }, "meta": { "traceId": "uuid" } }
```

All 5xx responses include `traceId` — operators paste into Grafana Tempo for full distributed trace.

Key domain error codes: `QUEUE_CLOSED` (409) · `QUEUE_NOT_FOUND` (404) · `TOKEN_NOT_FOUND` (404) · `TOKEN_ALREADY_CALLED` (409) · `INVALID_STATUS_TRANSITION` (422) · `RULE_SET_CONFLICT` (409) · `OTP_EXPIRED` (401) · `OTP_MAX_ATTEMPTS` (429)

### 8.3 Security

| Control | Implementation |
|---|---|
| JWT validation | Kong plugin — every request, RS256, checks `tenantId` + `branchId` + `role` claims |
| RBAC | `AGENT` required for call-next; `SUPERVISOR` for priority-override |
| OTP brute-force | 3 wrong attempts → 15 min lockout via Redis TTL key |
| Rate limiting | Kong: 100 req/min per IP; 20 join/min per queue |
| Token ownership | `DELETE /tokens/{id}` — `jwt.sub == token.customer_ref` OR `AGENT+` role |
| No PHI on displays | Token numbers only in all WebSocket messages — enforced in message builder |
| Audit trail | Every token state transition → `qms.audit` Kafka topic (actor, before, after, traceId) |
| Input validation | Metadata JSONB schema-validated per vertical on join |

### 8.4 Testing Strategy

**Unit tests** (no I/O):
- Priority Engine rule evaluator — table-driven tests for all 6 rule kinds + combinations
- EWT algorithm — given inputs, assert expected minutes
- Token state machine — all valid transitions succeed, all invalid return error
- Template engine — all event types + locale resolution order

**Integration tests** (real Postgres + Redis via `testcontainers-go` — no mocks):
- Queue Engine: full join → call-next → serve flow including Redis state
- Priority Engine: rule CRUD + activate + ScoreBatch re-scores live tokens
- Notification Service: Kafka consumer → `notification_log` written, idempotency on replay
- WebSocket Gateway: connect → receive `TOKEN_CALLED` within 100ms of queue engine action

**E2E tests** (Playwright):
- Customer joins queue → staff calls next → customer WebSocket receives `TOKEN_CALLED`
- OTP login: enter phone → enter code → token issued → tracking page loads
- Anonymous cancel: `localStorage` tokenId → DELETE → redirect to `/cancelled`
- Priority override: supervisor boosts token → queue reorders in staff dashboard

CI: unit + integration on every PR; E2E on merge to main.

---

## 9. Phase 0 Prerequisites

Must be verified before Phase 1 build begins. Estimated: 30 minutes. Blocks all Phase 1 work.

```bash
# In each service directory:
go mod tidy                    # generates go.sum files

# From repo root:
make gen-jwt-keys              # RSA key pair → .secrets/jwt_private.pem + jwt_public.pem
make dev-infra                 # Postgres, Redis, Kafka, Kong all healthy
make migrate-up                # auth + tenant migrations applied
make seed                      # hospital, bank, airport demo tenants created

# Smoke test:
curl -X POST http://localhost:8000/v1/auth/login \
  -d '{"email":"admin@hospital.demo","password":"demo"}' \
  # expect: 200 with accessToken
```

---

## 10. Build Order

Dependencies between components (parallelisable where no arrow):

```
Phase 0 verify
    ├──► Priority Engine (gRPC + rule CRUD + hot-reload)
    │        └──► Queue Engine (depends on Priority Engine gRPC contract)
    │                 ├──► WebSocket Gateway (subscribes to Queue Engine Redis events)
    │                 ├──► Notification Service (consumes Queue Engine Kafka events)
    │                 ├──► Staff Dashboard wire-up (calls Queue Engine REST)
    │                 └──► Customer Web App (REST + WebSocket Gateway)
    │                            └── requires WebSocket Gateway running
    └──► packages/api-client generation (from openapi.yaml — parallel with Priority Engine)
```

Priority Engine and `packages/api-client` generation can start in parallel with Phase 0 verification if two developers are available.
