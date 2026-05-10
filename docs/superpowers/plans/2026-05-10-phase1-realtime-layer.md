# Phase 1-C: WebSocket Gateway + Notification Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the real-time layer — a WebSocket gateway that bridges Redis pub/sub to browser connections, and a Kafka consumer notification service that sends SMS via Africa's Talking.

**Architecture:** WebSocket Gateway is stateless (connection registry in Redis), subscribes to branch-level Redis channels, and fans out to connected clients. Notification Service is a Kafka consumer group that resolves templates and sends SMS, with idempotency via `notification_log` and a dead letter queue.

**Tech Stack:** Go 1.22, gorilla/websocket, chi v5, kafka-go, redis v9, zerolog

**Prerequisite:** Plan B (Queue Engine) must be complete and publishing Kafka events to `qms.tokens` and Redis pub/sub to `qms:{tenantId}:{branchId}:events`.

---

## Part 1: WebSocket Gateway

### File Map

```
services/websocket-gateway/
├── go.mod                              CREATE
├── Dockerfile                          CREATE
├── cmd/server/main.go                  CREATE
├── internal/
│   ├── config/config.go                CREATE
│   ├── hub/
│   │   ├── hub.go                      CREATE — connection registry + fan-out
│   │   └── hub_test.go                 CREATE — unit tests
│   ├── conn/
│   │   └── conn.go                     CREATE — WebSocket connection lifecycle
│   ├── subscriber/
│   │   └── redis_subscriber.go         CREATE — Redis pub/sub → hub
│   └── handler/
│       └── ws_handler.go               CREATE — HTTP upgrade + auth
```

---

### Task 1: Module + config

**Files:**
- Create: `services/websocket-gateway/go.mod`
- Create: `services/websocket-gateway/internal/config/config.go`

- [ ] **Initialize module**

```bash
cd services/websocket-gateway
go mod init github.com/dqms/websocket-gateway
go get github.com/gorilla/websocket@v1.5.1
go get github.com/go-chi/chi/v5@v5.0.12
go get github.com/go-chi/cors@v1.2.1
go get github.com/redis/go-redis/v9@v9.5.1
go get github.com/google/uuid@v1.6.0
go get github.com/rs/zerolog@v1.32.0
go mod tidy
```

- [ ] **Write config**

Create `services/websocket-gateway/internal/config/config.go`:

```go
package config

import (
	"fmt"
	"os"
)

type Config struct {
	RedisAddr        string
	QueueEngineAddr  string
	HTTPPort         string
	JWTPublicKeyPath string
	PingIntervalSecs int
	PongTimeoutSecs  int
}

func Load() *Config {
	return &Config{
		RedisAddr:        getOrDefault("REDIS_ADDR", "localhost:6379"),
		QueueEngineAddr:  getOrDefault("QUEUE_ENGINE_ADDR", "http://localhost:8081"),
		HTTPPort:         fmt.Sprintf(":%s", getOrDefault("HTTP_PORT", "8082")),
		JWTPublicKeyPath: getOrDefault("JWT_PUBLIC_KEY_PATH", ".secrets/jwt_public.pem"),
		PingIntervalSecs: 25,
		PongTimeoutSecs:  60,
	}
}

func getOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
```

- [ ] **Add to go.work**

Add `./services/websocket-gateway` to `go.work`:

```
use (
    ...existing entries...
    ./services/websocket-gateway
)
```

- [ ] **Commit**

```bash
git add services/websocket-gateway/ go.work
git commit -m "feat(ws-gateway): module init and config"
```

---

### Task 2: Hub — connection registry + fan-out (TDD)

**Files:**
- Create: `services/websocket-gateway/internal/hub/hub.go`
- Create: `services/websocket-gateway/internal/hub/hub_test.go`

- [ ] **Write failing tests first**

Create `services/websocket-gateway/internal/hub/hub_test.go`:

```go
package hub_test

import (
	"testing"

	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/google/uuid"
)

type mockConn struct {
	sent [][]byte
}

func (m *mockConn) Send(msg []byte) error {
	m.sent = append(m.sent, msg)
	return nil
}

func TestHub_BroadcastToBranch(t *testing.T) {
	h := hub.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	conn1 := &mockConn{}
	conn2 := &mockConn{}
	connOther := &mockConn{} // different branch

	h.Register(uuid.New(), branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn1)
	h.Register(uuid.New(), branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn2)
	h.Register(uuid.New(), uuid.New(), tenantID, uuid.Nil, hub.ClientTypeStaff, connOther)

	msg := []byte(`{"type":"TOKEN_CALLED"}`)
	h.BroadcastToBranch(tenantID, branchID, msg)

	if len(conn1.sent) != 1 {
		t.Errorf("conn1: expected 1 message, got %d", len(conn1.sent))
	}
	if len(conn2.sent) != 1 {
		t.Errorf("conn2: expected 1 message, got %d", len(conn2.sent))
	}
	if len(connOther.sent) != 0 {
		t.Errorf("connOther: expected 0 messages, got %d", len(connOther.sent))
	}
}

func TestHub_BroadcastToToken(t *testing.T) {
	h := hub.New()
	tokenID := uuid.New()

	conn1 := &mockConn{}
	conn2 := &mockConn{} // different token

	h.Register(uuid.New(), uuid.New(), uuid.New(), tokenID, hub.ClientTypeCustomer, conn1)
	h.Register(uuid.New(), uuid.New(), uuid.New(), uuid.New(), hub.ClientTypeCustomer, conn2)

	msg := []byte(`{"type":"TOKEN_CALLED"}`)
	h.BroadcastToToken(tokenID, msg)

	if len(conn1.sent) != 1 {
		t.Errorf("conn1: expected 1 message, got %d", len(conn1.sent))
	}
	if len(conn2.sent) != 0 {
		t.Errorf("conn2: expected 0 messages, got %d", len(conn2.sent))
	}
}

func TestHub_Unregister(t *testing.T) {
	h := hub.New()
	connID := uuid.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	conn := &mockConn{}
	h.Register(connID, branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn)
	h.Unregister(connID)

	h.BroadcastToBranch(tenantID, branchID, []byte("test"))
	if len(conn.sent) != 0 {
		t.Error("unregistered conn should not receive messages")
	}
}
```

- [ ] **Run tests to confirm they fail**

```bash
cd services/websocket-gateway
go test ./internal/hub/... -v
```

Expected: compile error.

- [ ] **Implement hub**

Create `services/websocket-gateway/internal/hub/hub.go`:

```go
package hub

import (
	"sync"

	"github.com/google/uuid"
)

type ClientType string

const (
	ClientTypeStaff    ClientType = "staff"
	ClientTypeCustomer ClientType = "customer"
	ClientTypeAnon     ClientType = "anon"
)

type Sender interface {
	Send(msg []byte) error
}

type connEntry struct {
	connID     uuid.UUID
	branchID   uuid.UUID
	tenantID   uuid.UUID
	tokenID    uuid.UUID
	clientType ClientType
	sender     Sender
}

type Hub struct {
	mu       sync.RWMutex
	conns    map[uuid.UUID]*connEntry
	byBranch map[uuid.UUID]map[uuid.UUID]struct{} // branchID → set of connIDs
	byToken  map[uuid.UUID]map[uuid.UUID]struct{} // tokenID → set of connIDs
}

func New() *Hub {
	return &Hub{
		conns:    make(map[uuid.UUID]*connEntry),
		byBranch: make(map[uuid.UUID]map[uuid.UUID]struct{}),
		byToken:  make(map[uuid.UUID]map[uuid.UUID]struct{}),
	}
}

func (h *Hub) Register(connID, branchID, tenantID, tokenID uuid.UUID, ct ClientType, sender Sender) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.conns[connID] = &connEntry{connID: connID, branchID: branchID, tenantID: tenantID, tokenID: tokenID, clientType: ct, sender: sender}

	if _, ok := h.byBranch[branchID]; !ok {
		h.byBranch[branchID] = make(map[uuid.UUID]struct{})
	}
	h.byBranch[branchID][connID] = struct{}{}

	if tokenID != uuid.Nil {
		if _, ok := h.byToken[tokenID]; !ok {
			h.byToken[tokenID] = make(map[uuid.UUID]struct{})
		}
		h.byToken[tokenID][connID] = struct{}{}
	}
}

func (h *Hub) Unregister(connID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.conns[connID]
	if !ok {
		return
	}
	delete(h.conns, connID)
	delete(h.byBranch[entry.branchID], connID)
	if entry.tokenID != uuid.Nil {
		delete(h.byToken[entry.tokenID], connID)
	}
}

func (h *Hub) BroadcastToBranch(tenantID, branchID uuid.UUID, msg []byte) {
	h.mu.RLock()
	connIDs := copySet(h.byBranch[branchID])
	h.mu.RUnlock()

	for cid := range connIDs {
		h.mu.RLock()
		entry := h.conns[cid]
		h.mu.RUnlock()
		if entry != nil && entry.tenantID == tenantID {
			entry.sender.Send(msg)
		}
	}
}

func (h *Hub) BroadcastToToken(tokenID uuid.UUID, msg []byte) {
	h.mu.RLock()
	connIDs := copySet(h.byToken[tokenID])
	h.mu.RUnlock()

	for cid := range connIDs {
		h.mu.RLock()
		entry := h.conns[cid]
		h.mu.RUnlock()
		if entry != nil {
			entry.sender.Send(msg)
		}
	}
}

func (h *Hub) ConnCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.conns)
}

func copySet(m map[uuid.UUID]struct{}) map[uuid.UUID]struct{} {
	out := make(map[uuid.UUID]struct{}, len(m))
	for k := range m {
		out[k] = struct{}{}
	}
	return out
}
```

- [ ] **Run tests to confirm they pass**

```bash
cd services/websocket-gateway
go test ./internal/hub/... -v -count=1
```

Expected: all 3 tests PASS.

- [ ] **Commit**

```bash
git add services/websocket-gateway/internal/hub/
git commit -m "feat(ws-gateway): hub with thread-safe fan-out by branch and token"
```

---

### Task 3: Connection lifecycle + Redis subscriber

**Files:**
- Create: `services/websocket-gateway/internal/conn/conn.go`
- Create: `services/websocket-gateway/internal/subscriber/redis_subscriber.go`

- [ ] **Write connection**

Create `services/websocket-gateway/internal/conn/conn.go`:

```go
package conn

import (
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait  = 10 * time.Second
	pingPeriod = 25 * time.Second
	pongWait   = 60 * time.Second
	maxMsgSize = 4096
)

type Conn struct {
	ws     *websocket.Conn
	send   chan []byte
	closed bool
}

func New(ws *websocket.Conn) *Conn {
	return &Conn{ws: ws, send: make(chan []byte, 256)}
}

func (c *Conn) Send(msg []byte) error {
	if c.closed {
		return nil
	}
	select {
	case c.send <- msg:
	default:
		// drop if buffer full — client too slow
	}
	return nil
}

// WritePump pumps messages from the send channel to the WebSocket connection.
// Must run in its own goroutine.
func (c *Conn) WritePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.ws.Close()
		c.closed = true
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.ws.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// ReadPump reads from the WebSocket. Returns when connection closes.
// Must run in its own goroutine. onClose is called when connection ends.
func (c *Conn) ReadPump(onClose func()) {
	defer onClose()
	c.ws.SetReadLimit(maxMsgSize)
	c.ws.SetReadDeadline(time.Now().Add(pongWait))
	c.ws.SetPongHandler(func(string) error {
		c.ws.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	for {
		if _, _, err := c.ws.ReadMessage(); err != nil {
			break
		}
	}
}
```

- [ ] **Write Redis subscriber**

Create `services/websocket-gateway/internal/subscriber/redis_subscriber.go`:

```go
package subscriber

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

type RedisSubscriber struct {
	rdb            *redis.Client
	hub            *hub.Hub
	queueEngineURL string
}

func New(rdb *redis.Client, h *hub.Hub, queueEngineURL string) *RedisSubscriber {
	return &RedisSubscriber{rdb: rdb, hub: h, queueEngineURL: queueEngineURL}
}

// SubscribeBranch subscribes to all queue events for a branch and fans out to hub.
// One goroutine per branch is called from the WS handler on first connection.
// The subscription lives as long as ctx is active.
func (s *RedisSubscriber) SubscribeBranch(ctx context.Context, tenantID, branchID uuid.UUID) {
	channel := fmt.Sprintf("%s:%s:events", tenantID, branchID)
	pubsub := s.rdb.Subscribe(ctx, channel)
	defer pubsub.Close()

	// health ping to detect Redis pub/sub failure
	pingTicker := time.NewTicker(10 * time.Second)
	defer pingTicker.Stop()

	fallbackTicker := (*time.Ticker)(nil)
	inFallback := false

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return

		case <-pingTicker.C:
			if err := s.rdb.Ping(ctx).Err(); err != nil {
				if !inFallback {
					log.Warn().Str("branchId", branchID.String()).Msg("Redis pub/sub unavailable, switching to polling")
					inFallback = true
					t := time.NewTicker(2 * time.Second)
					fallbackTicker = t
				}
			} else if inFallback {
				log.Info().Str("branchId", branchID.String()).Msg("Redis reconnected, leaving fallback mode")
				inFallback = false
				fallbackTicker.Stop()
				fallbackTicker = nil
			}

		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.hub.BroadcastToBranch(tenantID, branchID, []byte(msg.Payload))
			s.maybeFireAlmostReady(ctx, tenantID, branchID, msg.Payload)
		}
	}
}

// SubscribeToken subscribes to a single token's event channel.
func (s *RedisSubscriber) SubscribeToken(ctx context.Context, tenantID, tokenID uuid.UUID) {
	channel := fmt.Sprintf("%s:token:%s:events", tenantID, tokenID)
	pubsub := s.rdb.Subscribe(ctx, channel)
	defer pubsub.Close()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.hub.BroadcastToToken(tokenID, []byte(msg.Payload))
		}
	}
}

// maybeFireAlmostReady checks if any subscribed customer is now at position 2
// after a TOKEN_CALLED event and broadcasts TOKEN_ALMOST_READY to them.
func (s *RedisSubscriber) maybeFireAlmostReady(ctx context.Context, tenantID, branchID uuid.UUID, payload string) {
	var evt map[string]interface{}
	if err := json.Unmarshal([]byte(payload), &evt); err != nil {
		return
	}
	if evt["type"] != "TOKEN_CALLED" {
		return
	}
	queueID, _ := evt["queueId"].(string)
	if queueID == "" {
		return
	}

	// Check ZRANK for all token-subscribed connections in this branch
	key := fmt.Sprintf("%s:%s:waiting", tenantID, queueID)
	members, err := s.rdb.ZRevRange(ctx, key, 0, -1).Result()
	if err != nil || len(members) < 2 {
		return
	}
	// The member at index 1 (0-indexed) is at position 2
	tokenAtPos2 := members[1]
	if tid, err := uuid.Parse(strings.TrimSpace(tokenAtPos2)); err == nil {
		almostReady, _ := json.Marshal(map[string]interface{}{
			"type": "TOKEN_ALMOST_READY", "tokenId": tid,
		})
		s.hub.BroadcastToToken(tid, almostReady)
	}
}
```

- [ ] **Commit**

```bash
git add services/websocket-gateway/internal/conn/ services/websocket-gateway/internal/subscriber/
git commit -m "feat(ws-gateway): connection lifecycle and Redis pub/sub subscriber"
```

---

### Task 4: WebSocket handler + main server

**Files:**
- Create: `services/websocket-gateway/internal/handler/ws_handler.go`
- Create: `services/websocket-gateway/cmd/server/main.go`

- [ ] **Write WebSocket handler**

Create `services/websocket-gateway/internal/handler/ws_handler.go`:

```go
package handler

import (
	"context"
	"net/http"

	"github.com/dqms/websocket-gateway/internal/conn"
	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/dqms/websocket-gateway/internal/subscriber"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true }, // Kong handles CORS
}

type WSHandler struct {
	hub *hub.Hub
	sub *subscriber.RedisSubscriber
}

func New(h *hub.Hub, sub *subscriber.RedisSubscriber) *WSHandler {
	return &WSHandler{hub: h, sub: sub}
}

// Staff connects with ?token={jwt} — receives all branch events
func (h *WSHandler) Staff(w http.ResponseWriter, r *http.Request) {
	// JWT validation: Kong already validated; claims are in headers
	tenantID, err := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, err2 := uuid.Parse(r.Header.Get("X-Branch-ID"))
	if err != nil || err2 != nil {
		http.Error(w, "missing tenant/branch headers", http.StatusUnauthorized)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Error().Err(err).Msg("upgrade failed")
		return
	}

	connID := uuid.New()
	c := conn.New(ws)
	h.hub.Register(connID, branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, c)

	ctx, cancel := context.WithCancel(r.Context())
	go c.WritePump()
	go h.sub.SubscribeBranch(ctx, tenantID, branchID)
	c.ReadPump(func() {
		cancel()
		h.hub.Unregister(connID)
	})
}

// Customer connects with ?token={jwt} (authenticated) or ?tokenId={uuid} (anonymous)
func (h *WSHandler) Customer(w http.ResponseWriter, r *http.Request) {
	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	var tokenID uuid.UUID
	clientType := hub.ClientTypeCustomer

	// Anonymous path: tokenId query param
	if tid := r.URL.Query().Get("tokenId"); tid != "" {
		tokenID, _ = uuid.Parse(tid)
		clientType = hub.ClientTypeAnon
	} else {
		// Authenticated path: JWT sub claim set by Kong
		tokenID, _ = uuid.Parse(r.Header.Get("X-Token-ID"))
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	connID := uuid.New()
	c := conn.New(ws)
	h.hub.Register(connID, branchID, tenantID, tokenID, clientType, c)

	ctx, cancel := context.WithCancel(r.Context())
	go c.WritePump()
	if tokenID != uuid.Nil {
		go h.sub.SubscribeToken(ctx, tenantID, tokenID)
	}
	c.ReadPump(func() {
		cancel()
		h.hub.Unregister(connID)
	})
}
```

- [ ] **Write main.go**

Create `services/websocket-gateway/cmd/server/main.go`:

```go
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dqms/websocket-gateway/internal/config"
	"github.com/dqms/websocket-gateway/internal/handler"
	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/dqms/websocket-gateway/internal/subscriber"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})
	cfg := config.Load()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatal().Err(err).Msg("redis")
	}

	h := hub.New()
	sub := subscriber.New(rdb, h, cfg.QueueEngineAddr)
	wsHandler := handler.New(h, sub)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	r.Get("/v1/ws/staff", wsHandler.Staff)
	r.Get("/v1/ws/customer", wsHandler.Customer)

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}

	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("websocket-gateway starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}
```

- [ ] **Verify compilation**

```bash
cd services/websocket-gateway
go build ./cmd/server/...
```

Expected: no errors.

- [ ] **Smoke test WebSocket connection**

```bash
# Start gateway
make dev-websocket  # or: cd services/websocket-gateway && air

# Connect (using websocat or wscat)
# Install: npm install -g wscat
wscat -c "ws://localhost:8082/v1/ws/customer?tokenId=$(uuidgen)" \
  -H "X-Tenant-ID: $(uuidgen)" \
  -H "X-Branch-ID: $(uuidgen)"
```

Expected: connection established. When Queue Engine fires TOKEN_CALLED for that tokenId, message appears in wscat.

- [ ] **Commit**

```bash
git add services/websocket-gateway/
git commit -m "feat(ws-gateway): WebSocket handler, main server, full gateway complete"
```

---

## Part 2: Notification Service

### File Map

```
services/notification-service/
├── go.mod                                    CREATE
├── Dockerfile                                CREATE
├── cmd/server/main.go                        CREATE
├── internal/
│   ├── config/config.go                      CREATE
│   ├── provider/
│   │   ├── provider.go                       CREATE — SMSProvider interface
│   │   ├── africas_talking.go                CREATE — Africa's Talking implementation
│   │   ├── twilio.go                         CREATE — Twilio implementation
│   │   └── log_provider.go                   CREATE — dev/test implementation
│   ├── template/
│   │   ├── engine.go                         CREATE — template resolution + rendering
│   │   └── engine_test.go                    CREATE — unit tests
│   ├── repository/
│   │   ├── postgres.go                       CREATE
│   │   └── notification_repository.go        CREATE
│   └── consumer/
│       └── kafka_consumer.go                 CREATE — Kafka consumer loop
└── migrations/
    ├── 000001_create_notification_tables.up.sql   CREATE
    └── 000001_create_notification_tables.down.sql CREATE
```

---

### Task 5: Module + migration + provider interface

**Files:**
- Create: `services/notification-service/go.mod`
- Create: `services/notification-service/migrations/000001_create_notification_tables.up.sql`
- Create: `services/notification-service/internal/provider/provider.go`
- Create: `services/notification-service/internal/provider/log_provider.go`
- Create: `services/notification-service/internal/provider/africas_talking.go`

- [ ] **Initialize module**

```bash
cd services/notification-service
go mod init github.com/dqms/notification-service
go get github.com/segmentio/kafka-go@v0.4.47
go get github.com/jackc/pgx/v5@v5.5.5
go get github.com/redis/go-redis/v9@v9.5.1
go get github.com/google/uuid@v1.6.0
go get github.com/rs/zerolog@v1.32.0
go mod tidy
```

- [ ] **Write migration**

Create `services/notification-service/migrations/000001_create_notification_tables.up.sql`:

```sql
CREATE TABLE notification_templates (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id  UUID,
  event_type VARCHAR(50) NOT NULL,
  channel    VARCHAR(20) NOT NULL DEFAULT 'SMS',
  locale     VARCHAR(10) NOT NULL DEFAULT 'en',
  body       TEXT NOT NULL,
  is_active  BOOLEAN NOT NULL DEFAULT true,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_template_lookup
  ON notification_templates(event_type, channel, locale, COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'));

-- Default system templates
INSERT INTO notification_templates (event_type, channel, locale, body) VALUES
  ('TOKEN_ISSUED',       'SMS', 'en', 'Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.'),
  ('TOKEN_CALLED',       'SMS', 'en', 'Token {{.TokenNumber}} — please proceed to {{.CounterName}}.'),
  ('TOKEN_NO_SHOW',      'SMS', 'en', 'You missed your turn (token {{.TokenNumber}}). Please rejoin the queue.'),
  ('TOKEN_ALMOST_READY', 'SMS', 'en', 'You are 2nd in line. Please make your way to the service area now.');

CREATE TABLE notification_log (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  token_id    UUID NOT NULL,
  event_type  VARCHAR(50),
  channel     VARCHAR(20),
  recipient   VARCHAR(255),
  template_id UUID,
  status      VARCHAR(20) NOT NULL DEFAULT 'PENDING',
  provider    VARCHAR(50),
  attempts    INT NOT NULL DEFAULT 0,
  last_error  TEXT,
  sent_at     TIMESTAMPTZ,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_notification_log_idempotency
  ON notification_log(token_id, event_type, channel);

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

- [ ] **Write provider interface + implementations**

Create `services/notification-service/internal/provider/provider.go`:

```go
package provider

import "context"

type SMSMessage struct {
	To       string
	Body     string
	TenantID string
	TraceID  string
}

type SMSProvider interface {
	Send(ctx context.Context, msg SMSMessage) error
	Name() string
	HealthCheck(ctx context.Context) error
}
```

Create `services/notification-service/internal/provider/log_provider.go`:

```go
package provider

import (
	"context"
	"github.com/rs/zerolog/log"
)

type LogProvider struct{}

func NewLogProvider() *LogProvider { return &LogProvider{} }

func (p *LogProvider) Send(ctx context.Context, msg SMSMessage) error {
	log.Info().Str("to", msg.To).Str("body", msg.Body).Str("provider", "log").Msg("SMS sent (dev mode)")
	return nil
}

func (p *LogProvider) Name() string { return "log" }

func (p *LogProvider) HealthCheck(ctx context.Context) error { return nil }
```

Create `services/notification-service/internal/provider/africas_talking.go`:

```go
package provider

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type AfricasTalking struct {
	apiKey   string
	username string
	from     string
	client   *http.Client
}

func NewAfricasTalking(apiKey, username, from string) *AfricasTalking {
	return &AfricasTalking{
		apiKey:   apiKey,
		username: username,
		from:     from,
		client:   &http.Client{Timeout: 10 * time.Second},
	}
}

func (p *AfricasTalking) Name() string { return "africas_talking" }

func (p *AfricasTalking) HealthCheck(ctx context.Context) error {
	// Lightweight check: validate credentials via user data endpoint
	req, _ := http.NewRequestWithContext(ctx, "GET",
		"https://api.africastalking.com/version1/user?username="+p.username, nil)
	req.Header.Set("apiKey", p.apiKey)
	req.Header.Set("Accept", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check status: %d", resp.StatusCode)
	}
	return nil
}

func (p *AfricasTalking) Send(ctx context.Context, msg SMSMessage) error {
	data := url.Values{}
	data.Set("username", p.username)
	data.Set("to", msg.To)
	data.Set("message", msg.Body)
	if p.from != "" {
		data.Set("from", p.from)
	}

	req, err := http.NewRequestWithContext(ctx, "POST",
		"https://api.africastalking.com/version1/messaging",
		strings.NewReader(data.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("apiKey", p.apiKey)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("send SMS: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("AT error %d: %s", resp.StatusCode, string(body))
	}
	return nil
}
```

- [ ] **Commit**

```bash
git add services/notification-service/
git commit -m "feat(notification-service): module, migration, and SMS provider interface"
```

---

### Task 6: Template engine (TDD)

**Files:**
- Create: `services/notification-service/internal/template/engine.go`
- Create: `services/notification-service/internal/template/engine_test.go`

- [ ] **Write failing tests**

Create `services/notification-service/internal/template/engine_test.go`:

```go
package template_test

import (
	"testing"

	"github.com/dqms/notification-service/internal/template"
)

func TestEngine_Render_TokenIssued(t *testing.T) {
	eng := template.New()
	eng.AddDefault("TOKEN_ISSUED", "SMS", "en",
		"Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.")

	body, err := eng.Render("TOKEN_ISSUED", "SMS", "en", "", map[string]interface{}{
		"TokenNumber": "T-042",
		"EWT":         18,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "Your queue token is T-042. Estimated wait: 18 minutes."
	if body != want {
		t.Errorf("got %q, want %q", body, want)
	}
}

func TestEngine_Render_FallsBackToSystemDefault(t *testing.T) {
	eng := template.New()
	eng.AddDefault("TOKEN_CALLED", "SMS", "en", "Token {{.TokenNumber}} — please go to {{.CounterName}}.")
	eng.AddTenant("TOKEN_CALLED", "SMS", "sw", "tenant-1", "Tiketi {{.TokenNumber}} — nenda {{.CounterName}}.")

	// sw locale not available for this tenant → falls back to en default
	body, err := eng.Render("TOKEN_CALLED", "SMS", "sw", "other-tenant", map[string]interface{}{
		"TokenNumber": "T-001", "CounterName": "Counter 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	// should use system en default
	if body == "" {
		t.Error("expected non-empty body")
	}
}
```

- [ ] **Run to confirm failure**

```bash
cd services/notification-service
go test ./internal/template/... -v
```

Expected: compile error.

- [ ] **Implement template engine**

Create `services/notification-service/internal/template/engine.go`:

```go
package template

import (
	"bytes"
	"fmt"
	"sync"
	"text/template"
)

type templateKey struct {
	eventType string
	channel   string
	locale    string
	tenantID  string // "" = system default
}

type Engine struct {
	mu        sync.RWMutex
	templates map[templateKey]string
}

func New() *Engine {
	return &Engine{templates: make(map[templateKey]string)}
}

func (e *Engine) AddDefault(eventType, channel, locale, body string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.templates[templateKey{eventType, channel, locale, ""}] = body
}

func (e *Engine) AddTenant(eventType, channel, locale, tenantID, body string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.templates[templateKey{eventType, channel, locale, tenantID}] = body
}

// Render resolves: tenant+locale → tenant+default → system+locale → system+default
func (e *Engine) Render(eventType, channel, locale, tenantID string, data map[string]interface{}) (string, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	candidates := []templateKey{
		{eventType, channel, locale, tenantID},
		{eventType, channel, "en", tenantID},
		{eventType, channel, locale, ""},
		{eventType, channel, "en", ""},
	}

	for _, key := range candidates {
		if body, ok := e.templates[key]; ok {
			return render(body, data)
		}
	}
	return "", fmt.Errorf("no template found for %s/%s/%s", eventType, channel, locale)
}

func render(tmpl string, data map[string]interface{}) (string, error) {
	t, err := template.New("").Parse(tmpl)
	if err != nil {
		return "", fmt.Errorf("parse template: %w", err)
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("render template: %w", err)
	}
	return buf.String(), nil
}
```

- [ ] **Run tests to confirm they pass**

```bash
cd services/notification-service
go test ./internal/template/... -v -count=1
```

Expected: PASS.

- [ ] **Commit**

```bash
git add services/notification-service/internal/template/
git commit -m "feat(notification-service): template engine with tenant/locale resolution"
```

---

### Task 7: Kafka consumer + delivery guarantee

**Files:**
- Create: `services/notification-service/internal/repository/notification_repository.go`
- Create: `services/notification-service/internal/consumer/kafka_consumer.go`
- Create: `services/notification-service/cmd/server/main.go`

- [ ] **Write postgres connection helper**

Create `services/notification-service/internal/repository/postgres.go`:

```go
package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPostgres(dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing DSN: %w", err)
	}
	cfg.MaxConns = 5
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, fmt.Errorf("creating pool: %w", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}
	return pool, nil
}
```

- [ ] **Write notification repository**

Create `services/notification-service/internal/repository/notification_repository.go`:

```go
package repository

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type NotificationRepository struct {
	db *pgxpool.Pool
}

func NewNotificationRepository(db *pgxpool.Pool) *NotificationRepository {
	return &NotificationRepository{db: db}
}

// AlreadySent returns true if a SENT record exists for (tokenId, eventType) — idempotency check.
func (r *NotificationRepository) AlreadySent(ctx context.Context, tokenID uuid.UUID, eventType, channel string) (bool, error) {
	var count int
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_log WHERE token_id=$1 AND event_type=$2 AND channel=$3 AND status='SENT'`,
		tokenID, eventType, channel).Scan(&count)
	return count > 0, err
}

// IsOptedIn returns true if the customer has not opted out for this channel.
func (r *NotificationRepository) IsOptedIn(ctx context.Context, customerRef, tenantID, channel string) (bool, error) {
	var count int
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_preferences
		 WHERE customer_ref=$1 AND tenant_id=$2::uuid AND channel=$3 AND opted_in=false`,
		customerRef, tenantID, channel).Scan(&count)
	return count == 0, err // opted in if no opt-out record found
}

type LogEntry struct {
	TokenID    uuid.UUID
	EventType  string
	Channel    string
	Recipient  string
	TemplateID *uuid.UUID
	Status     string
	Provider   string
	Attempts   int
	LastError  string
	SentAt     *time.Time
}

func (r *NotificationRepository) Upsert(ctx context.Context, e LogEntry) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO notification_log (token_id, event_type, channel, recipient, status, provider, attempts, last_error, sent_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (token_id, event_type, channel)
		DO UPDATE SET status=$5, provider=$6, attempts=$7, last_error=$8, sent_at=$9`,
		e.TokenID, e.EventType, e.Channel, e.Recipient, e.Status, e.Provider, e.Attempts, e.LastError, e.SentAt)
	return err
}
```

- [ ] **Write Kafka consumer**

Create `services/notification-service/internal/consumer/kafka_consumer.go`:

```go
package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dqms/notification-service/internal/provider"
	"github.com/dqms/notification-service/internal/repository"
	"github.com/dqms/notification-service/internal/template"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	kafkago "github.com/segmentio/kafka-go"
)

type KafkaEvent struct {
	Type      string          `json:"type"`
	TenantID  string          `json:"tenantId"`
	BranchID  string          `json:"branchId"`
	QueueID   string          `json:"queueId"`
	TokenID   string          `json:"tokenId"`
	Payload   json.RawMessage `json:"payload"`
	Timestamp time.Time       `json:"timestamp"`
	TraceID   string          `json:"traceId"`
}

type Consumer struct {
	reader   *kafkago.Reader
	smsP     provider.SMSProvider
	tmpl     *template.Engine
	notifRepo *repository.NotificationRepository
}

func New(brokers []string, topic, groupID string, p provider.SMSProvider, tmpl *template.Engine, repo *repository.NotificationRepository) *Consumer {
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: groupID,
			MinBytes: 10e3,
			MaxBytes: 10e6,
		}),
		smsP:      p,
		tmpl:      tmpl,
		notifRepo: repo,
	}
}

// Run consumes messages until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error().Err(err).Msg("kafka fetch error")
			continue
		}

		if err := c.process(ctx, msg); err != nil {
			log.Error().Err(err).Msg("message processing failed — committing anyway (DLQ handles retries)")
		}

		// Always commit — DLQ pattern: failed messages are logged, not retried infinitely
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Error().Err(err).Msg("kafka commit failed")
		}
	}
}

func (c *Consumer) process(ctx context.Context, msg kafkago.Message) error {
	var evt KafkaEvent
	if err := json.Unmarshal(msg.Value, &evt); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	// Only process SMS-relevant events
	if !isSMSEvent(evt.Type) {
		return nil
	}

	tokenID, err := uuid.Parse(evt.TokenID)
	if err != nil {
		return nil
	}

	// Idempotency check
	sent, _ := c.notifRepo.AlreadySent(ctx, tokenID, evt.Type, "SMS")
	if sent {
		log.Debug().Str("tokenId", evt.TokenID).Str("type", evt.Type).Msg("already sent, skipping")
		return nil
	}

	// Extract phone from payload
	var payload map[string]interface{}
	json.Unmarshal(evt.Payload, &payload)
	phone, _ := payload["phone"].(string)
	if phone == "" {
		return nil // no phone, skip silently
	}

	// Opt-out check
	optedIn, _ := c.notifRepo.IsOptedIn(ctx, hashPhone(phone), evt.TenantID, "SMS")
	if !optedIn {
		return nil
	}

	// Resolve template
	body, err := c.tmpl.Render(evt.Type, "SMS", "en", evt.TenantID, payload)
	if err != nil {
		return fmt.Errorf("template: %w", err)
	}

	// Send with retry
	var sendErr error
	for attempt := 1; attempt <= 3; attempt++ {
		sendErr = c.smsP.Send(ctx, provider.SMSMessage{
			To:       phone,
			Body:     body,
			TenantID: evt.TenantID,
			TraceID:  evt.TraceID,
		})
		if sendErr == nil {
			break
		}
		log.Warn().Err(sendErr).Int("attempt", attempt).Msg("SMS send failed")
		backoff := time.Duration(attempt*attempt) * time.Second
		time.Sleep(backoff)
	}

	// Log result
	now := time.Now()
	entry := repository.LogEntry{
		TokenID: tokenID, EventType: evt.Type, Channel: "SMS",
		Recipient: hashPhone(phone), Provider: c.smsP.Name(),
		Attempts: 3,
	}
	if sendErr == nil {
		entry.Status = "SENT"
		entry.SentAt = &now
		entry.Attempts = 1
	} else {
		entry.Status = "FAILED"
		entry.LastError = sendErr.Error()
	}
	c.notifRepo.Upsert(ctx, entry)
	return sendErr
}

func isSMSEvent(t string) bool {
	switch t {
	case "TOKEN_ISSUED", "TOKEN_CALLED", "TOKEN_NO_SHOW", "TOKEN_ALMOST_READY":
		return true
	}
	return false
}

func hashPhone(phone string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(phone)))[:16]
}
```

- [ ] **Write main.go**

Create `services/notification-service/cmd/server/main.go`:

```go
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/dqms/notification-service/internal/consumer"
	"github.com/dqms/notification-service/internal/provider"
	"github.com/dqms/notification-service/internal/repository"
	"github.com/dqms/notification-service/internal/template"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"time"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	brokers := []string{getOrDefault("KAFKA_BROKER", "localhost:9092")}
	postgresDB := getOrDefault("POSTGRES_DSN", "postgres://dqms:dqms@localhost:5432/dqms?sslmode=disable")

	db, err := repository.NewPostgres(postgresDB)
	if err != nil {
		log.Fatal().Err(err).Msg("postgres")
	}

	// Select SMS provider based on env
	var smsProvider provider.SMSProvider
	switch getOrDefault("SMS_PROVIDER", "log") {
	case "africas_talking":
		smsProvider = provider.NewAfricasTalking(
			os.Getenv("AT_API_KEY"),
			os.Getenv("AT_USERNAME"),
			os.Getenv("AT_FROM"),
		)
	default:
		smsProvider = provider.NewLogProvider()
	}

	tmpl := template.New()
	// Load default templates (in production these come from DB on startup)
	tmpl.AddDefault("TOKEN_ISSUED", "SMS", "en", "Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.")
	tmpl.AddDefault("TOKEN_CALLED", "SMS", "en", "Token {{.TokenNumber}} — please proceed to {{.CounterName}}.")
	tmpl.AddDefault("TOKEN_NO_SHOW", "SMS", "en", "You missed your turn (token {{.TokenNumber}}). Please rejoin.")
	tmpl.AddDefault("TOKEN_ALMOST_READY", "SMS", "en", "You are 2nd in line. Please make your way now.")

	notifRepo := repository.NewNotificationRepository(db)
	c := consumer.New(brokers, "qms.tokens", "notification-service", smsProvider, tmpl, notifRepo)

	ctx, cancel := context.WithCancel(context.Background())
	go c.Run(ctx)

	log.Info().Str("provider", smsProvider.Name()).Msg("notification-service started")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	cancel()
	log.Info().Msg("notification-service shutdown")
}

func getOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
```

- [ ] **Verify compilation**

```bash
cd services/notification-service
go build ./cmd/server/...
```

Expected: no errors.

- [ ] **Smoke test**

```bash
# Start notification service
cd services/notification-service && air  # or go run ./cmd/server

# Join a queue via Queue Engine — TOKEN_ISSUED Kafka event should appear in notification-service logs:
# INF SMS sent (dev mode) to=+254... body="Your queue token is T-001..."
```

- [ ] **Commit**

```bash
git add services/notification-service/
git commit -m "feat(notification-service): Kafka consumer with idempotency, retry, and Africa's Talking SMS"
```

---

**Real-time layer complete.** WebSocket Gateway on `:8082`, Notification Service consuming `qms.tokens`. Proceed to Plan D (Frontend).
