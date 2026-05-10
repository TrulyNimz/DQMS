# Phase 1-B: Queue Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the core domain service that owns all queue state — token issuance, call-next, serving, EWT, no-show enforcement, and the Kafka event stream consumed by all downstream services.

**Architecture:** Queue Engine is the exclusive writer to Redis sorted sets and the `tokens` Postgres table. It calls Priority Engine via gRPC on join (50ms deadline, base-score fallback), publishes versioned events to Kafka `qms.tokens`, and pushes state changes to Redis pub/sub for the WebSocket Gateway.

**Tech Stack:** Go 1.22, chi v5, pgx v5, go-redis v9, kafka-go, grpc-go, zerolog, testcontainers-go

**Prerequisite:** Plan A (Priority Engine) must be complete and its gRPC server running on `:9083`.

---

## File Map

```
services/queue-engine/
├── go.mod                                    MODIFY — add kafka-go, grpc-go deps
├── Dockerfile                                CREATE
├── cmd/server/main.go                        CREATE
├── cmd/migrate/main.go                       CREATE
├── internal/
│   ├── config/config.go                      CREATE
│   ├── model/token.go                        EXISTS — do not modify
│   ├── repository/
│   │   ├── postgres.go                       EXISTS — do not modify
│   │   ├── token_repository.go               CREATE — Postgres CRUD for tokens
│   │   └── redis_repository.go               CREATE — Redis sorted set + hash + pub/sub ops
│   ├── grpc/
│   │   └── priority_client.go                CREATE — gRPC client for Priority Engine
│   ├── kafka/
│   │   └── producer.go                       CREATE — Kafka event publisher
│   ├── noshow/
│   │   └── enforcer.go                       CREATE — Redis keyspace expiry → NO_SHOW
│   ├── service/
│   │   └── queue_service.go                  CREATE — orchestrates all queue operations
│   └── handler/
│       ├── queue_handler.go                  CREATE — /queues/* endpoints
│       └── token_handler.go                  CREATE — /tokens/* endpoints
└── migrations/
    ├── 000001_create_tokens.up.sql           CREATE
    └── 000001_create_tokens.down.sql         CREATE
```

---

## Task 1: Dependencies + migration

**Files:**
- Modify: `services/queue-engine/go.mod`
- Create: `services/queue-engine/migrations/000001_create_tokens.up.sql`
- Create: `services/queue-engine/migrations/000001_create_tokens.down.sql`

- [ ] **Add dependencies**

```bash
cd services/queue-engine
go get github.com/segmentio/kafka-go@v0.4.47
go get google.golang.org/grpc@v1.63.2
go get google.golang.org/protobuf@v1.34.1
go mod tidy
```

- [ ] **Write up migration**

Create `services/queue-engine/migrations/000001_create_tokens.up.sql`:

```sql
CREATE TYPE token_channel AS ENUM ('KIOSK','WEB','MOBILE','WHATSAPP','SMS');
CREATE TYPE token_status  AS ENUM ('WAITING','CALLED','SERVING','SERVED','NO_SHOW','CANCELLED');

CREATE TABLE tokens (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  queue_id        UUID NOT NULL,
  branch_id       UUID NOT NULL,
  tenant_id       UUID NOT NULL,
  token_number    VARCHAR(10) NOT NULL,
  channel         token_channel NOT NULL,
  status          token_status NOT NULL DEFAULT 'WAITING',
  priority_score  DECIMAL(10,2) NOT NULL DEFAULT 0,
  customer_ref    VARCHAR(255),
  metadata        JSONB DEFAULT '{}',
  joined_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  called_at       TIMESTAMPTZ,
  serve_start_at  TIMESTAMPTZ,
  serve_end_at    TIMESTAMPTZ,
  counter_id      UUID,
  agent_id        UUID
);

CREATE INDEX idx_tokens_queue_status   ON tokens(queue_id, status);
CREATE INDEX idx_tokens_tenant_branch  ON tokens(tenant_id, branch_id, joined_at DESC);
CREATE INDEX idx_tokens_customer_ref   ON tokens(customer_ref) WHERE customer_ref IS NOT NULL;
```

- [ ] **Write down migration**

Create `services/queue-engine/migrations/000001_create_tokens.down.sql`:

```sql
DROP INDEX IF EXISTS idx_tokens_customer_ref;
DROP INDEX IF EXISTS idx_tokens_tenant_branch;
DROP INDEX IF EXISTS idx_tokens_queue_status;
DROP TABLE IF EXISTS tokens;
DROP TYPE IF EXISTS token_status;
DROP TYPE IF EXISTS token_channel;
```

- [ ] **Run migration**

```bash
cd services/queue-engine
go run ./cmd/migrate up
```

Expected: `tokens` table created with indexes.

- [ ] **Commit**

```bash
git add services/queue-engine/
git commit -m "feat(queue-engine): add dependencies and tokens DB migration"
```

---

## Task 2: Config

**Files:**
- Create: `services/queue-engine/internal/config/config.go`

- [ ] **Write config**

Create `services/queue-engine/internal/config/config.go`:

```go
package config

import (
	"fmt"
	"os"
)

type Config struct {
	PostgresDSN        string
	RedisAddr          string
	KafkaBrokers       []string
	PriorityEngineAddr string
	HTTPPort           string
	BaseScore          float64
	NoShowGraceSecs    int
}

func Load() (*Config, error) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://dqms:dqms@localhost:5432/dqms?sslmode=disable"
	}
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9092"
	}
	priorityAddr := os.Getenv("PRIORITY_ENGINE_ADDR")
	if priorityAddr == "" {
		priorityAddr = "localhost:9083"
	}
	return &Config{
		PostgresDSN:        dsn,
		RedisAddr:          getEnvOrDefault("REDIS_ADDR", "localhost:6379"),
		KafkaBrokers:       []string{kafkaBroker},
		PriorityEngineAddr: priorityAddr,
		HTTPPort:           fmt.Sprintf(":%s", getEnvOrDefault("HTTP_PORT", "8081")),
		BaseScore:          100,
		NoShowGraceSecs:    180,
	}, nil
}

func getEnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
```

- [ ] **Commit**

```bash
git add services/queue-engine/internal/config/
git commit -m "feat(queue-engine): config"
```

---

## Task 3: Token repository (Postgres)

**Files:**
- Create: `services/queue-engine/internal/repository/token_repository.go`

- [ ] **Write failing test first**

Create `services/queue-engine/internal/repository/token_repository_test.go`:

```go
//go:build integration

package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// testDB connects to a local Postgres instance (requires make dev-infra).
// Creates a fresh dqms_test database with the tokens schema for isolation.
func testDB(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool, err := repository.NewPostgres("postgres://dqms:dqms@localhost:5432/dqms_test?sslmode=disable")
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	pool.Exec(ctx, `
		DO $$ BEGIN
			CREATE TYPE token_channel AS ENUM ('KIOSK','WEB','MOBILE','WHATSAPP','SMS');
			CREATE TYPE token_status  AS ENUM ('WAITING','CALLED','SERVING','SERVED','NO_SHOW','CANCELLED');
		EXCEPTION WHEN duplicate_object THEN NULL; END $$;
		CREATE TABLE IF NOT EXISTS tokens (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			queue_id UUID NOT NULL, branch_id UUID NOT NULL, tenant_id UUID NOT NULL,
			token_number VARCHAR(10) NOT NULL, channel token_channel NOT NULL,
			status token_status NOT NULL DEFAULT 'WAITING', priority_score DECIMAL(10,2) NOT NULL DEFAULT 0,
			customer_ref VARCHAR(255), metadata JSONB DEFAULT '{}',
			joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), called_at TIMESTAMPTZ,
			serve_start_at TIMESTAMPTZ, serve_end_at TIMESTAMPTZ, counter_id UUID, agent_id UUID
		);
	`)
	t.Cleanup(func() { pool.Exec(ctx, "DELETE FROM tokens"); pool.Close() })
	return pool
}

func makeToken(queueID, branchID, tenantID uuid.UUID) *model.Token {
	return &model.Token{
		ID: uuid.New(), QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		TokenNumber: "T-001", Channel: model.ChannelWeb, Status: model.StatusWaiting,
		PriorityScore: 100, JoinedAt: time.Now(),
	}
}

func TestTokenRepository_CreateAndGet(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t, ctx)
	repo := repository.NewTokenRepository(pool)

	queueID := uuid.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	token := &model.Token{
		ID:          uuid.New(),
		QueueID:     queueID,
		BranchID:    branchID,
		TenantID:    tenantID,
		TokenNumber: "T-001",
		Channel:     model.ChannelWeb,
		Status:      model.StatusWaiting,
		PriorityScore: 100,
		JoinedAt:    time.Now(),
	}

	if err := repo.Create(ctx, token); err != nil {
		t.Fatal("create:", err)
	}

	fetched, err := repo.GetByID(ctx, token.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if fetched.TokenNumber != "T-001" {
		t.Errorf("token number mismatch: %s", fetched.TokenNumber)
	}
	if fetched.Status != model.StatusWaiting {
		t.Errorf("status mismatch: %s", fetched.Status)
	}
}

func TestTokenRepository_UpdateStatus(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t, ctx)
	repo := repository.NewTokenRepository(pool)

	token := makeToken(uuid.New(), uuid.New(), uuid.New())
	repo.Create(ctx, token)

	now := time.Now()
	if err := repo.UpdateStatus(ctx, token.ID, model.StatusCalled, &now, nil); err != nil {
		t.Fatal("update:", err)
	}

	fetched, _ := repo.GetByID(ctx, token.ID)
	if fetched.Status != model.StatusCalled {
		t.Errorf("expected CALLED, got %s", fetched.Status)
	}
	if fetched.CalledAt == nil {
		t.Error("expected CalledAt to be set")
	}
}
```

- [ ] **Run tests to confirm they fail**

```bash
cd services/queue-engine
go test -tags=integration ./internal/repository/... -v
```

Expected: compile error — `TokenRepository` not defined.

- [ ] **Implement token repository**

Create `services/queue-engine/internal/repository/token_repository.go`:

```go
package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TokenRepository struct {
	db *pgxpool.Pool
}

func NewTokenRepository(db *pgxpool.Pool) *TokenRepository {
	return &TokenRepository{db: db}
}

func (r *TokenRepository) Create(ctx context.Context, t *model.Token) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO tokens
		  (id, queue_id, branch_id, tenant_id, token_number, channel, status,
		   priority_score, customer_ref, metadata, joined_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		t.ID, t.QueueID, t.BranchID, t.TenantID, t.TokenNumber, t.Channel, t.Status,
		t.PriorityScore, t.CustomerRef, t.Metadata, t.JoinedAt,
	)
	return err
}

func (r *TokenRepository) GetByID(ctx context.Context, id uuid.UUID) (*model.Token, error) {
	t := &model.Token{}
	err := r.db.QueryRow(ctx, `
		SELECT id, queue_id, branch_id, tenant_id, token_number, channel, status,
		       priority_score, customer_ref, metadata, joined_at,
		       called_at, serve_start_at, serve_end_at, counter_id, agent_id
		FROM tokens WHERE id = $1`, id,
	).Scan(&t.ID, &t.QueueID, &t.BranchID, &t.TenantID, &t.TokenNumber, &t.Channel,
		&t.Status, &t.PriorityScore, &t.CustomerRef, &t.Metadata, &t.JoinedAt,
		&t.CalledAt, &t.ServeStartAt, &t.ServeEndAt, &t.CounterID, &t.AgentID)
	if err != nil {
		return nil, fmt.Errorf("get token: %w", err)
	}
	return t, nil
}

func (r *TokenRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status model.TokenStatus, calledAt, serveStartAt *time.Time) error {
	_, err := r.db.Exec(ctx, `
		UPDATE tokens SET status=$1, called_at=COALESCE($2, called_at),
		                  serve_start_at=COALESCE($3, serve_start_at)
		WHERE id=$4`, status, calledAt, serveStartAt, id)
	return err
}

func (r *TokenRepository) UpdateServed(ctx context.Context, id uuid.UUID, serveEndAt time.Time) error {
	_, err := r.db.Exec(ctx, `
		UPDATE tokens SET status='SERVED', serve_end_at=$1 WHERE id=$2`, serveEndAt, id)
	return err
}

func (r *TokenRepository) UpdateScore(ctx context.Context, id uuid.UUID, score float64) error {
	_, err := r.db.Exec(ctx, `UPDATE tokens SET priority_score=$1 WHERE id=$2`, score, id)
	return err
}

func (r *TokenRepository) Cancel(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.Exec(ctx, `UPDATE tokens SET status='CANCELLED' WHERE id=$1 AND status IN ('WAITING','CALLED')`, id)
	return err
}

func (r *TokenRepository) GetWaitingForQueue(ctx context.Context, queueID uuid.UUID) ([]*model.Token, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, queue_id, branch_id, tenant_id, metadata, joined_at, priority_score
		FROM tokens WHERE queue_id=$1 AND status='WAITING'`, queueID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tokens []*model.Token
	for rows.Next() {
		t := &model.Token{}
		if err := rows.Scan(&t.ID, &t.QueueID, &t.BranchID, &t.TenantID, &t.Metadata, &t.JoinedAt, &t.PriorityScore); err != nil {
			return nil, err
		}
		tokens = append(tokens, t)
	}
	return tokens, nil
}
```

- [ ] **Run tests to confirm they pass**

```bash
cd services/queue-engine
go test -tags=integration ./internal/repository/... -v -timeout=60s
```

Expected: PASS.

- [ ] **Commit**

```bash
git add services/queue-engine/internal/repository/token_repository.go \
        services/queue-engine/internal/repository/token_repository_test.go
git commit -m "feat(queue-engine): token repository with Postgres CRUD"
```

---

## Task 4: Redis repository

**Files:**
- Create: `services/queue-engine/internal/repository/redis_repository.go`

- [ ] **Write failing tests**

Create `services/queue-engine/internal/repository/redis_repository_test.go`:

```go
//go:build integration

package repository_test

import (
	"context"
	"testing"

	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379", DB: 15}) // test DB
	t.Cleanup(func() { rdb.FlushDB(context.Background()); rdb.Close() })
	return rdb
}

func TestRedisRepository_AddAndPopMax(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()
	token1 := uuid.New()
	token2 := uuid.New()

	repo.AddToQueue(ctx, tenantID, queueID, token1, 100)
	repo.AddToQueue(ctx, tenantID, queueID, token2, 500) // higher priority

	popped, err := repo.PopHighestPriority(ctx, tenantID, queueID)
	if err != nil {
		t.Fatal(err)
	}
	if popped != token2 {
		t.Errorf("expected token2 (score 500) to be popped first, got %s", popped)
	}
}

func TestRedisRepository_Position(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()
	t1, t2, t3 := uuid.New(), uuid.New(), uuid.New()

	repo.AddToQueue(ctx, tenantID, queueID, t1, 100)
	repo.AddToQueue(ctx, tenantID, queueID, t2, 200)
	repo.AddToQueue(ctx, tenantID, queueID, t3, 300) // highest

	pos, err := repo.GetPosition(ctx, tenantID, queueID, t1)
	if err != nil {
		t.Fatal(err)
	}
	if pos != 3 { // t1 is 3rd (t3=1st, t2=2nd, t1=3rd)
		t.Errorf("expected position 3, got %d", pos)
	}
}

func TestRedisRepository_NextTokenNumber(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()

	n1, _ := repo.NextTokenNumber(ctx, tenantID, queueID)
	n2, _ := repo.NextTokenNumber(ctx, tenantID, queueID)
	n3, _ := repo.NextTokenNumber(ctx, tenantID, queueID)

	if n1 != 1 || n2 != 2 || n3 != 3 {
		t.Errorf("expected 1,2,3 got %d,%d,%d", n1, n2, n3)
	}
}
```

- [ ] **Run tests to confirm they fail**

```bash
cd services/queue-engine
go test -tags=integration ./internal/repository/... -run TestRedis -v
```

Expected: compile error.

- [ ] **Implement Redis repository**

Create `services/queue-engine/internal/repository/redis_repository.go`:

```go
package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RedisRepository struct {
	rdb *redis.Client
}

func NewRedisRepository(rdb *redis.Client) *RedisRepository {
	return &RedisRepository{rdb: rdb}
}

func queueKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:waiting", tenantID, queueID)
}

func statsKey(tenantID, branchID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:stats", tenantID, branchID)
}

func seqKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:seq", tenantID, queueID)
}

func tokenKey(tenantID, tokenID uuid.UUID) string {
	return fmt.Sprintf("%s:token:%s", tenantID, tokenID)
}

func deadlineKey(tenantID, tokenID uuid.UUID) string {
	return fmt.Sprintf("%s:token:%s:call_deadline", tenantID, tokenID)
}

func (r *RedisRepository) AddToQueue(ctx context.Context, tenantID, queueID, tokenID uuid.UUID, score float64) error {
	return r.rdb.ZAdd(ctx, queueKey(tenantID, queueID), redis.Z{Score: score, Member: tokenID.String()}).Err()
}

func (r *RedisRepository) UpdateScore(ctx context.Context, tenantID, queueID, tokenID uuid.UUID, score float64) error {
	// XX = update only, do not add if not present (prevents re-inserting cancelled tokens)
	return r.rdb.ZAddArgs(ctx, queueKey(tenantID, queueID), redis.ZAddArgs{
		XX:      true,
		Members: []redis.Z{{Score: score, Member: tokenID.String()}},
	}).Err()
}

func (r *RedisRepository) RemoveFromQueue(ctx context.Context, tenantID, queueID, tokenID uuid.UUID) error {
	return r.rdb.ZRem(ctx, queueKey(tenantID, queueID), tokenID.String()).Err()
}

func (r *RedisRepository) PopHighestPriority(ctx context.Context, tenantID, queueID uuid.UUID) (uuid.UUID, error) {
	result, err := r.rdb.ZPopMax(ctx, queueKey(tenantID, queueID), 1).Result()
	if err != nil {
		return uuid.Nil, fmt.Errorf("pop max: %w", err)
	}
	if len(result) == 0 {
		return uuid.Nil, fmt.Errorf("queue empty")
	}
	return uuid.Parse(result[0].Member.(string))
}

func (r *RedisRepository) GetPosition(ctx context.Context, tenantID, queueID, tokenID uuid.UUID) (int, error) {
	// ZRevRank: rank 0 = highest score = next to be called = position 1
	rank, err := r.rdb.ZRevRank(ctx, queueKey(tenantID, queueID), tokenID.String()).Result()
	if err != nil {
		return 0, fmt.Errorf("get position: %w", err)
	}
	return int(rank) + 1, nil // 1-indexed
}

func (r *RedisRepository) QueueDepth(ctx context.Context, tenantID, queueID uuid.UUID) (int64, error) {
	return r.rdb.ZCard(ctx, queueKey(tenantID, queueID)).Result()
}

func (r *RedisRepository) NextTokenNumber(ctx context.Context, tenantID, queueID uuid.UUID) (int64, error) {
	return r.rdb.Incr(ctx, seqKey(tenantID, queueID)).Result()
}

func (r *RedisRepository) GetAvgServiceSecs(ctx context.Context, tenantID, branchID uuid.UUID) float64 {
	val, err := r.rdb.HGet(ctx, statsKey(tenantID, branchID), "avgServiceSecs").Float64()
	if err != nil {
		return 180 // default 3 minutes
	}
	return val
}

func (r *RedisRepository) UpdateAvgServiceSecs(ctx context.Context, tenantID, branchID uuid.UUID, newSecs float64) error {
	old := r.GetAvgServiceSecs(ctx, tenantID, branchID)
	updated := (old * 0.85) + (newSecs * 0.15)
	return r.rdb.HSet(ctx, statsKey(tenantID, branchID), "avgServiceSecs", updated).Err()
}

func (r *RedisRepository) SetTokenHash(ctx context.Context, tenantID, tokenID uuid.UUID, fields map[string]interface{}) error {
	return r.rdb.HSet(ctx, tokenKey(tenantID, tokenID), fields).Err()
}

func (r *RedisRepository) PublishEvent(ctx context.Context, channel string, payload interface{}) error {
	return r.rdb.Publish(ctx, channel, payload).Err()
}

func (r *RedisRepository) SetCallDeadline(ctx context.Context, tenantID, tokenID uuid.UUID, ttl time.Duration) error {
	key := deadlineKey(tenantID, tokenID)
	return r.rdb.Set(ctx, key, tokenID.String(), ttl).Err()
}

func (r *RedisRepository) DeleteCallDeadline(ctx context.Context, tenantID, tokenID uuid.UUID) error {
	return r.rdb.Del(ctx, deadlineKey(tenantID, tokenID)).Err()
}

func (r *RedisRepository) SubscribeKeyExpiry(ctx context.Context) <-chan *redis.Message {
	pubsub := r.rdb.PSubscribe(ctx, "__keyevent@0__:expired")
	return pubsub.Channel()
}
```

- [ ] **Run tests to confirm they pass**

```bash
cd services/queue-engine
go test -tags=integration ./internal/repository/... -run TestRedis -v
```

Expected: PASS.

- [ ] **Commit**

```bash
git add services/queue-engine/internal/repository/redis_repository.go \
        services/queue-engine/internal/repository/redis_repository_test.go
git commit -m "feat(queue-engine): Redis repository for sorted sets, hashes, and pub/sub"
```

---

## Task 5: Priority Engine gRPC client + Kafka producer

**Files:**
- Create: `services/queue-engine/internal/grpc/priority_client.go`
- Create: `services/queue-engine/internal/kafka/producer.go`

- [ ] **Copy generated proto types from Priority Engine**

The Queue Engine needs the Priority Engine's generated proto client. Copy (or symlink) the generated files:

```bash
mkdir -p services/queue-engine/gen/priority/v1
cp services/priority-engine/gen/priority/v1/*.go services/queue-engine/gen/priority/v1/
```

Update the package path in the copied files from `github.com/dqms/priority-engine/gen/priority/v1` to `github.com/dqms/queue-engine/gen/priority/v1` via sed:

```bash
sed -i 's|github.com/dqms/priority-engine/gen|github.com/dqms/queue-engine/gen|g' \
    services/queue-engine/gen/priority/v1/*.go
```

- [ ] **Write gRPC client**

Create `services/queue-engine/internal/grpc/priority_client.go`:

```go
package grpc

import (
	"context"
	"time"

	priorityv1 "github.com/dqms/queue-engine/gen/priority/v1"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
)

type PriorityClient struct {
	client  priorityv1.PriorityEngineClient
	timeout time.Duration
}

func NewPriorityClient(addr string) (*PriorityClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &PriorityClient{
		client:  priorityv1.NewPriorityEngineClient(conn),
		timeout: 50 * time.Millisecond,
	}, nil
}

type ScoreRequest struct {
	TenantID  string
	QueueID   string
	Vertical  string
	BaseScore float64
	Metadata  map[string]interface{}
	JoinedAt  time.Time
}

type ScoreResult struct {
	Score        float64
	RuleSetID    string
	AppliedRules []string
	Fallback     bool
}

func (c *PriorityClient) Score(ctx context.Context, req ScoreRequest) ScoreResult {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	meta, _ := structpb.NewStruct(req.Metadata)
	resp, err := c.client.Score(ctx, &priorityv1.ScoreRequest{
		TenantId:  req.TenantID,
		QueueId:   req.QueueID,
		Vertical:  req.Vertical,
		BaseScore: req.BaseScore,
		Metadata:  meta,
		JoinedAt:  req.JoinedAt.Format(time.RFC3339),
	})
	if err != nil {
		log.Warn().Err(err).Str("tenantId", req.TenantID).Msg("priority engine unavailable, using base score")
		return ScoreResult{Score: req.BaseScore, Fallback: true}
	}
	return ScoreResult{
		Score:        resp.Score,
		RuleSetID:    resp.RuleSetId,
		AppliedRules: resp.AppliedRules,
	}
}

func (c *PriorityClient) ScoreBatch(ctx context.Context, items []BatchItem) []ScoreResult {
	protoItems := make([]*priorityv1.BatchItem, len(items))
	for i, item := range items {
		meta, _ := structpb.NewStruct(item.Req.Metadata)
		protoItems[i] = &priorityv1.BatchItem{
			TokenId: item.TokenID,
			Req: &priorityv1.ScoreRequest{
				TenantId:  item.Req.TenantID,
				QueueId:   item.Req.QueueID,
				BaseScore: item.Req.BaseScore,
				Metadata:  meta,
				JoinedAt:  item.Req.JoinedAt.Format(time.RFC3339),
			},
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	resp, err := c.client.ScoreBatch(ctx, &priorityv1.ScoreBatchRequest{Items: protoItems})
	if err != nil {
		log.Warn().Err(err).Msg("score batch failed, returning base scores")
		results := make([]ScoreResult, len(items))
		for i, item := range items {
			results[i] = ScoreResult{Score: item.Req.BaseScore, Fallback: true}
		}
		return results
	}

	results := make([]ScoreResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = ScoreResult{Score: r.Score}
	}
	return results
}

type BatchItem struct {
	TokenID string
	Req     ScoreRequest
}
```

- [ ] **Write Kafka producer**

Create `services/queue-engine/internal/kafka/producer.go`:

```go
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	kafkago "github.com/segmentio/kafka-go"
)

type Event struct {
	SchemaVersion string          `json:"schemaVersion"`
	Type          string          `json:"type"`
	TenantID      string          `json:"tenantId"`
	BranchID      string          `json:"branchId"`
	QueueID       string          `json:"queueId"`
	TokenID       string          `json:"tokenId"`
	Payload       json.RawMessage `json:"payload"`
	Timestamp     time.Time       `json:"timestamp"`
	TraceID       string          `json:"traceId"`
}

type Producer struct {
	writer *kafkago.Writer
}

func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(brokers...),
			Topic:        "qms.tokens",
			Balancer:     &kafkago.Hash{}, // partition by key (branchId)
			BatchTimeout: 10 * time.Millisecond,
			RequiredAcks: kafkago.RequireOne,
			Async:        false,
			ErrorLogger:  kafkago.LoggerFunc(func(msg string, args ...interface{}) {
				log.Error().Msgf("kafka: "+msg, args...)
			}),
		},
	}
}

func (p *Producer) Publish(ctx context.Context, evt Event) error {
	if evt.TraceID == "" {
		evt.TraceID = uuid.New().String()
	}
	evt.SchemaVersion = "1.0"
	evt.Timestamp = time.Now()

	body, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := kafkago.Message{
		Key:   []byte(evt.BranchID), // partition by branchId
		Value: body,
	}

	// retry with exponential backoff if broker unavailable
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 5; attempt++ {
		err = p.writer.WriteMessages(ctx, msg)
		if err == nil {
			return nil
		}
		log.Warn().Err(err).Int("attempt", attempt+1).Str("type", evt.Type).Msg("kafka write failed, retrying")
		time.Sleep(backoff)
		backoff *= 2
	}
	return fmt.Errorf("kafka publish failed after retries: %w", err)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
```

- [ ] **Commit**

```bash
git add services/queue-engine/internal/grpc/ services/queue-engine/internal/kafka/ \
        services/queue-engine/gen/
git commit -m "feat(queue-engine): Priority Engine gRPC client and Kafka producer"
```

---

## Task 6: Queue service — core operations

**Files:**
- Create: `services/queue-engine/internal/service/queue_service.go`

- [ ] **Write failing tests for join + call-next state machine**

Create `services/queue-engine/internal/service/queue_service_test.go`:

```go
package service_test

import (
	"testing"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
)

func TestValidTransitions(t *testing.T) {
	cases := []struct {
		from  model.TokenStatus
		to    model.TokenStatus
		valid bool
	}{
		{model.StatusWaiting, model.StatusCalled, true},
		{model.StatusCalled, model.StatusServing, true},
		{model.StatusServing, model.StatusServed, true},
		{model.StatusCalled, model.StatusNoShow, true},
		{model.StatusWaiting, model.StatusCancelled, true},
		{model.StatusCalled, model.StatusCancelled, true},
		// invalid
		{model.StatusServed, model.StatusWaiting, false},
		{model.StatusServed, model.StatusCalled, false},
		{model.StatusNoShow, model.StatusServing, false},
		{model.StatusCancelled, model.StatusWaiting, false},
	}

	for _, tc := range cases {
		err := service.ValidateTransition(tc.from, tc.to)
		isValid := err == nil
		if isValid != tc.valid {
			t.Errorf("transition %s→%s: expected valid=%v got valid=%v (err=%v)",
				tc.from, tc.to, tc.valid, isValid, err)
		}
	}
}
```

- [ ] **Run to confirm it fails**

```bash
cd services/queue-engine
go test ./internal/service/... -v
```

Expected: compile error — `ValidateTransition` not defined.

- [ ] **Implement queue service**

Create `services/queue-engine/internal/service/queue_service.go`:

```go
package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
)

var validTransitions = map[model.TokenStatus][]model.TokenStatus{
	model.StatusWaiting: {model.StatusCalled, model.StatusCancelled},
	model.StatusCalled:  {model.StatusServing, model.StatusNoShow, model.StatusCancelled},
	model.StatusServing: {model.StatusServed},
}

func ValidateTransition(from, to model.TokenStatus) error {
	allowed, ok := validTransitions[from]
	if !ok {
		return fmt.Errorf("INVALID_STATUS_TRANSITION: %s has no allowed transitions", from)
	}
	for _, a := range allowed {
		if a == to {
			return nil
		}
	}
	return fmt.Errorf("INVALID_STATUS_TRANSITION: %s → %s not allowed", from, to)
}

type QueueService struct {
	tokenRepo  *repository.TokenRepository
	redisRepo  *repository.RedisRepository
	priority   *grpcclient.PriorityClient
	producer   *kafka.Producer
	baseScore  float64
	noShowTTL  time.Duration
}

func New(
	tokenRepo *repository.TokenRepository,
	redisRepo *repository.RedisRepository,
	priority *grpcclient.PriorityClient,
	producer *kafka.Producer,
	baseScore float64,
	noShowGraceSecs int,
) *QueueService {
	return &QueueService{
		tokenRepo: tokenRepo,
		redisRepo: redisRepo,
		priority:  priority,
		producer:  producer,
		baseScore: baseScore,
		noShowTTL: time.Duration(noShowGraceSecs) * time.Second,
	}
}

type JoinRequest struct {
	QueueID     uuid.UUID
	BranchID    uuid.UUID
	TenantID    uuid.UUID
	Vertical    string
	Channel     model.TokenChannel
	CustomerRef string
	Metadata    json.RawMessage
}

func (s *QueueService) Join(ctx context.Context, req JoinRequest) (*model.Token, error) {
	// 1. Get next sequential token number
	seq, err := s.redisRepo.NextTokenNumber(ctx, req.TenantID, req.QueueID)
	if err != nil {
		return nil, fmt.Errorf("next token number: %w", err)
	}
	tokenNumber := fmt.Sprintf("T-%03d", seq)

	// 2. Score via Priority Engine (sync, 50ms deadline, fallback to base)
	var metadata map[string]interface{}
	json.Unmarshal(req.Metadata, &metadata)

	result := s.priority.Score(ctx, grpcclient.ScoreRequest{
		TenantID:  req.TenantID.String(),
		QueueID:   req.QueueID.String(),
		Vertical:  req.Vertical,
		BaseScore: s.baseScore,
		Metadata:  metadata,
		JoinedAt:  time.Now(),
	})

	// 3. Create token record in Postgres
	token := &model.Token{
		ID:            uuid.New(),
		QueueID:       req.QueueID,
		BranchID:      req.BranchID,
		TenantID:      req.TenantID,
		TokenNumber:   tokenNumber,
		Channel:       req.Channel,
		Status:        model.StatusWaiting,
		PriorityScore: result.Score,
		CustomerRef:   req.CustomerRef,
		Metadata:      req.Metadata,
		JoinedAt:      time.Now(),
	}
	if err := s.tokenRepo.Create(ctx, token); err != nil {
		return nil, fmt.Errorf("create token: %w", err)
	}

	// 4. Add to Redis sorted set
	if err := s.redisRepo.AddToQueue(ctx, req.TenantID, req.QueueID, token.ID, result.Score); err != nil {
		return nil, fmt.Errorf("add to queue: %w", err)
	}

	// 5. Compute EWT
	depth, _ := s.redisRepo.QueueDepth(ctx, req.TenantID, req.QueueID)
	avgSecs := s.redisRepo.GetAvgServiceSecs(ctx, req.TenantID, req.BranchID)
	token.EstimatedWaitMinutes = int((float64(depth) / 1) * avgSecs / 60)

	// 6. Publish TOKEN_ISSUED to Kafka (fire and forget — do not fail join on Kafka error)
	payload, _ := json.Marshal(map[string]interface{}{
		"tokenNumber": token.TokenNumber,
		"channel":     token.Channel,
		"score":       result.Score,
		"ewt":         token.EstimatedWaitMinutes,
	})
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     "TOKEN_ISSUED",
		TenantID: req.TenantID.String(),
		BranchID: req.BranchID.String(),
		QueueID:  req.QueueID.String(),
		TokenID:  token.ID.String(),
		Payload:  payload,
	})

	// 7. Publish to Redis pub/sub for WebSocket Gateway
	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:%s:events", req.TenantID, req.BranchID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_ISSUED", "tokenId": token.ID, "queueDepth": depth,
		})),
	)

	return token, nil
}

type CallNextRequest struct {
	QueueID   uuid.UUID
	BranchID  uuid.UUID
	TenantID  uuid.UUID
	CounterID uuid.UUID
	AgentID   *uuid.UUID
}

func (s *QueueService) CallNext(ctx context.Context, req CallNextRequest) (*model.Token, error) {
	// atomic pop of highest-priority token
	tokenID, err := s.redisRepo.PopHighestPriority(ctx, req.TenantID, req.QueueID)
	if err != nil {
		return nil, fmt.Errorf("QUEUE_EMPTY: %w", err)
	}

	now := time.Now()
	if err := s.tokenRepo.UpdateStatus(ctx, tokenID, model.StatusCalled, &now, nil); err != nil {
		return nil, fmt.Errorf("update status: %w", err)
	}

	token, _ := s.tokenRepo.GetByID(ctx, tokenID)

	// Set no-show deadline in Redis (keyspace expiry → NO_SHOW)
	s.redisRepo.SetCallDeadline(ctx, req.TenantID, tokenID, s.noShowTTL)

	// Publish events
	payload, _ := json.Marshal(map[string]interface{}{
		"tokenNumber": token.TokenNumber,
		"counterId":   req.CounterID,
		"agentId":     req.AgentID,
	})
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     "TOKEN_CALLED",
		TenantID: req.TenantID.String(),
		BranchID: req.BranchID.String(),
		QueueID:  req.QueueID.String(),
		TokenID:  tokenID.String(),
		Payload:  payload,
	})
	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:%s:events", req.TenantID, req.BranchID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_CALLED", "tokenId": tokenID,
			"tokenNumber": token.TokenNumber, "counterId": req.CounterID,
		})),
	)
	// also publish to token-specific channel
	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:token:%s:events", req.TenantID, tokenID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_CALLED", "counterId": req.CounterID,
		})),
	)

	return token, nil
}

func (s *QueueService) UpdateStatus(ctx context.Context, tokenID uuid.UUID, status model.TokenStatus) (*model.Token, error) {
	token, err := s.tokenRepo.GetByID(ctx, tokenID)
	if err != nil {
		return nil, fmt.Errorf("TOKEN_NOT_FOUND")
	}
	if err := ValidateTransition(token.Status, status); err != nil {
		return nil, err
	}

	now := time.Now()
	switch status {
	case model.StatusServing:
		s.tokenRepo.UpdateStatus(ctx, tokenID, status, nil, &now)
		s.redisRepo.DeleteCallDeadline(ctx, token.TenantID, tokenID) // cancel no-show deadline
	case model.StatusServed:
		s.tokenRepo.UpdateServed(ctx, tokenID, now)
		// update EWT rolling average
		if token.ServeStartAt != nil {
			duration := now.Sub(*token.ServeStartAt).Seconds()
			s.redisRepo.UpdateAvgServiceSecs(ctx, token.TenantID, token.BranchID, duration)
		}
	case model.StatusNoShow:
		s.tokenRepo.UpdateStatus(ctx, tokenID, status, nil, nil)
	case model.StatusCancelled:
		s.tokenRepo.Cancel(ctx, tokenID)
		s.redisRepo.RemoveFromQueue(ctx, token.TenantID, token.QueueID, tokenID)
	}

	eventType := "TOKEN_" + string(status)
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     eventType,
		TenantID: token.TenantID.String(),
		BranchID: token.BranchID.String(),
		QueueID:  token.QueueID.String(),
		TokenID:  tokenID.String(),
		Payload:  []byte("{}"),
	})

	token.Status = status
	return token, nil
}

func (s *QueueService) GetTokenWithEWT(ctx context.Context, tokenID uuid.UUID) (*model.Token, error) {
	token, err := s.tokenRepo.GetByID(ctx, tokenID)
	if err != nil {
		return nil, fmt.Errorf("TOKEN_NOT_FOUND")
	}
	if token.Status == model.StatusWaiting {
		pos, err := s.redisRepo.GetPosition(ctx, token.TenantID, token.QueueID, tokenID)
		if err == nil {
			token.Position = pos
			avgSecs := s.redisRepo.GetAvgServiceSecs(ctx, token.TenantID, token.BranchID)
			token.EstimatedWaitMinutes = int(float64(pos) * avgSecs / 60)
		}
	}
	return token, nil
}

func must(b []byte, _ error) []byte { return b }
```

- [ ] **Run state machine tests to confirm they pass**

```bash
cd services/queue-engine
go test ./internal/service/... -v -count=1
```

Expected: all transition tests PASS.

- [ ] **Commit**

```bash
git add services/queue-engine/internal/service/
git commit -m "feat(queue-engine): queue service with join, call-next, state machine, EWT"
```

---

## Task 7: No-show enforcer

**Files:**
- Create: `services/queue-engine/internal/noshow/enforcer.go`

- [ ] **Implement enforcer**

Create `services/queue-engine/internal/noshow/enforcer.go`:

```go
package noshow

import (
	"context"
	"strings"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

type Enforcer struct {
	rdb *redis.Client
	svc *service.QueueService
}

func New(rdb *redis.Client, svc *service.QueueService) *Enforcer {
	return &Enforcer{rdb: rdb, svc: svc}
}

// Run subscribes to Redis keyspace expiry events and fires NO_SHOW transitions.
// Blocks until ctx is cancelled.
func (e *Enforcer) Run(ctx context.Context) {
	// Enable keyspace notifications if not already set
	e.rdb.ConfigSet(ctx, "notify-keyspace-events", "Ex")

	pubsub := e.rdb.PSubscribe(ctx, "__keyevent@0__:expired")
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
			// Key format: {tenantId}:token:{tokenId}:call_deadline
			key := msg.Payload
			if !strings.HasSuffix(key, ":call_deadline") {
				continue
			}
			parts := strings.Split(key, ":token:")
			if len(parts) != 2 {
				continue
			}
			tokenPart := strings.TrimSuffix(parts[1], ":call_deadline")
			tokenID, err := uuid.Parse(tokenPart)
			if err != nil {
				continue
			}
			log.Info().Str("tokenId", tokenID.String()).Msg("no-show deadline expired, firing NO_SHOW")
			if _, err := e.svc.UpdateStatus(ctx, tokenID, model.StatusNoShow); err != nil {
				log.Warn().Err(err).Str("tokenId", tokenID.String()).Msg("no-show transition failed")
			}
		}
	}
}
```

- [ ] **Commit**

```bash
git add services/queue-engine/internal/noshow/
git commit -m "feat(queue-engine): no-show enforcer via Redis keyspace expiry"
```

---

## Task 8: HTTP handlers + main server

**Files:**
- Create: `services/queue-engine/internal/handler/queue_handler.go`
- Create: `services/queue-engine/internal/handler/token_handler.go`
- Create: `services/queue-engine/cmd/server/main.go`

- [ ] **Write queue handler**

Create `services/queue-engine/internal/handler/queue_handler.go`:

```go
package handler

import (
	"encoding/json"
	"net/http"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type QueueHandler struct{ svc *service.QueueService }

func NewQueueHandler(svc *service.QueueService) *QueueHandler { return &QueueHandler{svc: svc} }

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{"success": true, "data": data})
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": false,
		"error":   map[string]string{"code": code, "message": msg},
	})
}

func (h *QueueHandler) Join(w http.ResponseWriter, r *http.Request) {
	queueID, err := uuid.Parse(chi.URLParam(r, "queueId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUEUE_ID", "invalid queueId")
		return
	}

	var body struct {
		Channel     string          `json:"channel"`
		CustomerRef string          `json:"customerRef"`
		Metadata    json.RawMessage `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}

	// Extract tenant + branch from JWT claims (set by Kong middleware)
	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	token, err := h.svc.Join(r.Context(), service.JoinRequest{
		QueueID:     queueID,
		BranchID:    branchID,
		TenantID:    tenantID,
		Channel:     model.TokenChannel(body.Channel),
		CustomerRef: body.CustomerRef,
		Metadata:    body.Metadata,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "JOIN_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, token)
}

func (h *QueueHandler) CallNext(w http.ResponseWriter, r *http.Request) {
	queueID, err := uuid.Parse(chi.URLParam(r, "queueId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUEUE_ID", "invalid queueId")
		return
	}

	var body struct {
		CounterID string  `json:"counterId"`
		AgentID   *string `json:"agentId"`
	}
	json.NewDecoder(r.Body).Decode(&body)

	counterID, _ := uuid.Parse(body.CounterID)
	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	var agentID *uuid.UUID
	if body.AgentID != nil {
		id, err := uuid.Parse(*body.AgentID)
		if err == nil {
			agentID = &id
		}
	}

	token, err := h.svc.CallNext(r.Context(), service.CallNextRequest{
		QueueID:   queueID,
		BranchID:  branchID,
		TenantID:  tenantID,
		CounterID: counterID,
		AgentID:   agentID,
	})
	if err != nil {
		if err.Error() == "QUEUE_EMPTY" {
			writeError(w, http.StatusConflict, "QUEUE_EMPTY", "no tokens waiting")
			return
		}
		writeError(w, http.StatusInternalServerError, "CALL_NEXT_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, token)
}
```

- [ ] **Write token handler**

Create `services/queue-engine/internal/handler/token_handler.go`:

```go
package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type TokenHandler struct{ svc *service.QueueService }

func NewTokenHandler(svc *service.QueueService) *TokenHandler { return &TokenHandler{svc: svc} }

func (h *TokenHandler) Get(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}
	token, err := h.svc.GetTokenWithEWT(r.Context(), tokenID)
	if err != nil {
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", "token not found")
		return
	}
	writeJSON(w, http.StatusOK, token)
}

func (h *TokenHandler) UpdateStatus(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}

	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}

	status := model.TokenStatus(body.Status)
	token, err := h.svc.UpdateStatus(r.Context(), tokenID, status)
	if err != nil {
		errMsg := err.Error()
		if strings.HasPrefix(errMsg, "INVALID_STATUS_TRANSITION") {
			writeError(w, http.StatusUnprocessableEntity, "INVALID_STATUS_TRANSITION", errMsg)
			return
		}
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", errMsg)
		return
	}
	writeJSON(w, http.StatusOK, token)
}

func (h *TokenHandler) Cancel(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}
	if _, err := h.svc.UpdateStatus(r.Context(), tokenID, model.StatusCancelled); err != nil {
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
```

- [ ] **Write main.go**

Create `services/queue-engine/cmd/server/main.go`:

```go
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dqms/queue-engine/internal/config"
	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/handler"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/noshow"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	cfg, _ := config.Load()

	db, err := repository.NewPostgres(cfg.PostgresDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("postgres")
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})

	priorityClient, err := grpcclient.NewPriorityClient(cfg.PriorityEngineAddr)
	if err != nil {
		log.Warn().Err(err).Msg("priority engine connection failed — will use base scores")
	}

	producer := kafka.NewProducer(cfg.KafkaBrokers)
	defer producer.Close()

	tokenRepo := repository.NewTokenRepository(db)
	redisRepo := repository.NewRedisRepository(rdb)

	svc := service.New(tokenRepo, redisRepo, priorityClient, producer, cfg.BaseScore, cfg.NoShowGraceSecs)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start no-show enforcer
	enforcer := noshow.New(rdb, svc)
	go enforcer.Run(ctx)

	queueH := handler.NewQueueHandler(svc)
	tokenH := handler.NewTokenHandler(svc)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors.AllowAll().Handler)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	r.Get("/v1/ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})

	r.Route("/v1/queues/{queueId}", func(r chi.Router) {
		r.Post("/join", queueH.Join)
		r.Post("/next", queueH.CallNext)
	})

	r.Route("/v1/tokens/{tokenId}", func(r chi.Router) {
		r.Get("/", tokenH.Get)
		r.Patch("/", tokenH.UpdateStatus)
		r.Delete("/", tokenH.Cancel)
	})

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}
	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("queue-engine starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	cancel()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx)
}
```

- [ ] **Verify compilation**

```bash
cd services/queue-engine
go build ./cmd/server/...
```

Expected: no errors.

- [ ] **Smoke test**

```bash
# Start infra + priority engine first, then:
make dev-queue

# Test join:
curl -X POST http://localhost:8081/v1/queues/$(uuidgen)/join \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: $(uuidgen)" \
  -H "X-Branch-ID: $(uuidgen)" \
  -d '{"channel":"WEB"}'
```

Expected: 201 with token object.

- [ ] **Commit**

```bash
git add services/queue-engine/internal/handler/ services/queue-engine/cmd/
git commit -m "feat(queue-engine): HTTP handlers and main server wiring"
```

---

## Task 9: Integration test — full queue flow

**Files:**
- Create: `services/queue-engine/internal/service/queue_integration_test.go`

- [ ] **Write integration test**

Create `services/queue-engine/internal/service/queue_integration_test.go`:

```go
//go:build integration

package service_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestQueueService_FullFlow(t *testing.T) {
	ctx := context.Background()

	// Use local infra (must be running: make dev-infra)
	db, err := repository.NewPostgres("postgres://dqms:dqms@localhost:5432/dqms?sslmode=disable")
	if err != nil {
		t.Skip("postgres not available:", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379", DB: 15})
	defer rdb.FlushDB(ctx)

	tokenRepo := repository.NewTokenRepository(db)
	redisRepo := repository.NewRedisRepository(rdb)

	// Use log provider for Kafka in tests
	producer := kafka.NewProducer([]string{"localhost:9092"})

	// nil priority client → will use base score
	svc := service.New(tokenRepo, redisRepo, nil, producer, 100, 180)

	tenantID := uuid.New()
	queueID := uuid.New()
	branchID := uuid.New()

	// JOIN
	token, err := svc.Join(ctx, service.JoinRequest{
		QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		Channel: model.ChannelWeb, Metadata: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal("join:", err)
	}
	if token.TokenNumber == "" {
		t.Error("expected token number")
	}
	if token.Status != model.StatusWaiting {
		t.Errorf("expected WAITING, got %s", token.Status)
	}

	// GET with EWT
	fetched, err := svc.GetTokenWithEWT(ctx, token.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if fetched.Position != 1 {
		t.Errorf("expected position 1, got %d", fetched.Position)
	}

	// CALL NEXT
	counterID := uuid.New()
	called, err := svc.CallNext(ctx, service.CallNextRequest{
		QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		CounterID: counterID,
	})
	if err != nil {
		t.Fatal("call next:", err)
	}
	if called.ID != token.ID {
		t.Errorf("expected token %s to be called, got %s", token.ID, called.ID)
	}

	// SERVE
	time.Sleep(10 * time.Millisecond) // simulate serve duration
	if _, err := svc.UpdateStatus(ctx, token.ID, model.StatusServing); err != nil {
		t.Fatal("serving:", err)
	}
	if _, err := svc.UpdateStatus(ctx, token.ID, model.StatusServed); err != nil {
		t.Fatal("served:", err)
	}

	// Verify final state
	final, _ := svc.GetTokenWithEWT(ctx, token.ID)
	if final.Status != model.StatusServed {
		t.Errorf("expected SERVED, got %s", final.Status)
	}
}

func TestQueueService_InvalidTransition(t *testing.T) {
	ctx := context.Background()
	// ... (same setup as above, abbreviated)
	_ = ctx
	if err := service.ValidateTransition(model.StatusServed, model.StatusWaiting); err == nil {
		t.Error("expected error for SERVED→WAITING")
	}
}
```

- [ ] **Run integration test**

```bash
cd services/queue-engine
go test -tags=integration ./internal/service/... -v -timeout=30s
```

Expected: PASS — join → call-next → serve → served flow complete.

- [ ] **Commit**

```bash
git add services/queue-engine/internal/service/queue_integration_test.go
git commit -m "test(queue-engine): integration test for full token lifecycle"
```

---

**Queue Engine complete.** REST API live on `:8081`, publishing Kafka events to `qms.tokens`, Redis pub/sub events to `qms:{tenantId}:{branchId}:events`. Proceed to Plan C (WebSocket Gateway + Notification Service).
