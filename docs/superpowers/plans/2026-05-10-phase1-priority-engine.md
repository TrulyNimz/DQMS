# Phase 1-A: Priority Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a standalone gRPC + REST service that evaluates configurable priority rules per tenant and supports hot-reload without restart.

**Architecture:** Priority rules are stored in PostgreSQL, cached in-memory with `sync.RWMutex`, and invalidated via Redis pub/sub. The gRPC `Score()` RPC is the hot path (called by Queue Engine on every join). The REST admin API manages rule CRUD, preview, activate, and rollback.

**Tech Stack:** Go 1.22, chi v5, pgx v5, go-redis v9, zerolog, protobuf/grpc-go, testcontainers-go

**Prerequisite:** Phase 0 must be verified end-to-end (see spec §9) before starting this plan.

---

## File Map

```
services/priority-engine/
├── go.mod                                    MODIFY — add grpc, protobuf deps
├── Dockerfile                                CREATE
├── .air.toml                                 already exists
├── cmd/server/main.go                        CREATE — wires everything together
├── proto/priority/v1/priority.proto          CREATE — gRPC service contract
├── internal/
│   ├── config/config.go                      CREATE — env var config
│   ├── model/rule.go                         CREATE — RuleSet, Rule, RuleKind types
│   ├── repository/
│   │   ├── postgres.go                       CREATE — connection pool
│   │   └── rule_repository.go               CREATE — CRUD on priority_rule_sets
│   ├── evaluator/
│   │   ├── evaluator.go                      CREATE — rule evaluation engine
│   │   └── evaluator_test.go                CREATE — table-driven unit tests
│   ├── cache/
│   │   └── rule_cache.go                    CREATE — in-memory cache + Redis invalidation
│   ├── grpc/
│   │   └── score_handler.go                 CREATE — implements PriorityEngineServer
│   ├── handler/
│   │   └── rule_handler.go                  CREATE — REST CRUD + preview/activate/rollback
│   └── service/
│       └── priority_service.go              CREATE — orchestrates cache + repo + evaluator
└── migrations/
    ├── 000001_create_priority_rule_sets.up.sql   CREATE
    └── 000001_create_priority_rule_sets.down.sql CREATE
```

---

## Task 1: Proto contract + Go generation

**Files:**
- Create: `services/priority-engine/proto/priority/v1/priority.proto`
- Modify: `services/priority-engine/go.mod`

- [ ] **Add gRPC dependencies to go.mod**

```bash
cd services/priority-engine
go get google.golang.org/grpc@v1.63.2
go get google.golang.org/protobuf@v1.34.1
go get google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0
go mod tidy
```

- [ ] **Write the proto file**

Create `services/priority-engine/proto/priority/v1/priority.proto`:

```protobuf
syntax = "proto3";

package priority.v1;

option go_package = "github.com/dqms/priority-engine/gen/priority/v1;priorityv1";

import "google/protobuf/struct.proto";

service PriorityEngine {
  rpc Score      (ScoreRequest)      returns (ScoreResponse);
  rpc ScoreBatch (ScoreBatchRequest) returns (ScoreBatchResponse);
  rpc Health     (HealthRequest)     returns (HealthResponse);
}

message ScoreRequest {
  string tenant_id  = 1;
  string queue_id   = 2;
  string vertical   = 3;
  double base_score = 4;
  google.protobuf.Struct metadata = 5;
  string joined_at  = 6;
}

message ScoreResponse {
  double score                   = 1;
  string rule_set_id             = 2;
  repeated string applied_rules  = 3;
}

message BatchItem {
  string token_id  = 1;
  ScoreRequest req = 2;
}

message ScoreBatchRequest {
  repeated BatchItem items = 1;
}

message BatchResult {
  string token_id = 1;
  double score    = 2;
}

message ScoreBatchResponse {
  repeated BatchResult results = 1;
}

message HealthRequest {}
message HealthResponse { bool ok = 1; }
```

- [ ] **Generate Go code from proto**

```bash
# Install tools if missing
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

cd services/priority-engine
mkdir -p gen/priority/v1
protoc --go_out=gen --go_opt=paths=source_relative \
       --go-grpc_out=gen --go-grpc_opt=paths=source_relative \
       proto/priority/v1/priority.proto
```

Expected: `gen/priority/v1/priority.pb.go` and `gen/priority/v1/priority_grpc.pb.go` created.

- [ ] **Commit**

```bash
git add services/priority-engine/
git commit -m "feat(priority-engine): add gRPC proto contract and generated code"
```

---

## Task 2: Config + DB migration

**Files:**
- Create: `services/priority-engine/internal/config/config.go`
- Create: `services/priority-engine/migrations/000001_create_priority_rule_sets.up.sql`
- Create: `services/priority-engine/migrations/000001_create_priority_rule_sets.down.sql`

- [ ] **Write config**

Create `services/priority-engine/internal/config/config.go`:

```go
package config

import (
	"fmt"
	"os"
)

type Config struct {
	PostgresDSN string
	RedisAddr   string
	HTTPPort    string
	GRPCPort    string
	LogLevel    string
}

func Load() (*Config, error) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://dqms:dqms@localhost:5432/dqms?sslmode=disable"
	}
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8083"
	}
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "9083"
	}
	return &Config{
		PostgresDSN: dsn,
		RedisAddr:   redisAddr,
		HTTPPort:    fmt.Sprintf(":%s", httpPort),
		GRPCPort:    fmt.Sprintf(":%s", grpcPort),
		LogLevel:    os.Getenv("LOG_LEVEL"),
	}, nil
}
```

- [ ] **Write up migration**

Create `services/priority-engine/migrations/000001_create_priority_rule_sets.up.sql`:

```sql
CREATE TABLE priority_rule_sets (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    UUID NOT NULL,
  queue_id     UUID,
  vertical     VARCHAR(20) NOT NULL CHECK (vertical IN ('HOSPITAL','AIRPORT','BANK')),
  name         VARCHAR(100) NOT NULL,
  version      INT NOT NULL DEFAULT 1,
  is_active    BOOLEAN NOT NULL DEFAULT false,
  rules        JSONB NOT NULL DEFAULT '[]',
  max_score    DECIMAL(12,2) NOT NULL DEFAULT 99999,
  created_by   UUID,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  activated_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX idx_one_active_ruleset
  ON priority_rule_sets(tenant_id, COALESCE(queue_id, '00000000-0000-0000-0000-000000000000'::uuid))
  WHERE is_active = true;

CREATE INDEX idx_rule_sets_tenant ON priority_rule_sets(tenant_id, vertical);

CREATE TABLE priority_rule_set_audit (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  rule_set_id  UUID NOT NULL REFERENCES priority_rule_sets(id),
  action       VARCHAR(20) NOT NULL,
  actor_id     UUID,
  old_state    JSONB,
  new_state    JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

- [ ] **Write down migration**

Create `services/priority-engine/migrations/000001_create_priority_rule_sets.down.sql`:

```sql
DROP TABLE IF EXISTS priority_rule_set_audit;
DROP INDEX IF EXISTS idx_one_active_ruleset;
DROP INDEX IF EXISTS idx_rule_sets_tenant;
DROP TABLE IF EXISTS priority_rule_sets;
```

- [ ] **Run migration**

```bash
cd services/priority-engine
go run ./cmd/migrate up
```

Expected: `priority_rule_sets` and `priority_rule_set_audit` tables created.

- [ ] **Commit**

```bash
git add services/priority-engine/
git commit -m "feat(priority-engine): add config and DB migration for rule sets"
```

---

## Task 3: Rule model + evaluator (TDD)

**Files:**
- Create: `services/priority-engine/internal/model/rule.go`
- Create: `services/priority-engine/internal/evaluator/evaluator.go`
- Create: `services/priority-engine/internal/evaluator/evaluator_test.go`

- [ ] **Write the model**

Create `services/priority-engine/internal/model/rule.go`:

```go
package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type RuleKind string

const (
	RuleKindExactMatch RuleKind = "EXACT_MATCH"
	RuleKindThreshold  RuleKind = "THRESHOLD"
	RuleKindRange      RuleKind = "RANGE"
	RuleKindTimeDecay  RuleKind = "TIME_DECAY"
	RuleKindBoolFlag   RuleKind = "BOOL_FLAG"
	RuleKindPenalty    RuleKind = "PENALTY"
)

type Rule struct {
	Kind       RuleKind    `json:"kind"`
	Field      string      `json:"field"`
	Value      interface{} `json:"value,omitempty"`
	Threshold  float64     `json:"threshold,omitempty"`
	Min        float64     `json:"min,omitempty"`
	Max        float64     `json:"max,omitempty"`
	Multiplier float64     `json:"multiplier,omitempty"`
	Bonus      float64     `json:"bonus,omitempty"`
	Priority   int         `json:"priority"`
}

type RuleSet struct {
	ID          uuid.UUID       `json:"id" db:"id"`
	TenantID    uuid.UUID       `json:"tenantId" db:"tenant_id"`
	QueueID     *uuid.UUID      `json:"queueId,omitempty" db:"queue_id"`
	Vertical    string          `json:"vertical" db:"vertical"`
	Name        string          `json:"name" db:"name"`
	Version     int             `json:"version" db:"version"`
	IsActive    bool            `json:"isActive" db:"is_active"`
	Rules       json.RawMessage `json:"rules" db:"rules"`
	MaxScore    float64         `json:"maxScore" db:"max_score"`
	CreatedBy   *uuid.UUID      `json:"createdBy,omitempty" db:"created_by"`
	CreatedAt   time.Time       `json:"createdAt" db:"created_at"`
	ActivatedAt *time.Time      `json:"activatedAt,omitempty" db:"activated_at"`
}

type ScoreInput struct {
	TenantID  string
	QueueID   string
	Vertical  string
	BaseScore float64
	Metadata  map[string]interface{}
	JoinedAt  time.Time
}

type ScoreOutput struct {
	Score        float64
	RuleSetID    string
	AppliedRules []string
}
```

- [ ] **Write the failing tests first**

Create `services/priority-engine/internal/evaluator/evaluator_test.go`:

```go
package evaluator_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
)

func rules(rs ...model.Rule) json.RawMessage {
	b, _ := json.Marshal(rs)
	return b
}

func TestEvaluator_ExactMatch(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind:     model.RuleKindExactMatch,
			Field:    "triageLevel",
			Value:    float64(1),
			Bonus:    10000,
			Priority: 1,
		}),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"triageLevel": float64(1)},
		JoinedAt: time.Now(),
	}
	out, err := ev.Evaluate(ruleSet, input)
	if err != nil {
		t.Fatal(err)
	}
	if out.Score != 10000 {
		t.Errorf("expected 10000, got %f", out.Score)
	}
	if len(out.AppliedRules) != 1 {
		t.Errorf("expected 1 applied rule, got %d", len(out.AppliedRules))
	}
}

func TestEvaluator_ExactMatch_NoMatch(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindExactMatch, Field: "triageLevel",
			Value: float64(1), Bonus: 10000, Priority: 1,
		}),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"triageLevel": float64(3)},
		JoinedAt: time.Now(),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	if out.Score != 0 {
		t.Errorf("expected 0, got %f", out.Score)
	}
}

func TestEvaluator_BoolFlag(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindBoolFlag, Field: "isElderly",
			Bonus: 200, Priority: 1,
		}),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"isElderly": true},
		JoinedAt: time.Now(),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	if out.Score != 200 {
		t.Errorf("expected 200, got %f", out.Score)
	}
}

func TestEvaluator_Threshold(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindThreshold, Field: "minutesToDeparture",
			Threshold: 45, Bonus: 8000, Priority: 1,
		}),
	}
	// under threshold → bonus applied
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"minutesToDeparture": float64(30)},
		JoinedAt: time.Now(),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	if out.Score != 8000 {
		t.Errorf("expected 8000, got %f", out.Score)
	}
	// over threshold → no bonus
	input.Metadata["minutesToDeparture"] = float64(60)
	out, _ = ev.Evaluate(ruleSet, input)
	if out.Score != 0 {
		t.Errorf("expected 0, got %f", out.Score)
	}
}

func TestEvaluator_TimeDecay(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindTimeDecay, Multiplier: 10, Priority: 1,
		}),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{},
		JoinedAt: time.Now().Add(-6 * time.Minute),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	// 6 minutes waited × 10 = 60
	if out.Score < 59 || out.Score > 61 {
		t.Errorf("expected ~60, got %f", out.Score)
	}
}

func TestEvaluator_MaxScore_Capped(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 500,
		Rules: rules(model.Rule{
			Kind: model.RuleKindExactMatch, Field: "triageLevel",
			Value: float64(1), Bonus: 10000, Priority: 1,
		}),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"triageLevel": float64(1)},
		JoinedAt: time.Now(),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	if out.Score != 500 {
		t.Errorf("expected 500 (capped), got %f", out.Score)
	}
}

func TestEvaluator_Penalty(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(
			model.Rule{Kind: model.RuleKindExactMatch, Field: "seg", Value: "PREMIUM", Bonus: 4000, Priority: 1},
			model.Rule{Kind: model.RuleKindPenalty, Field: "noShowHistory", Bonus: 500, Priority: 2},
		),
	}
	input := model.ScoreInput{
		Metadata: map[string]interface{}{"seg": "PREMIUM", "noShowHistory": true},
		JoinedAt: time.Now(),
	}
	out, _ := ev.Evaluate(ruleSet, input)
	if out.Score != 3500 {
		t.Errorf("expected 3500 (4000-500), got %f", out.Score)
	}
}
```

- [ ] **Run tests to confirm they fail**

```bash
cd services/priority-engine
go test ./internal/evaluator/... -v
```

Expected: compile error — `evaluator` package doesn't exist yet.

- [ ] **Implement the evaluator**

Create `services/priority-engine/internal/evaluator/evaluator.go`:

```go
package evaluator

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/dqms/priority-engine/internal/model"
)

type Evaluator struct{}

func New() *Evaluator { return &Evaluator{} }

func (e *Evaluator) Evaluate(rs *model.RuleSet, input model.ScoreInput) (model.ScoreOutput, error) {
	var rules []model.Rule
	if err := json.Unmarshal(rs.Rules, &rules); err != nil {
		return model.ScoreOutput{}, fmt.Errorf("parsing rules: %w", err)
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].Priority < rules[j].Priority })

	var score float64
	var applied []string

	for _, r := range rules {
		bonus, ok := applyRule(r, input)
		if !ok {
			continue
		}
		score += bonus
		applied = append(applied, fmt.Sprintf("%s:%s:%+.0f", r.Kind, r.Field, bonus))
	}

	if score > rs.MaxScore {
		score = rs.MaxScore
	}
	if score < 0 {
		score = 0
	}

	return model.ScoreOutput{
		Score:        score,
		RuleSetID:    rs.ID.String(),
		AppliedRules: applied,
	}, nil
}

func applyRule(r model.Rule, input model.ScoreInput) (float64, bool) {
	switch r.Kind {
	case model.RuleKindExactMatch:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if fmt.Sprintf("%v", v) == fmt.Sprintf("%v", r.Value) {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindBoolFlag:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if b, isBool := v.(bool); isBool && b {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindThreshold:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		fv, ok := toFloat(v)
		if !ok {
			return 0, false
		}
		if fv < r.Threshold {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindRange:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		fv, ok := toFloat(v)
		if !ok {
			return 0, false
		}
		if fv >= r.Min && fv <= r.Max {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindTimeDecay:
		waited := time.Since(input.JoinedAt).Minutes()
		return math.Round(waited*r.Multiplier*100) / 100, true

	case model.RuleKindPenalty:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if b, isBool := v.(bool); isBool && b {
			return -r.Bonus, true
		}
		return 0, false
	}
	return 0, false
}

func toFloat(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	}
	return 0, false
}
```

- [ ] **Run tests to confirm they pass**

```bash
cd services/priority-engine
go test ./internal/evaluator/... -v -count=1
```

Expected: all 6 tests PASS.

- [ ] **Commit**

```bash
git add services/priority-engine/internal/
git commit -m "feat(priority-engine): rule model and evaluator with unit tests"
```

---

## Task 4: Rule repository (Postgres CRUD)

**Files:**
- Create: `services/priority-engine/internal/repository/postgres.go`
- Create: `services/priority-engine/internal/repository/rule_repository.go`

- [ ] **Write postgres connection helper**

Create `services/priority-engine/internal/repository/postgres.go`:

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
	cfg.MaxConns = 10
	cfg.MinConns = 2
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

- [ ] **Write rule repository**

Create `services/priority-engine/internal/repository/rule_repository.go`:

```go
package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dqms/priority-engine/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type RuleRepository struct {
	db *pgxpool.Pool
}

func NewRuleRepository(db *pgxpool.Pool) *RuleRepository {
	return &RuleRepository{db: db}
}

func (r *RuleRepository) Create(ctx context.Context, rs *model.RuleSet) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO priority_rule_sets (id, tenant_id, queue_id, vertical, name, rules, max_score, created_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		rs.ID, rs.TenantID, rs.QueueID, rs.Vertical, rs.Name, rs.Rules, rs.MaxScore, rs.CreatedBy,
	)
	return err
}

func (r *RuleRepository) GetByID(ctx context.Context, id uuid.UUID) (*model.RuleSet, error) {
	rs := &model.RuleSet{}
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, queue_id, vertical, name, version, is_active, rules,
		       max_score, created_by, created_at, activated_at
		FROM priority_rule_sets WHERE id = $1`, id,
	).Scan(&rs.ID, &rs.TenantID, &rs.QueueID, &rs.Vertical, &rs.Name, &rs.Version,
		&rs.IsActive, &rs.Rules, &rs.MaxScore, &rs.CreatedBy, &rs.CreatedAt, &rs.ActivatedAt)
	if err != nil {
		return nil, fmt.Errorf("get rule set: %w", err)
	}
	return rs, nil
}

func (r *RuleRepository) GetActiveForTenant(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error) {
	// queue-specific rule set overrides tenant-wide default
	rs := &model.RuleSet{}
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, queue_id, vertical, name, version, is_active, rules, max_score, created_at, activated_at
		FROM priority_rule_sets
		WHERE tenant_id = $1 AND is_active = true
		ORDER BY (queue_id = $2) DESC NULLS LAST
		LIMIT 1`, tenantID, queueID,
	).Scan(&rs.ID, &rs.TenantID, &rs.QueueID, &rs.Vertical, &rs.Name, &rs.Version,
		&rs.IsActive, &rs.Rules, &rs.MaxScore, &rs.CreatedAt, &rs.ActivatedAt)
	if err != nil {
		return nil, fmt.Errorf("get active rule set: %w", err)
	}
	return rs, nil
}

func (r *RuleRepository) Update(ctx context.Context, rs *model.RuleSet) error {
	_, err := r.db.Exec(ctx, `
		UPDATE priority_rule_sets
		SET name=$1, rules=$2, max_score=$3, version=version+1
		WHERE id=$4 AND is_active=false`,
		rs.Name, rs.Rules, rs.MaxScore, rs.ID)
	return err
}

func (r *RuleRepository) Activate(ctx context.Context, id, tenantID uuid.UUID, queueID *uuid.UUID, actorID *uuid.UUID) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	now := time.Now()

	// deactivate current active rule set for this tenant+queue
	_, err = tx.Exec(ctx, `
		UPDATE priority_rule_sets SET is_active=false
		WHERE tenant_id=$1 AND is_active=true
		  AND (queue_id=$2 OR (queue_id IS NULL AND $2 IS NULL))`,
		tenantID, queueID)
	if err != nil {
		return fmt.Errorf("deactivate current: %w", err)
	}

	// activate new rule set
	_, err = tx.Exec(ctx, `
		UPDATE priority_rule_sets SET is_active=true, activated_at=$1 WHERE id=$2`,
		now, id)
	if err != nil {
		return fmt.Errorf("activate new: %w", err)
	}

	// write audit record
	newState, _ := json.Marshal(map[string]interface{}{"action": "activate", "ruleSetId": id})
	_, err = tx.Exec(ctx, `
		INSERT INTO priority_rule_set_audit (rule_set_id, action, actor_id, new_state)
		VALUES ($1, 'ACTIVATE', $2, $3)`,
		id, actorID, newState)
	if err != nil {
		return fmt.Errorf("audit record: %w", err)
	}

	return tx.Commit(ctx)
}

func (r *RuleRepository) ListAudit(ctx context.Context, ruleSetID uuid.UUID) ([]map[string]interface{}, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, action, actor_id, old_state, new_state, created_at
		FROM priority_rule_set_audit WHERE rule_set_id=$1 ORDER BY created_at DESC`, ruleSetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var results []map[string]interface{}
	for rows.Next() {
		var id, action string
		var actorID *uuid.UUID
		var oldState, newState []byte
		var createdAt time.Time
		if err := rows.Scan(&id, &action, &actorID, &oldState, &newState, &createdAt); err != nil {
			return nil, err
		}
		results = append(results, map[string]interface{}{
			"id": id, "action": action, "actorId": actorID,
			"createdAt": createdAt,
		})
	}
	return results, nil
}
```

- [ ] **Commit**

```bash
git add services/priority-engine/internal/repository/
git commit -m "feat(priority-engine): rule repository with CRUD and activate transaction"
```

---

## Task 5: Rule cache with Redis hot-reload

**Files:**
- Create: `services/priority-engine/internal/cache/rule_cache.go`

- [ ] **Write the cache**

Create `services/priority-engine/internal/cache/rule_cache.go`:

```go
package cache

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dqms/priority-engine/internal/model"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RuleLoader func(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error)

type RuleCache struct {
	mu      sync.RWMutex
	entries map[string]cacheEntry
	ttl     time.Duration
	loader  RuleLoader
	redis   *redis.Client
}

type cacheEntry struct {
	ruleSet   *model.RuleSet
	loadedAt  time.Time
}

func New(rdb *redis.Client, loader RuleLoader, ttl time.Duration) *RuleCache {
	return &RuleCache{
		entries: make(map[string]cacheEntry),
		ttl:     ttl,
		loader:  loader,
		redis:   rdb,
	}
}

func cacheKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s", tenantID, queueID)
}

func (c *RuleCache) Get(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error) {
	key := cacheKey(tenantID, queueID)

	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()

	if ok && time.Since(entry.loadedAt) < c.ttl {
		return entry.ruleSet, nil
	}

	return c.reload(ctx, tenantID, queueID)
}

func (c *RuleCache) reload(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error) {
	rs, err := c.loader(ctx, tenantID, queueID)
	if err != nil {
		return nil, err
	}
	key := cacheKey(tenantID, queueID)
	c.mu.Lock()
	c.entries[key] = cacheEntry{ruleSet: rs, loadedAt: time.Now()}
	c.mu.Unlock()
	return rs, nil
}

// Invalidate removes a tenant's cached rule set, forcing reload on next Get.
func (c *RuleCache) Invalidate(tenantID uuid.UUID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.entries {
		if len(k) >= 36 && k[:36] == tenantID.String() {
			delete(c.entries, k)
		}
	}
}

// SubscribeReloads listens on Redis pub/sub for invalidation signals.
// Channel: priority:rules:{tenantId}:reload
// Blocks until ctx is cancelled.
func (c *RuleCache) SubscribeReloads(ctx context.Context) {
	pubsub := c.redis.PSubscribe(ctx, "priority:rules:*:reload")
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
			// extract tenantId from channel name: priority:rules:{tenantId}:reload
			var tenantIDStr string
			fmt.Sscanf(msg.Channel, "priority:rules:%s:reload", &tenantIDStr)
			if len(tenantIDStr) > 7 { // trim trailing ":reload" if Sscanf captured it
				tenantIDStr = tenantIDStr[:36]
			}
			if tid, err := uuid.Parse(tenantIDStr); err == nil {
				c.Invalidate(tid)
			}
		}
	}
}
```

- [ ] **Commit**

```bash
git add services/priority-engine/internal/cache/
git commit -m "feat(priority-engine): in-memory rule cache with Redis pub/sub hot-reload"
```

---

## Task 6: Priority service + gRPC handler

**Files:**
- Create: `services/priority-engine/internal/service/priority_service.go`
- Create: `services/priority-engine/internal/grpc/score_handler.go`

- [ ] **Write priority service**

Create `services/priority-engine/internal/service/priority_service.go`:

```go
package service

import (
	"context"

	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/google/uuid"
)

type PriorityService struct {
	cache     *cache.RuleCache
	evaluator *evaluator.Evaluator
}

func New(c *cache.RuleCache, ev *evaluator.Evaluator) *PriorityService {
	return &PriorityService{cache: c, evaluator: ev}
}

func (s *PriorityService) Score(ctx context.Context, input model.ScoreInput) (model.ScoreOutput, error) {
	tenantID, err := uuid.Parse(input.TenantID)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}
	queueID, err := uuid.Parse(input.QueueID)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}

	rs, err := s.cache.Get(ctx, tenantID, queueID)
	if err != nil {
		// fallback to base score — Priority Engine unavailability must not block joins
		return model.ScoreOutput{Score: input.BaseScore, AppliedRules: []string{"fallback:no_rule_set"}}, nil
	}

	out, err := s.evaluator.Evaluate(rs, input)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}
	return out, nil
}

func (s *PriorityService) ScoreBatch(ctx context.Context, inputs []model.ScoreInput) ([]model.ScoreOutput, error) {
	results := make([]model.ScoreOutput, len(inputs))
	for i, inp := range inputs {
		out, _ := s.Score(ctx, inp)
		results[i] = out
	}
	return results, nil
}
```

- [ ] **Write gRPC handler**

Create `services/priority-engine/internal/grpc/score_handler.go`:

```go
package grpc

import (
	"context"
	"time"

	priorityv1 "github.com/dqms/priority-engine/gen/priority/v1"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ScoreHandler struct {
	priorityv1.UnimplementedPriorityEngineServer
	svc *service.PriorityService
}

func NewScoreHandler(svc *service.PriorityService) *ScoreHandler {
	return &ScoreHandler{svc: svc}
}

func (h *ScoreHandler) Score(ctx context.Context, req *priorityv1.ScoreRequest) (*priorityv1.ScoreResponse, error) {
	joinedAt := time.Now()
	if req.JoinedAt != "" {
		if t, err := time.Parse(time.RFC3339, req.JoinedAt); err == nil {
			joinedAt = t
		}
	}

	metadata := make(map[string]interface{})
	if req.Metadata != nil {
		for k, v := range req.Metadata.AsMap() {
			metadata[k] = v
		}
	}

	out, err := h.svc.Score(ctx, model.ScoreInput{
		TenantID:  req.TenantId,
		QueueID:   req.QueueId,
		Vertical:  req.Vertical,
		BaseScore: req.BaseScore,
		Metadata:  metadata,
		JoinedAt:  joinedAt,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "scoring failed: %v", err)
	}

	return &priorityv1.ScoreResponse{
		Score:        out.Score,
		RuleSetId:    out.RuleSetID,
		AppliedRules: out.AppliedRules,
	}, nil
}

func (h *ScoreHandler) ScoreBatch(ctx context.Context, req *priorityv1.ScoreBatchRequest) (*priorityv1.ScoreBatchResponse, error) {
	results := make([]*priorityv1.BatchResult, 0, len(req.Items))
	for _, item := range req.Items {
		resp, err := h.Score(ctx, item.Req)
		if err != nil {
			resp = &priorityv1.ScoreResponse{Score: item.Req.BaseScore}
		}
		results = append(results, &priorityv1.BatchResult{
			TokenId: item.TokenId,
			Score:   resp.Score,
		})
	}
	return &priorityv1.ScoreBatchResponse{Results: results}, nil
}

func (h *ScoreHandler) Health(ctx context.Context, _ *priorityv1.HealthRequest) (*priorityv1.HealthResponse, error) {
	return &priorityv1.HealthResponse{Ok: true}, nil
}
```

- [ ] **Commit**

```bash
git add services/priority-engine/internal/service/ services/priority-engine/internal/grpc/
git commit -m "feat(priority-engine): priority service and gRPC score handler"
```

---

## Task 7: REST admin handler (CRUD + preview + activate + rollback)

**Files:**
- Create: `services/priority-engine/internal/handler/rule_handler.go`

- [ ] **Write the REST handler**

Create `services/priority-engine/internal/handler/rule_handler.go`:

```go
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RuleHandler struct {
	repo  *repository.RuleRepository
	cache *cache.RuleCache
	ev    *evaluator.Evaluator
	rdb   *redis.Client
}

func NewRuleHandler(repo *repository.RuleRepository, c *cache.RuleCache, ev *evaluator.Evaluator, rdb *redis.Client) *RuleHandler {
	return &RuleHandler{repo: repo, cache: c, ev: ev, rdb: rdb}
}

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

func (h *RuleHandler) Create(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TenantID string          `json:"tenantId"`
		QueueID  *string         `json:"queueId"`
		Vertical string          `json:"vertical"`
		Name     string          `json:"name"`
		Rules    json.RawMessage `json:"rules"`
		MaxScore float64         `json:"maxScore"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}
	tenantID, err := uuid.Parse(body.TenantID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TENANT_ID", "invalid tenantId")
		return
	}
	rs := &model.RuleSet{
		ID:       uuid.New(),
		TenantID: tenantID,
		Vertical: body.Vertical,
		Name:     body.Name,
		Rules:    body.Rules,
		MaxScore: body.MaxScore,
	}
	if body.QueueID != nil {
		qid, err := uuid.Parse(*body.QueueID)
		if err == nil {
			rs.QueueID = &qid
		}
	}
	if rs.MaxScore == 0 {
		rs.MaxScore = 99999
	}
	if err := h.repo.Create(r.Context(), rs); err != nil {
		writeError(w, http.StatusInternalServerError, "CREATE_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, rs)
}

func (h *RuleHandler) Get(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	writeJSON(w, http.StatusOK, rs)
}

func (h *RuleHandler) Update(w http.ResponseWriter, r *http.Request) {
	id, _ := uuid.Parse(chi.URLParam(r, "id"))
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	if rs.IsActive {
		writeError(w, http.StatusConflict, "RULE_SET_ACTIVE", "cannot edit an active rule set — create a new draft")
		return
	}
	var body struct {
		Name     string          `json:"name"`
		Rules    json.RawMessage `json:"rules"`
		MaxScore float64         `json:"maxScore"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	rs.Name = body.Name
	rs.Rules = body.Rules
	if body.MaxScore > 0 {
		rs.MaxScore = body.MaxScore
	}
	if err := h.repo.Update(r.Context(), rs); err != nil {
		writeError(w, http.StatusInternalServerError, "UPDATE_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rs)
}

func (h *RuleHandler) Preview(w http.ResponseWriter, r *http.Request) {
	id, _ := uuid.Parse(chi.URLParam(r, "id"))
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	var body struct {
		Samples []struct {
			TokenID  string                 `json:"tokenId"`
			Metadata map[string]interface{} `json:"metadata"`
			JoinedAt string                 `json:"joinedAt"`
		} `json:"samples"`
	}
	json.NewDecoder(r.Body).Decode(&body)

	results := make([]map[string]interface{}, 0, len(body.Samples))
	for _, s := range body.Samples {
		joinedAt := time.Now()
		if s.JoinedAt != "" {
			if t, err := time.Parse(time.RFC3339, s.JoinedAt); err == nil {
				joinedAt = t
			}
		}
		out, _ := h.ev.Evaluate(rs, model.ScoreInput{
			Metadata: s.Metadata,
			JoinedAt: joinedAt,
		})
		results = append(results, map[string]interface{}{
			"tokenId":      s.TokenID,
			"score":        out.Score,
			"appliedRules": out.AppliedRules,
		})
	}
	writeJSON(w, http.StatusOK, results)
}

func (h *RuleHandler) Activate(w http.ResponseWriter, r *http.Request) {
	id, _ := uuid.Parse(chi.URLParam(r, "id"))
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	if err := h.repo.Activate(r.Context(), id, rs.TenantID, rs.QueueID, nil); err != nil {
		writeError(w, http.StatusInternalServerError, "ACTIVATE_FAILED", err.Error())
		return
	}
	// invalidate cache and broadcast reload to all instances
	h.cache.Invalidate(rs.TenantID)
	h.rdb.Publish(context.Background(),
		"priority:rules:"+rs.TenantID.String()+":reload", "1")
	writeJSON(w, http.StatusOK, map[string]string{"status": "activated"})
}

func (h *RuleHandler) GetAudit(w http.ResponseWriter, r *http.Request) {
	id, _ := uuid.Parse(chi.URLParam(r, "id"))
	records, err := h.repo.ListAudit(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "AUDIT_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, records)
}
```

- [ ] **Commit**

```bash
git add services/priority-engine/internal/handler/
git commit -m "feat(priority-engine): REST admin handler for rule CRUD, preview, and activate"
```

---

## Task 8: Main server (HTTP + gRPC)

**Files:**
- Create: `services/priority-engine/cmd/server/main.go`

- [ ] **Write main.go**

Create `services/priority-engine/cmd/server/main.go`:

```go
package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	priorityv1 "github.com/dqms/priority-engine/gen/priority/v1"
	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/config"
	grpchandler "github.com/dqms/priority-engine/internal/grpc"
	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/handler"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/dqms/priority-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	cfg, err := config.Load()
	if err != nil {
		log.Fatal().Err(err).Msg("loading config")
	}

	db, err := repository.NewPostgres(cfg.PostgresDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("connecting to postgres")
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatal().Err(err).Msg("connecting to redis")
	}

	repo := repository.NewRuleRepository(db)
	ev := evaluator.New()
	typedCache := cache.New(rdb, repo.GetActiveForTenant, 60*time.Second)

	svc := service.New(typedCache, ev)
	scoreHandler := grpchandler.NewScoreHandler(svc)
	ruleHandler := handler.NewRuleHandler(repo, typedCache, ev, rdb)

	// start Redis pub/sub reload listener
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go typedCache.SubscribeReloads(ctx)

	// gRPC server
	grpcServer := grpc.NewServer()
	priorityv1.RegisterPriorityEngineServer(grpcServer, scoreHandler)
	grpcLis, err := net.Listen("tcp", cfg.GRPCPort)
	if err != nil {
		log.Fatal().Err(err).Msg("gRPC listen")
	}
	go func() {
		log.Info().Str("port", cfg.GRPCPort).Msg("gRPC server starting")
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Error().Err(err).Msg("gRPC server error")
		}
	}()

	// HTTP server
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors.AllowAll().Handler)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	r.Route("/v1/rule-sets", func(r chi.Router) {
		r.Post("/", ruleHandler.Create)
		r.Get("/{id}", ruleHandler.Get)
		r.Put("/{id}", ruleHandler.Update)
		r.Post("/{id}/preview", ruleHandler.Preview)
		r.Post("/{id}/activate", ruleHandler.Activate)
		r.Get("/{id}/audit", ruleHandler.GetAudit)
	})

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}
	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("HTTP server starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("HTTP server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	cancel()
	grpcServer.GracefulStop()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx)
	log.Info().Msg("priority-engine shutdown complete")
}
```

- [ ] **Verify it compiles**

```bash
cd services/priority-engine
go build ./cmd/server/...
```

Expected: no errors.

- [ ] **Run the service and test health**

```bash
# In one terminal (infra must be running):
make dev-queue  # or: cd services/priority-engine && air

# In another terminal:
curl http://localhost:8083/v1/health
```

Expected: HTTP 200.

- [ ] **Test gRPC health**

```bash
# Install grpcurl if needed: go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest
grpcurl -plaintext localhost:9083 priority.v1.PriorityEngine/Health
```

Expected: `{ "ok": true }`.

- [ ] **Commit**

```bash
git add services/priority-engine/cmd/
git commit -m "feat(priority-engine): main server wiring HTTP + gRPC with graceful shutdown"
```

---

## Task 9: Integration test — full rule lifecycle

**Files:**
- Create: `services/priority-engine/internal/repository/rule_repository_test.go`

- [ ] **Write integration test**

Create `services/priority-engine/internal/repository/rule_repository_test.go`:

```go
//go:build integration

package repository_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	// import testcontainers postgres module
)

func TestRuleRepository_Lifecycle(t *testing.T) {
	ctx := context.Background()

	// Start Postgres via testcontainers
	pgContainer, err := postgres.RunContainer(ctx,
		postgres.WithDatabase("dqms_test"),
		postgres.WithUsername("dqms"),
		postgres.WithPassword("dqms"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pgContainer.Terminate(ctx) })

	dsn, _ := pgContainer.ConnectionString(ctx, "sslmode=disable")
	pool, err := repository.NewPostgres(dsn)
	if err != nil {
		t.Fatal(err)
	}

	// run migration SQL inline for test
	_, err = pool.Exec(ctx, `
		CREATE TABLE priority_rule_sets (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			tenant_id UUID NOT NULL,
			queue_id UUID,
			vertical VARCHAR(20) NOT NULL,
			name VARCHAR(100) NOT NULL,
			version INT NOT NULL DEFAULT 1,
			is_active BOOLEAN NOT NULL DEFAULT false,
			rules JSONB NOT NULL DEFAULT '[]',
			max_score DECIMAL(12,2) NOT NULL DEFAULT 99999,
			created_by UUID,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			activated_at TIMESTAMPTZ
		);
		CREATE UNIQUE INDEX idx_one_active_ruleset
			ON priority_rule_sets(tenant_id, COALESCE(queue_id, '00000000-0000-0000-0000-000000000000'::uuid))
			WHERE is_active = true;
		CREATE TABLE priority_rule_set_audit (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			rule_set_id UUID NOT NULL REFERENCES priority_rule_sets(id),
			action VARCHAR(20) NOT NULL,
			actor_id UUID,
			old_state JSONB,
			new_state JSONB,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	if err != nil {
		t.Fatal("migration:", err)
	}

	repo := repository.NewRuleRepository(pool)
	tenantID := uuid.New()

	rules, _ := json.Marshal([]model.Rule{
		{Kind: model.RuleKindExactMatch, Field: "triageLevel", Value: float64(1), Bonus: 10000, Priority: 1},
	})

	// CREATE draft
	rs := &model.RuleSet{
		ID: uuid.New(), TenantID: tenantID,
		Vertical: "HOSPITAL", Name: "Triage v1",
		Rules: rules, MaxScore: 99999,
	}
	if err := repo.Create(ctx, rs); err != nil {
		t.Fatal("create:", err)
	}

	// GET
	fetched, err := repo.GetByID(ctx, rs.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if fetched.Name != "Triage v1" {
		t.Errorf("name mismatch: %s", fetched.Name)
	}

	// ACTIVATE
	if err := repo.Activate(ctx, rs.ID, tenantID, nil, nil); err != nil {
		t.Fatal("activate:", err)
	}

	// GET ACTIVE
	active, err := repo.GetActiveForTenant(ctx, tenantID, uuid.New())
	if err != nil {
		t.Fatal("get active:", err)
	}
	if active.ID != rs.ID {
		t.Errorf("wrong active rule set: %s", active.ID)
	}

	// Second activate should deactivate first
	rs2 := &model.RuleSet{
		ID: uuid.New(), TenantID: tenantID,
		Vertical: "HOSPITAL", Name: "Triage v2",
		Rules: rules, MaxScore: 99999,
	}
	repo.Create(ctx, rs2)
	repo.Activate(ctx, rs2.ID, tenantID, nil, nil)

	active2, _ := repo.GetActiveForTenant(ctx, tenantID, uuid.New())
	if active2.ID != rs2.ID {
		t.Errorf("expected v2 to be active, got %s", active2.ID)
	}
}
```

- [ ] **Run integration test**

```bash
cd services/priority-engine
go test -tags=integration ./internal/repository/... -v -timeout=60s
```

Expected: PASS — rule created, activated, second activation deactivates first.

- [ ] **Commit**

```bash
git add services/priority-engine/internal/repository/rule_repository_test.go
git commit -m "test(priority-engine): integration test for rule lifecycle"
```

---

## Task 10: Dockerfile + Makefile target

**Files:**
- Create: `services/priority-engine/Dockerfile`
- Modify: `Makefile` — add `dev-priority` target

- [ ] **Write Dockerfile**

Create `services/priority-engine/Dockerfile`:

```dockerfile
FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o /bin/server ./cmd/server

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /bin/server /bin/server
EXPOSE 8083 9083
ENTRYPOINT ["/bin/server"]
```

- [ ] **Add Makefile target**

In `Makefile`, after `dev-queue:`:

```makefile
dev-priority: ## Start priority-engine with hot reload
	cd services/priority-engine && air
```

- [ ] **Verify build**

```bash
cd services/priority-engine
docker build -t dqms-priority-engine:dev .
```

Expected: image built successfully.

- [ ] **Final commit**

```bash
git add services/priority-engine/Dockerfile Makefile
git commit -m "feat(priority-engine): Dockerfile and Makefile dev target"
```

---

**Priority Engine complete.** The gRPC endpoint is live on `:9083`, REST admin on `:8083`. Proceed to Plan B (Queue Engine) which depends on this gRPC contract.
