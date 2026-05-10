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
