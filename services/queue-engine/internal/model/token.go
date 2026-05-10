package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type TokenChannel string
type TokenStatus string

const (
	ChannelKiosk    TokenChannel = "KIOSK"
	ChannelWeb      TokenChannel = "WEB"
	ChannelMobile   TokenChannel = "MOBILE"
	ChannelWhatsApp TokenChannel = "WHATSAPP"
	ChannelSMS      TokenChannel = "SMS"
)

const (
	StatusWaiting   TokenStatus = "WAITING"
	StatusCalled    TokenStatus = "CALLED"
	StatusServing   TokenStatus = "SERVING"
	StatusServed    TokenStatus = "SERVED"
	StatusNoShow    TokenStatus = "NO_SHOW"
	StatusCancelled TokenStatus = "CANCELLED"
)

type Token struct {
	ID            uuid.UUID       `json:"id" db:"id"`
	QueueID       uuid.UUID       `json:"queueId" db:"queue_id"`
	BranchID      uuid.UUID       `json:"branchId" db:"branch_id"`
	TenantID      uuid.UUID       `json:"tenantId" db:"tenant_id"`
	TokenNumber   string          `json:"tokenNumber" db:"token_number"`
	Channel       TokenChannel    `json:"channel" db:"channel"`
	Status        TokenStatus     `json:"status" db:"status"`
	PriorityScore float64         `json:"priorityScore" db:"priority_score"`
	CustomerRef   string          `json:"customerRef,omitempty" db:"customer_ref"`
	Metadata      json.RawMessage `json:"metadata" db:"metadata"`
	JoinedAt      time.Time       `json:"joinedAt" db:"joined_at"`
	CalledAt      *time.Time      `json:"calledAt,omitempty" db:"called_at"`
	ServeStartAt  *time.Time      `json:"serveStartAt,omitempty" db:"serve_start_at"`
	ServeEndAt    *time.Time      `json:"serveEndAt,omitempty" db:"serve_end_at"`
	CounterID     *uuid.UUID      `json:"counterId,omitempty" db:"counter_id"`
	AgentID       *uuid.UUID      `json:"agentId,omitempty" db:"agent_id"`

	// Computed, not stored
	Position              int `json:"position,omitempty"`
	EstimatedWaitMinutes  int `json:"estimatedWaitMinutes,omitempty"`
}

type Queue struct {
	ID             uuid.UUID `json:"id" db:"id"`
	BranchID       uuid.UUID `json:"branchId" db:"branch_id"`
	TenantID       uuid.UUID `json:"tenantId" db:"tenant_id"`
	Name           string    `json:"name" db:"name"`
	PriorityRuleID string    `json:"priorityRuleId" db:"priority_rule_id"`
	IsActive       bool      `json:"isActive" db:"is_active"`

	// Real-time state (from Redis)
	WaitingCount         int  `json:"waitingCount"`
	EstimatedWaitMinutes int  `json:"estimatedWaitMinutes"`
	IsOpen               bool `json:"isOpen"`
}

type Counter struct {
	ID       uuid.UUID  `json:"id" db:"id"`
	QueueID  uuid.UUID  `json:"queueId" db:"queue_id"`
	BranchID uuid.UUID  `json:"branchId" db:"branch_id"`
	TenantID uuid.UUID  `json:"tenantId" db:"tenant_id"`
	Name     string     `json:"name" db:"name"`
	Type     string     `json:"type" db:"type"`
	AgentID  *uuid.UUID `json:"agentId,omitempty" db:"agent_id"`
	IsActive bool       `json:"isActive" db:"is_active"`
}

// JoinQueueRequest is the payload for POST /queues/{id}/join
type JoinQueueRequest struct {
	Channel     TokenChannel    `json:"channel"`
	CustomerRef string          `json:"customerRef"`
	Metadata    json.RawMessage `json:"metadata"`
}

// CallNextRequest is the payload for POST /queues/{id}/next
type CallNextRequest struct {
	CounterID uuid.UUID  `json:"counterId"`
	AgentID   *uuid.UUID `json:"agentId"`
}

// UpdateTokenRequest is the payload for PATCH /tokens/{id}
type UpdateTokenRequest struct {
	Status    TokenStatus `json:"status"`
	CounterID *uuid.UUID  `json:"counterId,omitempty"`
	AgentID   *uuid.UUID  `json:"agentId,omitempty"`
}

// TransferRequest is the payload for POST /tokens/{id}/transfer
type TransferRequest struct {
	TargetQueueID uuid.UUID `json:"targetQueueId"`
	Reason        string    `json:"reason"`
}

// KafkaEvent is the envelope published to Kafka for every token lifecycle change.
type KafkaEvent struct {
	Type      string          `json:"type"`
	TenantID  string          `json:"tenantId"`
	BranchID  string          `json:"branchId"`
	TokenID   string          `json:"tokenId"`
	Payload   json.RawMessage `json:"payload"`
	Timestamp time.Time       `json:"timestamp"`
}
