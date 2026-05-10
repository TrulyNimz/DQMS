package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type VerticalType string

const (
	VerticalHospital VerticalType = "HOSPITAL"
	VerticalAirport  VerticalType = "AIRPORT"
	VerticalBank     VerticalType = "BANK"
)

type Tenant struct {
	ID        uuid.UUID       `json:"id" db:"id"`
	Name      string          `json:"name" db:"name"`
	Vertical  VerticalType    `json:"vertical" db:"vertical"`
	Config    json.RawMessage `json:"config" db:"config_json"`
	IsActive  bool            `json:"isActive" db:"is_active"`
	CreatedAt time.Time       `json:"createdAt" db:"created_at"`
	UpdatedAt time.Time       `json:"updatedAt" db:"updated_at"`
}

type Branch struct {
	ID           uuid.UUID       `json:"id" db:"id"`
	TenantID     uuid.UUID       `json:"tenantId" db:"tenant_id"`
	Name         string          `json:"name" db:"name"`
	Timezone     string          `json:"timezone" db:"timezone"`
	Address      string          `json:"address" db:"address"`
	Config       json.RawMessage `json:"config" db:"config_json"`
	IsActive     bool            `json:"isActive" db:"is_active"`
	CreatedAt    time.Time       `json:"createdAt" db:"created_at"`
	UpdatedAt    time.Time       `json:"updatedAt" db:"updated_at"`
}

type Queue struct {
	ID             uuid.UUID `json:"id" db:"id"`
	BranchID       uuid.UUID `json:"branchId" db:"branch_id"`
	TenantID       uuid.UUID `json:"tenantId" db:"tenant_id"`
	Name           string    `json:"name" db:"name"`
	ServiceTypes   []string  `json:"serviceTypes" db:"service_types"`
	Counters       int       `json:"counters" db:"counter_count"`
	PriorityRuleID string    `json:"priorityRuleId" db:"priority_rule_id"`
	IsActive       bool      `json:"isActive" db:"is_active"`
	CreatedAt      time.Time `json:"createdAt" db:"created_at"`
	UpdatedAt      time.Time `json:"updatedAt" db:"updated_at"`
}

type Counter struct {
	ID        uuid.UUID `json:"id" db:"id"`
	QueueID   uuid.UUID `json:"queueId" db:"queue_id"`
	BranchID  uuid.UUID `json:"branchId" db:"branch_id"`
	TenantID  uuid.UUID `json:"tenantId" db:"tenant_id"`
	Name      string    `json:"name" db:"name"`
	Type      string    `json:"type" db:"type"`
	IsActive  bool      `json:"isActive" db:"is_active"`
	CreatedAt time.Time `json:"createdAt" db:"created_at"`
	UpdatedAt time.Time `json:"updatedAt" db:"updated_at"`
}

// CreateTenantRequest is the input for creating a new tenant.
type CreateTenantRequest struct {
	Name     string          `json:"name"`
	Vertical VerticalType    `json:"vertical"`
	Config   json.RawMessage `json:"config"`
}

// CreateBranchRequest is the input for adding a branch to a tenant.
type CreateBranchRequest struct {
	Name     string          `json:"name"`
	Timezone string          `json:"timezone"`
	Address  string          `json:"address"`
	Config   json.RawMessage `json:"config"`
}
