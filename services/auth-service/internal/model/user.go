package model

import (
	"time"

	"github.com/google/uuid"
)

type UserRole string

const (
	RoleSuperAdmin    UserRole = "SUPER_ADMIN"
	RoleTenantAdmin   UserRole = "TENANT_ADMIN"
	RoleBranchManager UserRole = "BRANCH_MANAGER"
	RoleSupervisor    UserRole = "SUPERVISOR"
	RoleAgent         UserRole = "AGENT"
	RoleKiosk         UserRole = "KIOSK"
	RoleDisplay       UserRole = "DISPLAY"
	RoleCustomer      UserRole = "CUSTOMER"
)

type User struct {
	ID           uuid.UUID  `json:"id" db:"id"`
	TenantID     *uuid.UUID `json:"tenantId,omitempty" db:"tenant_id"`
	BranchID     *uuid.UUID `json:"branchId,omitempty" db:"branch_id"`
	Email        *string    `json:"email,omitempty" db:"email"`
	Phone        *string    `json:"phone,omitempty" db:"phone"`
	PasswordHash *string    `json:"-" db:"password_hash"`
	Role         UserRole   `json:"role" db:"role"`
	DisplayName  string     `json:"displayName" db:"display_name"`
	IsActive     bool       `json:"isActive" db:"is_active"`
	CreatedAt    time.Time  `json:"createdAt" db:"created_at"`
	UpdatedAt    time.Time  `json:"updatedAt" db:"updated_at"`
}

type OTPRecord struct {
	ID        uuid.UUID `db:"id"`
	Phone     string    `db:"phone"`
	Code      string    `db:"code"`
	ExpiresAt time.Time `db:"expires_at"`
	Used      bool      `db:"used"`
	CreatedAt time.Time `db:"created_at"`
}

type TokenPair struct {
	AccessToken  string `json:"accessToken"`
	RefreshToken string `json:"refreshToken"`
	ExpiresIn    int    `json:"expiresIn"`
	TokenType    string `json:"tokenType"`
}

type Claims struct {
	UserID   string   `json:"sub"`
	TenantID string   `json:"tenantId,omitempty"`
	BranchID string   `json:"branchId,omitempty"`
	Role     UserRole `json:"role"`
	Email    string   `json:"email,omitempty"`
}
