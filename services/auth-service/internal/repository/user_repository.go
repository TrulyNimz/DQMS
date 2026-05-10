package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/dqms/auth-service/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type UserRepository struct {
	db *pgxpool.Pool
}

func NewUserRepository(db *pgxpool.Pool) *UserRepository {
	return &UserRepository{db: db}
}

func (r *UserRepository) FindByEmail(ctx context.Context, email string) (*model.User, error) {
	u := &model.User{}
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, branch_id, email, phone, password_hash, role,
		       display_name, is_active, created_at, updated_at
		FROM users WHERE email = $1 AND is_active = true
	`, email).Scan(
		&u.ID, &u.TenantID, &u.BranchID, &u.Email, &u.Phone, &u.PasswordHash,
		&u.Role, &u.DisplayName, &u.IsActive, &u.CreatedAt, &u.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("user not found: %w", err)
	}
	return u, nil
}

func (r *UserRepository) FindByPhone(ctx context.Context, phone string) (*model.User, error) {
	u := &model.User{}
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, branch_id, email, phone, password_hash, role,
		       display_name, is_active, created_at, updated_at
		FROM users WHERE phone = $1 AND is_active = true
	`, phone).Scan(
		&u.ID, &u.TenantID, &u.BranchID, &u.Email, &u.Phone, &u.PasswordHash,
		&u.Role, &u.DisplayName, &u.IsActive, &u.CreatedAt, &u.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("user not found: %w", err)
	}
	return u, nil
}

func (r *UserRepository) FindByID(ctx context.Context, id uuid.UUID) (*model.User, error) {
	u := &model.User{}
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, branch_id, email, phone, password_hash, role,
		       display_name, is_active, created_at, updated_at
		FROM users WHERE id = $1
	`, id).Scan(
		&u.ID, &u.TenantID, &u.BranchID, &u.Email, &u.Phone, &u.PasswordHash,
		&u.Role, &u.DisplayName, &u.IsActive, &u.CreatedAt, &u.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("user not found: %w", err)
	}
	return u, nil
}

func (r *UserRepository) Create(ctx context.Context, u *model.User) error {
	if u.ID == uuid.Nil {
		u.ID = uuid.New()
	}
	now := time.Now()
	u.CreatedAt = now
	u.UpdatedAt = now

	_, err := r.db.Exec(ctx, `
		INSERT INTO users (id, tenant_id, branch_id, email, phone, password_hash, role, display_name, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, u.ID, u.TenantID, u.BranchID, u.Email, u.Phone, u.PasswordHash,
		u.Role, u.DisplayName, u.IsActive, u.CreatedAt, u.UpdatedAt)
	return err
}

func (r *UserRepository) UpsertOTP(ctx context.Context, phone, code string, expiresAt time.Time) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO otp_records (id, phone, code, expires_at, used, created_at)
		VALUES (gen_random_uuid(), $1, $2, $3, false, now())
		ON CONFLICT (phone) DO UPDATE
		SET code = $2, expires_at = $3, used = false, created_at = now()
	`, phone, code, expiresAt)
	return err
}

func (r *UserRepository) ConsumeOTP(ctx context.Context, phone, code string) (bool, error) {
	var valid bool
	err := r.db.QueryRow(ctx, `
		UPDATE otp_records
		SET used = true
		WHERE phone = $1 AND code = $2 AND used = false AND expires_at > now()
		RETURNING true
	`, phone, code).Scan(&valid)
	if err != nil {
		return false, nil
	}
	return valid, nil
}
