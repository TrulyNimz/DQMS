package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dqms/tenant-config-service/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TenantRepository struct {
	db *pgxpool.Pool
}

func NewTenantRepository(db *pgxpool.Pool) *TenantRepository {
	return &TenantRepository{db: db}
}

func (r *TenantRepository) List(ctx context.Context) ([]*model.Tenant, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, name, vertical, config_json, is_active, created_at, updated_at
		FROM tenants WHERE is_active = true ORDER BY name
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tenants []*model.Tenant
	for rows.Next() {
		t := &model.Tenant{}
		var configBytes []byte
		if err := rows.Scan(&t.ID, &t.Name, &t.Vertical, &configBytes, &t.IsActive, &t.CreatedAt, &t.UpdatedAt); err != nil {
			return nil, err
		}
		t.Config = json.RawMessage(configBytes)
		tenants = append(tenants, t)
	}
	return tenants, rows.Err()
}

func (r *TenantRepository) Get(ctx context.Context, id uuid.UUID) (*model.Tenant, error) {
	t := &model.Tenant{}
	var configBytes []byte
	err := r.db.QueryRow(ctx, `
		SELECT id, name, vertical, config_json, is_active, created_at, updated_at
		FROM tenants WHERE id = $1
	`, id).Scan(&t.ID, &t.Name, &t.Vertical, &configBytes, &t.IsActive, &t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("tenant not found: %w", err)
	}
	t.Config = json.RawMessage(configBytes)
	return t, nil
}

func (r *TenantRepository) Create(ctx context.Context, req *model.CreateTenantRequest) (*model.Tenant, error) {
	t := &model.Tenant{
		ID:        uuid.New(),
		Name:      req.Name,
		Vertical:  req.Vertical,
		Config:    req.Config,
		IsActive:  true,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	if t.Config == nil {
		t.Config = json.RawMessage("{}")
	}

	_, err := r.db.Exec(ctx, `
		INSERT INTO tenants (id, name, vertical, config_json, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, t.ID, t.Name, t.Vertical, []byte(t.Config), t.IsActive, t.CreatedAt, t.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return t, nil
}

func (r *TenantRepository) Update(ctx context.Context, id uuid.UUID, name string, config json.RawMessage) (*model.Tenant, error) {
	t := &model.Tenant{}
	var configBytes []byte
	err := r.db.QueryRow(ctx, `
		UPDATE tenants
		SET name = COALESCE(NULLIF($2, ''), name),
		    config_json = COALESCE($3, config_json),
		    updated_at = now()
		WHERE id = $1
		RETURNING id, name, vertical, config_json, is_active, created_at, updated_at
	`, id, name, []byte(config)).Scan(
		&t.ID, &t.Name, &t.Vertical, &configBytes, &t.IsActive, &t.CreatedAt, &t.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	t.Config = json.RawMessage(configBytes)
	return t, nil
}

func (r *TenantRepository) Delete(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.Exec(ctx, `UPDATE tenants SET is_active = false, updated_at = now() WHERE id = $1`, id)
	return err
}
