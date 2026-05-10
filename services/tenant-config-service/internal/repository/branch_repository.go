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

type BranchRepository struct {
	db *pgxpool.Pool
}

func NewBranchRepository(db *pgxpool.Pool) *BranchRepository {
	return &BranchRepository{db: db}
}

func (r *BranchRepository) ListByTenant(ctx context.Context, tenantID uuid.UUID) ([]*model.Branch, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, tenant_id, name, timezone, address, config_json, is_active, created_at, updated_at
		FROM branches WHERE tenant_id = $1 AND is_active = true ORDER BY name
	`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var branches []*model.Branch
	for rows.Next() {
		b := &model.Branch{}
		var configBytes []byte
		if err := rows.Scan(&b.ID, &b.TenantID, &b.Name, &b.Timezone, &b.Address, &configBytes, &b.IsActive, &b.CreatedAt, &b.UpdatedAt); err != nil {
			return nil, err
		}
		b.Config = json.RawMessage(configBytes)
		branches = append(branches, b)
	}
	return branches, rows.Err()
}

func (r *BranchRepository) Get(ctx context.Context, id uuid.UUID) (*model.Branch, error) {
	b := &model.Branch{}
	var configBytes []byte
	err := r.db.QueryRow(ctx, `
		SELECT id, tenant_id, name, timezone, address, config_json, is_active, created_at, updated_at
		FROM branches WHERE id = $1
	`, id).Scan(&b.ID, &b.TenantID, &b.Name, &b.Timezone, &b.Address, &configBytes, &b.IsActive, &b.CreatedAt, &b.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("branch not found: %w", err)
	}
	b.Config = json.RawMessage(configBytes)
	return b, nil
}

func (r *BranchRepository) Create(ctx context.Context, tenantID uuid.UUID, req *model.CreateBranchRequest) (*model.Branch, error) {
	b := &model.Branch{
		ID:        uuid.New(),
		TenantID:  tenantID,
		Name:      req.Name,
		Timezone:  req.Timezone,
		Address:   req.Address,
		Config:    req.Config,
		IsActive:  true,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	if b.Config == nil {
		b.Config = json.RawMessage("{}")
	}
	if b.Timezone == "" {
		b.Timezone = "UTC"
	}

	_, err := r.db.Exec(ctx, `
		INSERT INTO branches (id, tenant_id, name, timezone, address, config_json, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, b.ID, b.TenantID, b.Name, b.Timezone, b.Address, []byte(b.Config), b.IsActive, b.CreatedAt, b.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (r *BranchRepository) Delete(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.Exec(ctx, `UPDATE branches SET is_active = false, updated_at = now() WHERE id = $1`, id)
	return err
}
