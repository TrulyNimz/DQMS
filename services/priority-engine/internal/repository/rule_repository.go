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

	_, err = tx.Exec(ctx, `
		UPDATE priority_rule_sets SET is_active=false
		WHERE tenant_id=$1 AND is_active=true
		  AND (queue_id=$2 OR (queue_id IS NULL AND $2 IS NULL))`,
		tenantID, queueID)
	if err != nil {
		return fmt.Errorf("deactivate current: %w", err)
	}

	_, err = tx.Exec(ctx, `
		UPDATE priority_rule_sets SET is_active=true, activated_at=$1 WHERE id=$2`,
		now, id)
	if err != nil {
		return fmt.Errorf("activate new: %w", err)
	}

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
