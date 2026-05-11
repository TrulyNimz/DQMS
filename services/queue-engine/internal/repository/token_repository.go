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
