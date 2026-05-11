//go:build integration

package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testDB(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool, err := repository.NewPostgres("postgres://dqms:dqms_secret@127.0.0.1:5433/dqms?sslmode=disable")
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	pool.Exec(ctx, `
		DO $$ BEGIN
			CREATE TYPE token_channel AS ENUM ('KIOSK','WEB','MOBILE','WHATSAPP','SMS');
			CREATE TYPE token_status  AS ENUM ('WAITING','CALLED','SERVING','SERVED','NO_SHOW','CANCELLED');
		EXCEPTION WHEN duplicate_object THEN NULL; END $$;
		CREATE TABLE IF NOT EXISTS tokens (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			queue_id UUID NOT NULL, branch_id UUID NOT NULL, tenant_id UUID NOT NULL,
			token_number VARCHAR(10) NOT NULL, channel token_channel NOT NULL,
			status token_status NOT NULL DEFAULT 'WAITING', priority_score DECIMAL(10,2) NOT NULL DEFAULT 0,
			customer_ref VARCHAR(255), metadata JSONB DEFAULT '{}',
			joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), called_at TIMESTAMPTZ,
			serve_start_at TIMESTAMPTZ, serve_end_at TIMESTAMPTZ, counter_id UUID, agent_id UUID
		);
	`)
	t.Cleanup(func() { pool.Exec(ctx, "DELETE FROM tokens"); pool.Close() })
	return pool
}

func makeToken(queueID, branchID, tenantID uuid.UUID) *model.Token {
	return &model.Token{
		ID: uuid.New(), QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		TokenNumber: "T-001", Channel: model.ChannelWeb, Status: model.StatusWaiting,
		PriorityScore: 100, JoinedAt: time.Now(),
	}
}

func TestTokenRepository_CreateAndGet(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t, ctx)
	repo := repository.NewTokenRepository(pool)

	queueID := uuid.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	token := &model.Token{
		ID:            uuid.New(),
		QueueID:       queueID,
		BranchID:      branchID,
		TenantID:      tenantID,
		TokenNumber:   "T-001",
		Channel:       model.ChannelWeb,
		Status:        model.StatusWaiting,
		PriorityScore: 100,
		JoinedAt:      time.Now(),
	}

	if err := repo.Create(ctx, token); err != nil {
		t.Fatal("create:", err)
	}

	fetched, err := repo.GetByID(ctx, token.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if fetched.TokenNumber != "T-001" {
		t.Errorf("token number mismatch: %s", fetched.TokenNumber)
	}
	if fetched.Status != model.StatusWaiting {
		t.Errorf("status mismatch: %s", fetched.Status)
	}
}

func TestTokenRepository_UpdateStatus(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t, ctx)
	repo := repository.NewTokenRepository(pool)

	token := makeToken(uuid.New(), uuid.New(), uuid.New())
	repo.Create(ctx, token)

	now := time.Now()
	if err := repo.UpdateStatus(ctx, token.ID, model.StatusCalled, &now, nil); err != nil {
		t.Fatal("update:", err)
	}

	fetched, _ := repo.GetByID(ctx, token.ID)
	if fetched.Status != model.StatusCalled {
		t.Errorf("expected CALLED, got %s", fetched.Status)
	}
	if fetched.CalledAt == nil {
		t.Error("expected CalledAt to be set")
	}
}
