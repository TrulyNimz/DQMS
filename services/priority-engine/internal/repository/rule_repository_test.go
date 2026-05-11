//go:build integration

package repository_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/google/uuid"
)

func TestRuleRepository_Lifecycle(t *testing.T) {
	ctx := context.Background()

	dsn := "postgres://dqms:dqms_secret@127.0.0.1:5433/dqms?sslmode=disable"
	pool, err := repository.NewPostgres(dsn)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	defer pool.Close()

	// Clean up test data after run
	tenantID := uuid.New()
	t.Cleanup(func() {
		pool.Exec(ctx, "DELETE FROM priority_rule_set_audit WHERE rule_set_id IN (SELECT id FROM priority_rule_sets WHERE tenant_id=$1)", tenantID)
		pool.Exec(ctx, "DELETE FROM priority_rule_sets WHERE tenant_id=$1", tenantID)
	})

	repo := repository.NewRuleRepository(pool)

	rules, _ := json.Marshal([]model.Rule{
		{Kind: model.RuleKindExactMatch, Field: "triageLevel", Value: float64(1), Bonus: 10000, Priority: 1},
	})

	// 1. CREATE draft rule set
	rs := &model.RuleSet{
		ID:       uuid.New(),
		TenantID: tenantID,
		Vertical: "HOSPITAL",
		Name:     "Triage v1",
		Rules:    rules,
		MaxScore: 99999,
	}
	if err := repo.Create(ctx, rs); err != nil {
		t.Fatalf("create: %v", err)
	}

	// 2. GET by ID
	fetched, err := repo.GetByID(ctx, rs.ID)
	if err != nil {
		t.Fatalf("get by id: %v", err)
	}
	if fetched.Name != "Triage v1" {
		t.Errorf("name mismatch: got %q", fetched.Name)
	}
	if fetched.IsActive {
		t.Error("newly created rule set should not be active")
	}

	// 3. ACTIVATE
	if err := repo.Activate(ctx, rs.ID, tenantID, nil, nil); err != nil {
		t.Fatalf("activate: %v", err)
	}

	// 4. GET ACTIVE — should return the first rule set
	active, err := repo.GetActiveForTenant(ctx, tenantID, uuid.New())
	if err != nil {
		t.Fatalf("get active: %v", err)
	}
	if active.ID != rs.ID {
		t.Errorf("wrong active rule set: got %s, want %s", active.ID, rs.ID)
	}

	// 5. Create and activate a second rule set — first should be deactivated
	rs2 := &model.RuleSet{
		ID:       uuid.New(),
		TenantID: tenantID,
		Vertical: "HOSPITAL",
		Name:     "Triage v2",
		Rules:    rules,
		MaxScore: 99999,
	}
	if err := repo.Create(ctx, rs2); err != nil {
		t.Fatalf("create v2: %v", err)
	}
	if err := repo.Activate(ctx, rs2.ID, tenantID, nil, nil); err != nil {
		t.Fatalf("activate v2: %v", err)
	}

	active2, err := repo.GetActiveForTenant(ctx, tenantID, uuid.New())
	if err != nil {
		t.Fatalf("get active v2: %v", err)
	}
	if active2.ID != rs2.ID {
		t.Errorf("expected v2 to be active, got %s", active2.ID)
	}

	// 6. Audit trail should have ACTIVATE entries
	audit, err := repo.ListAudit(ctx, rs.ID)
	if err != nil {
		t.Fatalf("list audit: %v", err)
	}
	if len(audit) == 0 {
		t.Error("expected at least 1 audit record")
	}
}
