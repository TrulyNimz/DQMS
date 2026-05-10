CREATE TABLE priority_rule_sets (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    UUID NOT NULL,
  queue_id     UUID,
  vertical     VARCHAR(20) NOT NULL CHECK (vertical IN ('HOSPITAL','AIRPORT','BANK')),
  name         VARCHAR(100) NOT NULL,
  version      INT NOT NULL DEFAULT 1,
  is_active    BOOLEAN NOT NULL DEFAULT false,
  rules        JSONB NOT NULL DEFAULT '[]',
  max_score    DECIMAL(12,2) NOT NULL DEFAULT 99999,
  created_by   UUID,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  activated_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX idx_one_active_ruleset
  ON priority_rule_sets(tenant_id, COALESCE(queue_id, '00000000-0000-0000-0000-000000000000'::uuid))
  WHERE is_active = true;

CREATE INDEX idx_rule_sets_tenant ON priority_rule_sets(tenant_id, vertical);

CREATE TABLE priority_rule_set_audit (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  rule_set_id  UUID NOT NULL REFERENCES priority_rule_sets(id),
  action       VARCHAR(20) NOT NULL,
  actor_id     UUID,
  old_state    JSONB,
  new_state    JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
