CREATE TYPE token_channel AS ENUM ('KIOSK','WEB','MOBILE','WHATSAPP','SMS');
CREATE TYPE token_status  AS ENUM ('WAITING','CALLED','SERVING','SERVED','NO_SHOW','CANCELLED');

CREATE TABLE tokens (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  queue_id        UUID NOT NULL,
  branch_id       UUID NOT NULL,
  tenant_id       UUID NOT NULL,
  token_number    VARCHAR(10) NOT NULL,
  channel         token_channel NOT NULL,
  status          token_status NOT NULL DEFAULT 'WAITING',
  priority_score  DECIMAL(10,2) NOT NULL DEFAULT 0,
  customer_ref    VARCHAR(255),
  metadata        JSONB DEFAULT '{}',
  joined_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  called_at       TIMESTAMPTZ,
  serve_start_at  TIMESTAMPTZ,
  serve_end_at    TIMESTAMPTZ,
  counter_id      UUID,
  agent_id        UUID
);

CREATE INDEX idx_tokens_queue_status   ON tokens(queue_id, status);
CREATE INDEX idx_tokens_tenant_branch  ON tokens(tenant_id, branch_id, joined_at DESC);
CREATE INDEX idx_tokens_customer_ref   ON tokens(customer_ref) WHERE customer_ref IS NOT NULL;
