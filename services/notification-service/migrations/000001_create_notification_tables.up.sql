CREATE TABLE notification_templates (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id  UUID,
  event_type VARCHAR(50) NOT NULL,
  channel    VARCHAR(20) NOT NULL DEFAULT 'SMS',
  locale     VARCHAR(10) NOT NULL DEFAULT 'en',
  body       TEXT NOT NULL,
  is_active  BOOLEAN NOT NULL DEFAULT true,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_template_lookup
  ON notification_templates(event_type, channel, locale, COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'));

-- Default system templates
INSERT INTO notification_templates (event_type, channel, locale, body) VALUES
  ('TOKEN_ISSUED',       'SMS', 'en', 'Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.'),
  ('TOKEN_CALLED',       'SMS', 'en', 'Token {{.TokenNumber}} — please proceed to {{.CounterName}}.'),
  ('TOKEN_NO_SHOW',      'SMS', 'en', 'You missed your turn (token {{.TokenNumber}}). Please rejoin the queue.'),
  ('TOKEN_ALMOST_READY', 'SMS', 'en', 'You are 2nd in line. Please make your way to the service area now.');

CREATE TABLE notification_log (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  token_id    UUID NOT NULL,
  event_type  VARCHAR(50),
  channel     VARCHAR(20),
  recipient   VARCHAR(255),
  template_id UUID,
  status      VARCHAR(20) NOT NULL DEFAULT 'PENDING',
  provider    VARCHAR(50),
  attempts    INT NOT NULL DEFAULT 0,
  last_error  TEXT,
  sent_at     TIMESTAMPTZ,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_notification_log_idempotency
  ON notification_log(token_id, event_type, channel);

CREATE TABLE notification_preferences (
  customer_ref  VARCHAR(255) NOT NULL,
  tenant_id     UUID NOT NULL,
  channel       VARCHAR(20) NOT NULL,
  opted_in      BOOLEAN NOT NULL DEFAULT true,
  opted_in_at   TIMESTAMPTZ,
  opted_out_at  TIMESTAMPTZ,
  PRIMARY KEY (customer_ref, tenant_id, channel)
);
