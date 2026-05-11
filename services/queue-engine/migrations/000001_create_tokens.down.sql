DROP INDEX IF EXISTS idx_tokens_customer_ref;
DROP INDEX IF EXISTS idx_tokens_tenant_branch;
DROP INDEX IF EXISTS idx_tokens_queue_status;
DROP TABLE IF EXISTS tokens;
DROP TYPE IF EXISTS token_status;
DROP TYPE IF EXISTS token_channel;
