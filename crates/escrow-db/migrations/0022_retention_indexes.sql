-- Data retention (#18): indexes the prune statements use to find old rows without scanning whole tables.
-- Only indexes are added; dropping them undoes this migration without touching any data.
CREATE INDEX IF NOT EXISTS webhook_deliveries_received_at ON webhook_deliveries (received_at) WHERE processed_at IS NOT NULL AND error IS NULL;
CREATE INDEX IF NOT EXISTS jobs_finished_updated_at ON jobs (status, updated_at) WHERE status IN ('done', 'dead');
CREATE INDEX IF NOT EXISTS wallet_challenges_expires_at ON wallet_challenges (expires_at);
CREATE INDEX IF NOT EXISTS ai_reviews_created_at ON ai_reviews (created_at);
