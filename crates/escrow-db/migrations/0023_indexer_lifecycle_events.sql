-- #312-315: lifecycle events added to the indexer.
ALTER TABLE disputes DROP CONSTRAINT IF EXISTS disputes_status_check;
ALTER TABLE disputes ADD CONSTRAINT disputes_status_check
  CHECK (status IN ('requested', 'opened_onchain', 'resolved', 'rejected', 'expired'));

-- Split releases record one row per recipient, including recipients without a linked GitHub account.
ALTER TABLE payouts ALTER COLUMN winner_github_id DROP NOT NULL;
ALTER TABLE payouts ADD COLUMN payout_amount NUMERIC(39,0);
