-- Rows removed by each housekeeping step, runs and failures, added to by every worker and read by any API instance (#341).
-- Formerly numbered 0020 (shared with 0020_card_body_hash.sql). Renumbered to 0021; run
-- scripts/repair-migration-versions.sql on databases that applied the old 0020_* name.
CREATE TABLE IF NOT EXISTS housekeeping_metrics (
    step   TEXT   NOT NULL,
    series TEXT   NOT NULL,
    value  BIGINT NOT NULL,
    PRIMARY KEY (step, series)
);
