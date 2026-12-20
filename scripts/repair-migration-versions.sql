-- Remap _sqlx_migrations rows after renumbering duplicate migration versions (#375).
-- Safe to run more than once. Run BEFORE `escrowd migrate` on databases that already applied
-- the old names so sqlx treats the renamed files as already applied and does not re-run them.
--
-- Old names → new names:
--   0008_one_open_dispute_per_bounty → 0015_one_open_dispute_per_bounty
--   0009_repo_suspension             → 0016_repo_suspension
--   0020_housekeeping_metrics        → 0021_housekeeping_metrics

BEGIN;

UPDATE _sqlx_migrations
   SET version = 15
 WHERE version = 8
   AND description = 'one_open_dispute_per_bounty'
   AND NOT EXISTS (
         SELECT 1 FROM _sqlx_migrations m WHERE m.version = 15 AND m.description = 'one_open_dispute_per_bounty'
       );

UPDATE _sqlx_migrations
   SET version = 16
 WHERE version = 9
   AND description = 'repo_suspension'
   AND NOT EXISTS (
         SELECT 1 FROM _sqlx_migrations m WHERE m.version = 16 AND m.description = 'repo_suspension'
       );

UPDATE _sqlx_migrations
   SET version = 21
 WHERE version = 20
   AND description = 'housekeeping_metrics'
   AND NOT EXISTS (
         SELECT 1 FROM _sqlx_migrations m WHERE m.version = 21 AND m.description = 'housekeeping_metrics'
       );

COMMIT;
