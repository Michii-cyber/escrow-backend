//! Running totals for the worker's housekeeping pass, shared by every worker so any API instance can report them.
//!
//! Three series per step: rows purged, runs, and failures. The table holds `steps × 3` rows however long the
//! worker runs.

use sqlx::PgExecutor;

/// Rows the step removed, summed over every run.
pub const SERIES_ROWS_PURGED: &str = "rows_purged";
/// Runs that completed (including those that removed nothing).
pub const SERIES_RUNS: &str = "runs";
/// Runs whose query failed.
pub const SERIES_FAILURES: &str = "failures";

/// `(step, series, value)`
pub type Row = (String, String, i64);

/// Adds a completed run of `step` that removed `rows` rows, in one atomic statement.
pub async fn record_success<'e>(ex: impl PgExecutor<'e>, step: &str, rows: u64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO housekeeping_metrics (step, series, value) VALUES ($1, $2, $3), ($1, $4, 1)
         ON CONFLICT (step, series) DO UPDATE SET value = housekeeping_metrics.value + EXCLUDED.value",
    )
    .bind(step)
    .bind(SERIES_ROWS_PURGED)
    .bind(i64::try_from(rows).unwrap_or(i64::MAX))
    .bind(SERIES_RUNS)
    .execute(ex)
    .await
    .map(|_| ())
}

/// Adds one failed run of `step`.
pub async fn record_failure<'e>(ex: impl PgExecutor<'e>, step: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO housekeeping_metrics (step, series, value) VALUES ($1, $2, 1)
         ON CONFLICT (step, series) DO UPDATE SET value = housekeeping_metrics.value + 1",
    )
    .bind(step)
    .bind(SERIES_FAILURES)
    .execute(ex)
    .await
    .map(|_| ())
}

pub async fn all<'e>(ex: impl PgExecutor<'e>) -> Result<Vec<Row>, sqlx::Error> {
    sqlx::query_as("SELECT step, series, value FROM housekeeping_metrics").fetch_all(ex).await
}
