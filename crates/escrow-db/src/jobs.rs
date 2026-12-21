//! A durable job queue in Postgres. Replaces Redis/BullMQ: one less service to run, and a job is
//! enqueued in the same transaction as the row that caused it, so neither can be lost without the other.
//!
//! Workers claim with `FOR UPDATE SKIP LOCKED` and hold a lease; a worker that dies simply lets its
//! lease expire and the job is picked up again.

use crate::models::Job;
use chrono::{DateTime, Utc};
use sqlx::{
    PgExecutor, PgPool,
    postgres::{PgListener, PgPoolOptions},
};

const COLS: &str = "id, kind, payload, status, run_at, attempts, max_attempts, dedupe_key, last_error, created_at, updated_at";

/// Postgres channel that wakes idle workers. Delivered only if the enqueuing transaction commits.
const CHANNEL: &str = "escrow_jobs";

/// Subscribes to enqueue notifications on a connection of its own, so listening never takes a slot
/// that claims and handlers need from the main pool.
pub async fn listen(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let own =
        PgPoolOptions::new().max_connections(1).max_lifetime(None).idle_timeout(None).connect_lazy_with((*pool.connect_options()).clone());
    let mut listener = PgListener::connect_with(&own).await?;
    listener.listen(CHANNEL).await?;
    Ok(listener)
}

/// Adds a job. With a `dedupe_key`, a still-queued job with that key makes this a no-op (returns `false`).
pub async fn enqueue<'e>(
    ex: impl PgExecutor<'e>,
    kind: &str,
    payload: &serde_json::Value,
    run_at: DateTime<Utc>,
    max_attempts: i32,
    dedupe_key: Option<&str>,
) -> Result<bool, sqlx::Error> {
    // one statement, so it stays atomic on a bare pool; a deduplicated insert returns no row and notifies nobody
    sqlx::query(
        "WITH added AS (
           INSERT INTO jobs (kind, payload, run_at, max_attempts, dedupe_key) VALUES ($1,$2,$3,$4,$5)
           ON CONFLICT (dedupe_key) WHERE status = 'queued' AND dedupe_key IS NOT NULL DO NOTHING
           RETURNING 1)
         SELECT pg_notify($6, '') FROM added",
    )
    .bind(kind)
    .bind(payload)
    .bind(run_at)
    .bind(max_attempts)
    .bind(dedupe_key)
    .bind(CHANNEL)
    .execute(ex)
    .await
    .map(|r| r.rows_affected() == 1)
}

/// Debounce: a newer request replaces the waiting job's run time and payload. A job that is already
/// running is left alone and the new one queues behind it.
pub async fn enqueue_debounced<'e>(
    ex: impl PgExecutor<'e>,
    kind: &str,
    payload: &serde_json::Value,
    run_at: DateTime<Utc>,
    max_attempts: i32,
    dedupe_key: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "WITH added AS (
           INSERT INTO jobs (kind, payload, run_at, max_attempts, dedupe_key) VALUES ($1,$2,$3,$4,$5)
           ON CONFLICT (dedupe_key) WHERE status = 'queued' AND dedupe_key IS NOT NULL
           DO UPDATE SET run_at = EXCLUDED.run_at, payload = EXCLUDED.payload, updated_at = now()
           RETURNING 1)
         SELECT pg_notify($6, '') FROM added",
    )
    .bind(kind)
    .bind(payload)
    .bind(run_at)
    .bind(max_attempts)
    .bind(dedupe_key)
    .bind(CHANNEL)
    .execute(ex)
    .await
    .map(|_| ())
}

/// Takes the next due job and leases it for `lease_secs`. Returns `None` when nothing is due.
/// A job whose lease expired (its worker died) is eligible again while attempts remain.
pub async fn claim<'e>(ex: impl PgExecutor<'e>, kinds: &[&str], lease_secs: i64) -> Result<Option<Job>, sqlx::Error> {
    let kinds: Vec<String> = kinds.iter().map(|k| k.to_string()).collect();
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE jobs SET status = 'running', attempts = attempts + 1, locked_until = now() + make_interval(secs => $2), updated_at = now()
         WHERE id = (
           SELECT id FROM jobs
           WHERE kind = ANY($1)
             AND ((status = 'queued' AND run_at <= now()) OR (status = 'running' AND locked_until < now() AND attempts < max_attempts))
           ORDER BY run_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
         RETURNING {COLS}"
    )))
    .bind(kinds)
    .bind(lease_secs as f64)
    .fetch_optional(ex)
    .await
}

/// Extends a running job's lease by `lease_secs` from now.
///
/// Guarded by `(id, attempts)` and `status = 'running'`, so a stalled worker whose lease already
/// expired and was reclaimed by another worker (which incremented `attempts`), or whose job was
/// already completed/failed/buried, cannot overwrite the current owner's lease.
pub async fn extend_lease<'e>(ex: impl PgExecutor<'e>, id: i64, attempts: i32, lease_secs: i64) -> Result<bool, sqlx::Error> {
    sqlx::query(
        "UPDATE jobs
         SET locked_until = now() + make_interval(secs => $3), updated_at = now()
         WHERE id = $1 AND status = 'running' AND attempts = $2",
    )
    .bind(id)
    .bind(attempts)
    .bind(lease_secs as f64)
    .execute(ex)
    .await
    .map(|r| r.rows_affected() == 1)
}

pub async fn complete<'e>(ex: impl PgExecutor<'e>, id: i64) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET status = 'done', locked_until = NULL, last_error = NULL, updated_at = now() WHERE id = $1")
        .bind(id)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Records a failure. Retries after `backoff_secs` while attempts remain, otherwise the job is `dead`
/// (kept for inspection, never retried). Returns `true` when the job was given up on.
pub async fn fail<'e>(ex: impl PgExecutor<'e>, id: i64, error: &str, backoff_secs: i64) -> Result<bool, sqlx::Error> {
    let dead: bool = sqlx::query_scalar(
        "UPDATE jobs SET
           status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
           run_at = CASE WHEN attempts >= max_attempts THEN run_at ELSE now() + make_interval(secs => $3) END,
           last_error = $2, locked_until = NULL, updated_at = now()
         WHERE id = $1 RETURNING status = 'dead'",
    )
    .bind(id)
    .bind(error)
    .bind(backoff_secs as f64)
    .fetch_one(ex)
    .await?;
    Ok(dead)
}

/// Jobs whose lease expired with no attempts left can never run again: mark them dead so they show up.
pub async fn reap_exhausted<'e>(ex: impl PgExecutor<'e>) -> Result<u64, sqlx::Error> {
    sqlx::query("UPDATE jobs SET status = 'dead', last_error = COALESCE(last_error, 'lease expired'), updated_at = now() WHERE status = 'running' AND locked_until < now() AND attempts >= max_attempts")
        .execute(ex)
        .await
        .map(|r| r.rows_affected())
}

pub async fn count_dead<'e>(ex: impl PgExecutor<'e>) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM jobs WHERE status = 'dead'").fetch_one(ex).await
}

pub async fn count_pending<'e>(ex: impl PgExecutor<'e>) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM jobs WHERE status IN ('queued','running')").fetch_one(ex).await
}

/// Retention (#18): deletes up to `limit` finished (`done`) jobs last updated before `before`.
pub async fn prune_done<'e>(ex: impl PgExecutor<'e>, before: DateTime<Utc>, limit: i64) -> Result<u64, sqlx::Error> {
    prune_status(ex, "done", before, limit).await
}

/// Retention (#18): deletes up to `limit` jobs that gave up (`dead`) and were last updated before `before`.
pub async fn prune_dead<'e>(ex: impl PgExecutor<'e>, before: DateTime<Utc>, limit: i64) -> Result<u64, sqlx::Error> {
    prune_status(ex, "dead", before, limit).await
}

async fn prune_status<'e>(ex: impl PgExecutor<'e>, status: &str, before: DateTime<Utc>, limit: i64) -> Result<u64, sqlx::Error> {
    sqlx::query(
        "DELETE FROM jobs WHERE id IN (
             SELECT id FROM jobs WHERE status = $1 AND updated_at < $2 ORDER BY updated_at LIMIT $3
         )",
    )
    .bind(status)
    .bind(before)
    .bind(limit)
    .execute(ex)
    .await
    .map(|r| r.rows_affected())
}

/// A job that can never succeed (bad payload, permission denied): park it as dead right away, keeping the reason.
pub async fn bury<'e>(ex: impl PgExecutor<'e>, id: i64, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET status = 'dead', last_error = $2, locked_until = NULL, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(error)
        .execute(ex)
        .await
        .map(|_| ())
}

pub async fn get<'e>(ex: impl PgExecutor<'e>, id: i64) -> Result<Option<Job>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM jobs WHERE id = $1"))).bind(id).fetch_optional(ex).await
}

pub struct ListFilter<'a> {
    pub status: &'a str,
    pub kind: Option<&'a str>,
    pub cursor: Option<i64>,
    pub limit: i64,
}

/// Paginated list of jobs for admin inspection, newest first (`id DESC`).
/// Returns up to `filter.limit + 1` rows so the caller can determine whether a next page exists.
pub async fn list<'e>(ex: impl PgExecutor<'e>, filter: &ListFilter<'_>) -> Result<Vec<Job>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLS} FROM jobs
         WHERE status = $1
           AND ($2::text IS NULL OR kind = $2)
           AND ($3::bigint IS NULL OR id < $3)
         ORDER BY id DESC
         LIMIT $4"
    )))
    .bind(filter.status)
    .bind(filter.kind)
    .bind(filter.cursor)
    .bind(filter.limit + 1)
    .fetch_all(ex)
    .await
}

/// Outcome of [`requeue_dead`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequeueOutcome {
    /// The dead job was reset to `queued` with fresh attempts and workers were notified.
    Requeued,
    /// No `dead` job existed with that id (missing or already changed state).
    NotDead,
    /// Another `queued` job already holds the same `dedupe_key`.
    DuplicateQueued,
}

/// Resets a `dead` job back to `queued` with `attempts = 0`, `run_at = now()`,
/// `locked_until = NULL`, and `last_error = NULL`, waking idle workers via `NOTIFY`.
pub async fn requeue_dead<'e>(ex: impl PgExecutor<'e>, id: i64) -> Result<RequeueOutcome, sqlx::Error> {
    let r = sqlx::query(
        "WITH requeued AS (
           UPDATE jobs
           SET status = 'queued', attempts = 0, run_at = now(), locked_until = NULL, last_error = NULL, updated_at = now()
           WHERE id = $1 AND status = 'dead'
           RETURNING 1)
         SELECT pg_notify($2, '') FROM requeued",
    )
    .bind(id)
    .bind(CHANNEL)
    .execute(ex)
    .await;
    match r {
        Ok(done) if done.rows_affected() == 1 => Ok(RequeueOutcome::Requeued),
        Ok(_) => Ok(RequeueOutcome::NotDead),
        Err(e) if crate::is_unique_violation(&e) => Ok(RequeueOutcome::DuplicateQueued),
        Err(e) => Err(e),
    }
}
