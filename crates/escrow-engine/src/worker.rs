//! The worker: a Postgres-backed job queue plus the long-running loops.
//!
//! Jobs are claimed with `FOR UPDATE SKIP LOCKED` and leased, so several workers can run side by side
//! and a crashed one simply lets its lease expire. Failures retry with exponential backoff; failures that
//! can never succeed (a malformed payload, a permission denied) are parked as dead immediately, with the reason.

use crate::{
    dispatch::{DispatchDeps, dispatch_webhook},
    error::EngineError,
    jobs as kinds,
    ops::{Alert, AlertInputs, AlertSender, collect_alerts, flush_rpc_metrics},
    ports::ReviewRunner,
    pulls::recover_missed_merges,
    sync::{
        GithubCommenter, SyncDeps, announce_payout, dispute_comment_body, post_dispute_comment, refresh_bounty_card, send_refund_reminders,
    },
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use escrow_chain::{ChainReader, ReleaseSigner};
use escrow_core::config::Retention;
use escrow_db::{
    Db, Job, housekeeping_metrics,
    job_metrics::{self, Outcome},
    jobs, reviews, sessions, webhooks,
};
use std::{
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

const LEASE_SECS: i64 = 180;
/// How often a running job renews its lease (one third of the lease window).
const LEASE_HEARTBEAT: Duration = Duration::from_secs(LEASE_SECS as u64 / 3);
/// Pause before re-subscribing after the LISTEN connection fails; polling covers the gap.
const LISTEN_RETRY: Duration = Duration::from_secs(5);
/// How often this process's RPC call counts are added to the shared totals.
const RPC_METRICS_EVERY: Duration = Duration::from_secs(15);
/// PRs asked about per pass, so recovery never eats much of an installation's GitHub budget.
const MERGE_RECOVERY_BATCH: i64 = 25;

/// How often each periodic loop in [`run_periodic`] ticks (#342). `Default` is the built-in schedule; the server
/// builds it from `Config` (`*_INTERVAL_SECS`), and tests can pass short ones. Every value must be non-zero:
/// `tokio::time::interval` panics on a zero period, and `Config` rejects zero before it gets here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeriodicIntervals {
    pub reminders: Duration,
    pub alerts: Duration,
    /// Re-checks open linked PRs on GitHub for a merge whose webhook was missed.
    pub merge_recovery: Duration,
    pub housekeeping: Duration,
    /// Retention windows for [`run_retention`]; the pass runs every `retention.interval_secs` (#18).
    pub retention: Retention,
}

impl Default for PeriodicIntervals {
    fn default() -> Self {
        Self {
            reminders: Duration::from_secs(3600),
            alerts: Duration::from_secs(60),
            merge_recovery: Duration::from_secs(10 * 60),
            housekeeping: Duration::from_secs(6 * 3600),
            retention: Retention::default(),
        }
    }
}

/// Longest `handle_job` may run for a job of `kind` (#344). Every limit sits below `LEASE_SECS`, so a hung
/// handler is cut off and recorded as a failure before its lease expires and a second worker claims the job.
pub fn job_timeout(kind: &str) -> Duration {
    Duration::from_secs(match kind {
        // dispatch may call GitHub, the chain and the payout path several times
        kinds::WEBHOOK => 150,
        // AI review calls the model; the request timeout is already kept below the lease
        kinds::REVIEW => 170,
        // a single GitHub comment or card edit
        _ => 60,
    })
}

/// Runs `fut` for at most `limit`. Running out of time is a transient failure with a clear message, so the job is
/// retried with backoff instead of holding its lease until it expires and then running twice.
pub async fn run_with_timeout<F>(kind: &str, limit: Duration, fut: F) -> Result<String, EngineError>
where
    F: Future<Output = Result<String, EngineError>>,
{
    match tokio::time::timeout(limit, fut).await {
        Ok(result) => result,
        Err(_) => Err(EngineError::Timeout(format!("job kind `{kind}` timed out after {limit:?}"))),
    }
}

pub struct WorkerDeps {
    pub db: Db,
    pub dispatch: DispatchDeps,
    pub sync: SyncDeps,
    pub reviews: Option<Arc<dyn ReviewRunner>>,
    pub chain: Arc<dyn ChainReader>,
    pub relayer: Option<Arc<dyn ReleaseSigner>>,
    pub alerts: Arc<AlertSender>,
    /// False when the GitHub App is not configured: GitHub jobs then stay queued instead of retrying until they die.
    pub github_configured: bool,
    pub min_relayer_xlm: f64,
    pub grace: ChronoDuration,
}

/// Seconds to wait before retrying a job that has failed `attempts` times.
///
/// Base exponential schedule is 4, 8, 16, ... seconds capped at 15 minutes (900 s), with symmetric
/// ±20% random jitter (rounded to whole seconds, at least ±1 s) so retries after an outage spread out.
pub fn retry_backoff_secs(attempts: i32) -> i64 {
    let base = (1i64 << (attempts.clamp(1, 20) + 1)).min(15 * 60);
    escrow_core::backoff::jitter_secs(base, escrow_core::backoff::BACKOFF_JITTER_PCT)
}

fn payload_i64(job: &Job, key: &str) -> Result<i64, EngineError> {
    job.payload.get(key).and_then(|v| v.as_i64()).ok_or_else(|| EngineError::Payload(format!("job {} has no `{key}`", job.id)))
}

fn payload_str<'a>(job: &'a Job, key: &str) -> Result<&'a str, EngineError> {
    job.payload
        .get(key)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| EngineError::Payload(format!("job {} has no `{key}`", job.id)))
}

/// Runs one job. The returned label is for logs.
pub async fn handle_job(w: &WorkerDeps, job: &Job) -> Result<String, EngineError> {
    match job.kind.as_str() {
        kinds::WEBHOOK => {
            let id = payload_str(job, "id")?.to_string();
            let event = payload_str(job, "event")?.to_string();
            let payload = job.payload.get("payload").cloned().unwrap_or_default();
            match dispatch_webhook(&w.dispatch, &event, &payload).await {
                Ok(label) => {
                    webhooks::mark_processed(&w.db.pool, &id, None).await?;
                    Ok(format!("{event}: {label}"))
                }
                Err(e) => {
                    // record the failure on the delivery as soon as retrying is pointless or exhausted
                    if !e.is_transient() || job.attempts >= job.max_attempts {
                        webhooks::mark_processed(&w.db.pool, &id, Some(&e.to_string())).await?;
                    }
                    Err(e)
                }
            }
        }
        kinds::CARD_REFRESH => Ok(format!("card {:?}", refresh_bounty_card(&w.sync, payload_i64(job, "bountyId")?).await?)),
        kinds::PAYOUT_ANNOUNCE => Ok(format!("announced={}", announce_payout(&w.sync, payload_i64(job, "bountyId")?).await?)),
        kinds::DISPUTE_COMMENT => {
            let kind = job.payload.get("kind").and_then(|v| v.as_str()).unwrap_or_default();
            let note = job.payload.get("note").and_then(|v| v.as_str());
            let key = job.payload.get("key").and_then(|v| v.as_str()).unwrap_or_default();
            let body = dispute_comment_body(kind, note);
            Ok(format!("dispute_comment={}", post_dispute_comment(&w.sync, payload_i64(job, "bountyId")?, &body, key).await?))
        }
        kinds::REVIEW => {
            let Some(runner) = &w.reviews else {
                return Err(EngineError::Other("AI review is not configured".into()));
            };
            let force = job.payload.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
            match runner.run(payload_i64(job, "prId")?, force).await {
                Ok(label) => Ok(format!("review {label}")),
                Err(f) if f.transient => Err(EngineError::Chain(escrow_chain::ChainError::Http(f.message))),
                Err(f) => Err(EngineError::Other(f.message)),
            }
        }
        other => Err(EngineError::Other(format!("unknown job kind `{other}`"))),
    }
}

/// Turns enqueue notifications into wake-ups for every idle worker.
async fn forward_notifications(db: Db, wake: watch::Sender<()>, stop: CancellationToken) {
    while !stop.is_cancelled() {
        let listening = async {
            let mut listener = jobs::listen(&db.pool).await?;
            loop {
                // also sent on (re)subscribe: anything enqueued while nobody listened is picked up now
                wake.send_replace(());
                listener.try_recv().await?;
            }
        };
        let failed: Result<(), sqlx::Error> = tokio::select! { _ = stop.cancelled() => return, r = listening => r };
        if let Err(e) = failed {
            tracing::warn!(error = %e, "job notifications unavailable; polling until they return");
        }
        tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(LISTEN_RETRY) => {} }
    }
}

/// Claims and runs jobs until stopped. `concurrency` workers share the queue. An idle worker wakes on an
/// enqueue notification, and polls every `poll` for delayed jobs, retries and missed notifications.
pub async fn run_queue(w: Arc<WorkerDeps>, stop: CancellationToken, concurrency: usize, poll: Duration) {
    run_queue_with_lease(w, stop, concurrency, poll, LEASE_SECS, LEASE_HEARTBEAT).await;
}

/// Like [`run_queue`], with explicit lease duration and heartbeat interval (used by tests to exercise
/// lease renewal without waiting for the 3-minute production lease).
pub async fn run_queue_with_lease(
    w: Arc<WorkerDeps>,
    stop: CancellationToken,
    concurrency: usize,
    poll: Duration,
    lease_secs: i64,
    heartbeat_every: Duration,
) {
    let mut kinds_to_run: Vec<&str> = vec![kinds::WEBHOOK, kinds::CARD_REFRESH, kinds::PAYOUT_ANNOUNCE, kinds::DISPUTE_COMMENT];
    if w.reviews.is_some() {
        kinds_to_run.push(kinds::REVIEW);
    }
    if !w.github_configured {
        kinds_to_run.retain(|k| !kinds::GITHUB_KINDS.contains(k));
        tracing::warn!("GitHub App is not configured: jobs that need it stay queued until it is");
    }
    if kinds_to_run.is_empty() {
        stop.cancelled().await;
        return;
    }
    let mut tasks = tokio::task::JoinSet::new();
    let (wake_tx, wake_rx) = watch::channel(());
    tasks.spawn(forward_notifications(w.db.clone(), wake_tx, stop.clone()));
    for n in 0..concurrency {
        let (w, stop, kinds_to_run, mut wake) = (w.clone(), stop.clone(), kinds_to_run.clone(), wake_rx.clone());
        tasks.spawn(async move {
            while !stop.is_cancelled() {
                // marked before claiming, so a job enqueued during the claim still wakes this worker
                wake.mark_unchanged();
                match jobs::claim(&w.db.pool, &kinds_to_run, lease_secs).await {
                    Ok(Some(job)) => run_one(&w, &job, n, lease_secs, heartbeat_every).await,
                    Ok(None) => {
                        tokio::select! { _ = stop.cancelled() => break, Ok(()) = wake.changed() => {}, _ = tokio::time::sleep(poll) => {} }
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "could not claim a job");
                        tokio::time::sleep(poll).await;
                    }
                }
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// Periodically extends `locked_until` while a job is running. Stops immediately when `done` is
/// cancelled or when the job is no longer owned by this attempt.
async fn heartbeat_lease(pool: sqlx::PgPool, job_id: i64, attempts: i32, lease_secs: i64, every: Duration, done: CancellationToken) {
    let mut tick = tokio::time::interval(every.max(Duration::from_millis(10)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires immediately; consume it so the first renewal runs after `every`.
    tick.tick().await;
    loop {
        tokio::select! {
            _ = done.cancelled() => break,
            _ = tick.tick() => {
                match jobs::extend_lease(&pool, job_id, attempts, lease_secs).await {
                    Ok(true) => tracing::debug!(job = job_id, attempts, "extended job lease"),
                    Ok(false) => {
                        tracing::warn!(job = job_id, attempts, "job lease no longer owned; stopping heartbeat");
                        break;
                    }
                    Err(e) => {
                        tracing::warn!(job = job_id, attempts, error = %e, "could not extend job lease");
                    }
                }
            }
        }
    }
}

async fn run_one(w: &WorkerDeps, job: &Job, worker: usize, lease_secs: i64, heartbeat_every: Duration) {
    // For webhook jobs the GitHub delivery id is the request's correlation id: log it the same way the
    // HTTP layer logs x-request-id, so one search finds the request, its job and every retry.
    let span = tracing::info_span!("job", worker, job = job.id, kind = %job.kind, request_id = tracing::field::Empty);
    if job.kind == kinds::WEBHOOK
        && let Some(id) = job.payload.get("id").and_then(|v| v.as_str())
    {
        span.record("request_id", id);
    }
    async move {
    let pool = &w.db.pool;
    let started = Instant::now();
    let hb_stop = CancellationToken::new();
    // Cancelling on drop ensures a panicked or aborted worker stops renewing its lease immediately.
    let _hb_guard = hb_stop.clone().drop_guard();
    let hb = tokio::spawn(heartbeat_lease(pool.clone(), job.id, job.attempts, lease_secs, heartbeat_every, hb_stop.clone()));
    let result = handle_job(w, job).await;
    hb_stop.cancel();
    let _ = hb.await;
    let elapsed = started.elapsed();
    let outcome = match result {
        Ok(label) => {
            tracing::info!(worker, job = job.id, kind = %job.kind, %label, "job done");
            if let Err(e) = jobs::complete(pool, job.id).await {
                tracing::error!(job = job.id, error = %e, "could not mark the job done");
            }
            Outcome::Success
        }
        Err(e) if e.is_transient() => {
            let mut wait = retry_backoff_secs(job.attempts);
            // a rate limit names the time GitHub will accept calls again: never retry before it
            if let Some(at) = e.retry_at() {
                wait = wait.max((at - Utc::now()).num_seconds().max(1));
            }
            tracing::warn!(worker, job = job.id, kind = %job.kind, attempt = job.attempts, error = %e, retry_in_secs = wait, "job failed, will retry");
            match jobs::fail(pool, job.id, &e.to_string(), wait).await {
                Ok(true) => {
                    tracing::error!(job = job.id, kind = %job.kind, "job gave up after its last attempt");
                    Outcome::Dead
                }
                Ok(false) => Outcome::Retry,
                Err(db) => {
                    tracing::error!(job = job.id, error = %db, "could not record the failure");
                    // the lease lapses and the job is claimed again
                    Outcome::Retry
                }
            }
        }
        Err(e) => {
            tracing::error!(worker, job = job.id, kind = %job.kind, error = %e, "job can never succeed; parked as dead");
            let _ = jobs::bury(pool, job.id, &e.to_string()).await;
            Outcome::Dead
        }
    };
    // best effort: losing a sample must never affect the job
    if let Err(e) = job_metrics::observe(pool, &job.kind, outcome, elapsed).await {
        tracing::warn!(job = job.id, error = %e, "could not save job metrics");
    }
    }
    .instrument(span)
    .await
}

/// Refund reminders, alert checks, missed-merge recovery and housekeeping on the given `intervals`, plus hourly
/// solvency checks, RPC metric flushes and the pending-wallet sweep on fixed schedules.
pub async fn run_periodic(w: Arc<WorkerDeps>, stop: CancellationToken, intervals: PeriodicIntervals) {
    let mut reminders = tokio::time::interval(intervals.reminders);
    let mut alerts = tokio::time::interval(intervals.alerts);
    let mut merges = tokio::time::interval(intervals.merge_recovery);
    let mut housekeeping = tokio::time::interval(intervals.housekeeping);
    let mut retention = tokio::time::interval(Duration::from_secs(intervals.retention.interval_secs));
    let mut solvency = tokio::time::interval(Duration::from_secs(3600));
    let mut rpc_metrics = tokio::time::interval(RPC_METRICS_EVERY);
    let mut pending_wallets = tokio::time::interval(Duration::from_secs(5 * 60));
    // where the merge recovery walk continues: each pass checks the next batch, wrapping around at the end
    let mut merges_after: Option<i64> = None;
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = rpc_metrics.tick() => flush_rpc_metrics_logged(&w.db).await,
            _ = merges.tick(), if w.github_configured => {
                match recover_missed_merges(&w.dispatch.pulls, w.sync.gh.as_ref(), merges_after, MERGE_RECOVERY_BATCH).await {
                    Ok(sweep) => {
                        if !sweep.merged.is_empty() {
                            tracing::info!(prs = ?sweep.merged, "recovered missed merges");
                        }
                        merges_after = sweep.next_after;
                    }
                    Err(e) => tracing::warn!(error = %e, "merge recovery skipped"),
                }
            }
            _ = reminders.tick() => {
                let commenter = GithubCommenter { db: w.db.clone(), gh: w.sync.gh.clone() };
                match send_refund_reminders(&w.db, &commenter, w.grace, &w.sync.web_url, Utc::now()).await {
                    Ok(r) if !r.is_empty() => tracing::info!(sent = ?r.sent, failed = ?r.failed, "refund reminders"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "reminders skipped"),
                }
            }
            _ = alerts.tick() => run_alerts_tick(&w).await,
            _ = housekeeping.tick() => run_housekeeping(&w.db).await,
            _ = retention.tick() => {
                run_retention(&w.db, Utc::now(), &intervals.retention).await;
            }
            _ = solvency.tick() => {
                match run_solvency_checks(&w.db, w.chain.as_ref(), &w.alerts).await {
                    Ok(count) if count > 0 => tracing::info!(checks = count, "solvency checks completed"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "solvency check skipped"),
                }
            }
            _ = pending_wallets.tick() => {
                match escrow_payouts::sweep_pending_wallets(&w.dispatch.pulls.payouts).await {
                    Ok(n) if n > 0 => tracing::info!(advanced = n, "swept pending-wallet payouts"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "pending-wallet payout sweep skipped"),
                }
            }
        }
    }
    flush_rpc_metrics_logged(&w.db).await;
}

/// One housekeeping pass (#341). Each step logs the rows it removed at info level, or its error at warn level with the
/// step name, and adds to the shared counters behind `skillescrow_housekeeping_*` in `/metrics`. A failing step never
/// stops the ones after it. Expired sessions and old jobs are removed by [`run_retention`] (#18).
pub async fn run_housekeeping(db: &Db) {
    let pool = &db.pool;
    // rate-limit windows older than a day are never read again (the shared limiter counts per window)
    let steps = vec![("rate_limits", escrow_db::rate_limits::prune(pool, 86_400).await)];
    record_steps(db, &steps).await;
}

/// The rows each retention step removed, or the error that stopped it, in run order.
pub type RetentionReport = Vec<(&'static str, Result<u64, sqlx::Error>)>;

/// Runs `batch(limit)` until a batch removes fewer than `limit` rows, so no single DELETE holds its locks for
/// long, and returns the total removed. Re-running it once the table is clean removes nothing.
pub async fn drain_batches<F, Fut>(limit: i64, mut batch: F) -> Result<u64, sqlx::Error>
where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = Result<u64, sqlx::Error>>,
{
    let limit = limit.max(1);
    let mut total = 0;
    loop {
        let removed = batch(limit).await?;
        total += removed;
        if removed < limit.unsigned_abs() {
            return Ok(total);
        }
    }
}

/// The data retention pass (#18), run daily by the worker and on demand by `escrowd prune`. Deletes, in batches of
/// `policy.batch_size`: webhook deliveries processed without error, finished and dead jobs, expired sessions and
/// wallet challenges, and AI reviews whose bounties are all closed, each once older than its window. Nothing a
/// non-terminal bounty, an unpaid payout or a dispute still needs is removed (see [`reviews::prune_closed`]).
/// Each step's count is logged and added to the `skillescrow_housekeeping_*` counters; a failing step never stops
/// the ones after it.
pub async fn run_retention(db: &Db, now: DateTime<Utc>, policy: &Retention) -> RetentionReport {
    let pool = &db.pool;
    let limit = i64::from(policy.batch_size);
    let ago = |days: u32| now - ChronoDuration::days(i64::from(days));
    let steps: RetentionReport = vec![
        ("webhook_deliveries", drain_batches(limit, |l| webhooks::prune_delivered(pool, ago(policy.webhook_deliveries_days), l)).await),
        ("jobs", drain_batches(limit, |l| jobs::prune_done(pool, ago(policy.done_jobs_days), l)).await),
        ("dead_jobs", drain_batches(limit, |l| jobs::prune_dead(pool, ago(policy.dead_jobs_days), l)).await),
        ("sessions", drain_batches(limit, |l| sessions::prune_expired(pool, ago(policy.expired_sessions_days), l)).await),
        ("wallet_challenges", drain_batches(limit, |l| sessions::prune_challenges(pool, ago(policy.expired_sessions_days), l)).await),
        ("ai_reviews", drain_batches(limit, |l| reviews::prune_closed(pool, ago(policy.ai_reviews_days), l)).await),
    ];
    record_steps(db, &steps).await;
    steps
}

/// Logs each step's outcome and adds it to the shared housekeeping counters (best effort).
async fn record_steps(db: &Db, steps: &[(&'static str, Result<u64, sqlx::Error>)]) {
    let pool = &db.pool;
    for (step, result) in steps {
        let step = *step;
        let saved = match result {
            Ok(rows) => {
                tracing::info!(step, rows_purged = rows, "housekeeping step done");
                housekeeping_metrics::record_success(pool, step, *rows).await
            }
            Err(e) => {
                tracing::warn!(step, error = %e, "housekeeping step failed");
                housekeeping_metrics::record_failure(pool, step).await
            }
        };
        // best effort: losing a sample must never affect housekeeping
        if let Err(e) = saved {
            tracing::warn!(step, error = %e, "could not save housekeeping metrics");
        }
    }
}

pub async fn run_alerts_tick(w: &WorkerDeps) {
    if let Err(e) = jobs::reap_exhausted(&w.db.pool).await {
        tracing::warn!(error = %e, "reap_exhausted failed");
    }
    // #108: the failed-read case is its own alert, so pass the Result through rather
    // than silently collapsing the error to None.
    let balance = match &w.relayer {
        Some(r) => Some(r.balance_xlm().await.map_err(|e| e.to_string())),
        None => None,
    };
    // #369: every channel account is checked too; a dry one is quarantined and stalls payouts.
    let channel_balances = match &w.relayer {
        Some(r) => r.channel_balances_xlm().await.into_iter().map(|(addr, bal)| (addr, bal.map_err(|e| e.to_string()))).collect(),
        None => vec![],
    };
    let tip = w.chain.latest_ledger().await.ok();
    match collect_alerts(
        &w.db,
        &AlertInputs {
            relayer_balance_xlm: balance,
            min_relayer_xlm: w.min_relayer_xlm,
            channel_balances,
            latest_ledger: tip,
            now: Utc::now(),
        },
    )
    .await
    {
        Ok(msgs) => {
            w.alerts.send(&msgs, Instant::now()).await;
        }
        Err(e) => tracing::warn!(error = %e, "alert check failed"),
    }
}

async fn flush_rpc_metrics_logged(db: &Db) {
    if let Err(e) = flush_rpc_metrics(db).await {
        tracing::warn!(error = %e, "could not save RPC metrics; they are kept for the next attempt");
    }
}

async fn run_solvency_checks(
    db: &escrow_db::Db,
    chain: &dyn escrow_chain::ChainReader,
    alerts: &Arc<AlertSender>,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
    let tokens: Vec<String> = sqlx::query_scalar("SELECT DISTINCT token FROM bounties ORDER BY token").fetch_all(&db.pool).await?;

    for token in &tokens {
        match crate::solvency::check_token_solvency(db, chain, token).await {
            Ok((check, alert_msg)) => {
                if let Some(msg) = alert_msg {
                    tracing::warn!(token = %token, severity = ?check.severity, "solvency alert: {}", msg);
                    if check.severity == crate::solvency::SolvencySeverity::Critical {
                        alerts.send(&[Alert::new(format!("solvency_{token}"), msg)], Instant::now()).await;
                    }
                }
            }
            Err(e) => {
                tracing::warn!(token = %token, error = %e, "solvency check failed");
            }
        }
    }

    Ok(tokens.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn backoff_grows_caps_and_stays_within_jitter_bounds() {
        for (attempts, expected_low, expected_high) in [(-3, 3, 5), (0, 3, 5), (1, 3, 5), (2, 6, 10), (5, 51, 77), (20, 720, 1080)] {
            for _ in 0..200 {
                let secs = retry_backoff_secs(attempts);
                assert!(
                    (expected_low..=expected_high).contains(&secs),
                    "attempts={attempts}: {secs}s outside [{expected_low}, {expected_high}]"
                );
            }
        }
        let samples: HashSet<i64> = (0..200).map(|_| retry_backoff_secs(20)).collect();
        assert!(samples.len() > 1, "expected jittered retries to vary");
    }

    #[test]
    fn default_intervals_match_the_historical_schedule() {
        let d = PeriodicIntervals::default();
        assert_eq!(
            (d.reminders.as_secs(), d.alerts.as_secs(), d.merge_recovery.as_secs(), d.housekeeping.as_secs()),
            (3600, 60, 600, 21_600)
        );
    }

    #[test]
    fn every_job_timeout_is_below_the_lease() {
        for kind in [kinds::WEBHOOK, kinds::CARD_REFRESH, kinds::PAYOUT_ANNOUNCE, kinds::DISPUTE_COMMENT, kinds::REVIEW, "unknown"] {
            assert!(job_timeout(kind).as_secs() < LEASE_SECS as u64, "{kind}");
        }
    }

    #[tokio::test]
    async fn a_handler_that_never_returns_times_out_as_a_transient_failure() {
        let hung = std::future::pending::<Result<String, EngineError>>();
        let err = run_with_timeout("webhook", Duration::from_millis(50), hung).await.unwrap_err();
        assert!(matches!(err, EngineError::Timeout(_)));
        assert!(err.is_transient(), "a timeout must be retried, not parked as dead");
        assert_eq!(err.to_string(), "job kind `webhook` timed out after 50ms");
    }

    #[tokio::test]
    async fn a_handler_that_finishes_in_time_keeps_its_result() {
        let ok = async { Ok::<_, EngineError>("done".to_string()) };
        assert_eq!(run_with_timeout("card_refresh", Duration::from_secs(5), ok).await.unwrap(), "done");
        let failed = async { Err::<String, _>(EngineError::Other("boom".into())) };
        let err = run_with_timeout("card_refresh", Duration::from_secs(5), failed).await.unwrap_err();
        assert!(matches!(err, EngineError::Other(_)));
    }
}
