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
use chrono::{Duration as ChronoDuration, Utc};
use escrow_chain::{ChainReader, ReleaseSigner};
use escrow_db::{
    Db, Job,
    housekeeping_metrics,
    job_metrics::{self, Outcome},
    jobs, sessions, webhooks,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

const LEASE_SECS: i64 = 180;
/// Pause before re-subscribing after the LISTEN connection fails; polling covers the gap.
const LISTEN_RETRY: Duration = Duration::from_secs(5);
/// How often this process's RPC call counts are added to the shared totals.
const RPC_METRICS_EVERY: Duration = Duration::from_secs(15);
/// How often open linked PRs are re-checked on GitHub for a merge whose webhook was missed.
const MERGE_RECOVERY_EVERY: Duration = Duration::from_secs(10 * 60);
/// PRs asked about per pass, so recovery never eats much of an installation's GitHub budget.
const MERGE_RECOVERY_BATCH: i64 = 25;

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

/// Seconds to wait before retrying a job that has failed `attempts` times: 4, 8, 16, ... capped at 15 minutes.
pub fn retry_backoff_secs(attempts: i32) -> i64 {
    (1i64 << (attempts.clamp(1, 20) + 1)).min(15 * 60)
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
                match jobs::claim(&w.db.pool, &kinds_to_run, LEASE_SECS).await {
                    Ok(Some(job)) => run_one(&w, &job, n).await,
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

async fn run_one(w: &WorkerDeps, job: &Job, worker: usize) {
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
    let result = handle_job(w, job).await;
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

/// Hourly reminders, per-minute alerts, missed-merge recovery every ten minutes, daily housekeeping, hourly solvency checks.
pub async fn run_periodic(w: Arc<WorkerDeps>, stop: CancellationToken) {
    let mut reminders = tokio::time::interval(Duration::from_secs(3600));
    let mut alerts = tokio::time::interval(Duration::from_secs(60));
    let mut merges = tokio::time::interval(MERGE_RECOVERY_EVERY);
    let mut housekeeping = tokio::time::interval(Duration::from_secs(6 * 3600));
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
            _ = housekeeping.tick() => run_housekeeping(&w.db, Utc::now()).await,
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
/// stops the ones after it.
pub async fn run_housekeeping(db: &Db, now: chrono::DateTime<Utc>) {
    let pool = &db.pool;
    let steps = [
        ("sessions", sessions::purge_expired(pool, now).await),
        ("wallet_challenges", sessions::purge_challenges(pool, now - ChronoDuration::days(1)).await),
        ("jobs", jobs::purge_done(pool, now - ChronoDuration::days(7)).await),
        // rate-limit windows older than a day are never read again (the shared limiter counts per window)
        ("rate_limits", escrow_db::rate_limits::prune(pool, 86_400).await),
    ];
    for (step, result) in steps {
        let saved = match &result {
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

    #[test]
    fn backoff_grows_and_caps_at_fifteen_minutes() {
        assert_eq!(retry_backoff_secs(1), 4);
        assert_eq!(retry_backoff_secs(2), 8);
        assert_eq!(retry_backoff_secs(5), 64);
        assert_eq!(retry_backoff_secs(20), 900);
        assert_eq!(retry_backoff_secs(0), 4);
        assert_eq!(retry_backoff_secs(-3), 4);
    }
}
