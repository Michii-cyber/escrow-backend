//! Payout bookkeeping. One payout per bounty: the idempotency key `release:<bounty_id>` is unique, so a
//! second merged PR can never create a second payout. Every status change is a guarded UPDATE.

use crate::{is_unique_violation, models::Payout, new_id};
use chrono::{DateTime, Utc};
use escrow_core::PayoutStatus;
use serde::Serialize;
use sqlx::{PgExecutor, Postgres, QueryBuilder};

const COLS: &str = "id, bounty_id, pr_number, winner_github_id, winner_address, payout_amount::text AS payout_amount, status, idempotency_key, tx_hash, attempts, last_error, created_at, updated_at, failure_notified_at, next_attempt_at";

pub fn idempotency_key(bounty_id: i64) -> String {
    format!("release:{bounty_id}")
}

/// `Ok(None)` means a payout for this bounty already exists (first merge wins).
pub async fn create_pending<'e>(
    ex: impl PgExecutor<'e>,
    bounty_id: i64,
    pr_number: i32,
    winner_github_id: i64,
) -> Result<Option<Payout>, sqlx::Error> {
    let r = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO payouts (id, bounty_id, pr_number, winner_github_id, status, idempotency_key) VALUES ($1,$2,$3,$4,'PENDING_WALLET',$5) RETURNING {COLS}"
    )))
    .bind(new_id())
    .bind(bounty_id)
    .bind(pr_number)
    .bind(winner_github_id)
    .bind(idempotency_key(bounty_id))
    .fetch_one(ex)
    .await;
    match r {
        Ok(p) => Ok(Some(p)),
        Err(e) if is_unique_violation(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// One payout row per recipient in a split release.
pub async fn create_split_confirmed<'e>(
    ex: impl PgExecutor<'e>, bounty_id: i64, pr_number: i32, winner_github_id: Option<i64>,
    winner_address: &str, amount: i128, tx_hash: &str, deferred: bool,
) -> Result<bool, sqlx::Error> {
    let key = format!("release:{bounty_id}:{winner_address}");
    sqlx::query("INSERT INTO payouts (id, bounty_id, pr_number, winner_github_id, winner_address, payout_amount, status, idempotency_key, tx_hash) VALUES ($1,$2,$3,$4,$5,$6::numeric,$7,$8,$9) ON CONFLICT (idempotency_key) DO NOTHING")
        .bind(new_id()).bind(bounty_id).bind(pr_number).bind(winner_github_id).bind(winner_address)
        .bind(amount.to_string()).bind(if deferred { "AWAITING_MAINTAINER" } else { "CONFIRMED" }).bind(key).bind(tx_hash)
        .execute(ex).await.map(|r| r.rows_affected() == 1)
}
pub async fn for_bounty<'e>(ex: impl PgExecutor<'e>, bounty_id: i64) -> Result<Option<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM payouts WHERE idempotency_key = $1")))
        .bind(idempotency_key(bounty_id))
        .fetch_optional(ex)
        .await
}

pub async fn get<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<Option<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM payouts WHERE id = $1"))).bind(id).fetch_optional(ex).await
}

pub async fn all_for_bounty<'e>(ex: impl PgExecutor<'e>, bounty_id: i64) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM payouts WHERE bounty_id = $1 ORDER BY created_at")))
        .bind(bounty_id)
        .fetch_all(ex)
        .await
}

/// Batch counterpart of `all_for_bounty`.
pub async fn all_for_bounties<'e>(ex: impl PgExecutor<'e>, bounty_ids: &[i64]) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM payouts WHERE bounty_id = ANY($1) ORDER BY bounty_id, created_at")))
        .bind(bounty_ids)
        .fetch_all(ex)
        .await
}

/// Moves PENDING_WALLET forward. Guarded: of several concurrent callers exactly one gets `true`.
pub async fn release_from_pending<'e>(ex: impl PgExecutor<'e>, id: &str, status: PayoutStatus, address: &str) -> Result<bool, sqlx::Error> {
    sqlx::query("UPDATE payouts SET status = $2, winner_address = $3, updated_at = now() WHERE id = $1 AND status = 'PENDING_WALLET'")
        .bind(id)
        .bind(status.as_str())
        .bind(address)
        .execute(ex)
        .await
        .map(|r| r.rows_affected() == 1)
}

pub async fn mark_failed<'e>(ex: impl PgExecutor<'e>, id: &str, error: &str, bump_attempts: bool) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET status = 'FAILED', last_error = $2, attempts = attempts + $3, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(error)
        .bind(i32::from(bump_attempts))
        .execute(ex)
        .await
        .map(|_| ())
}

pub async fn mark_confirmed<'e>(ex: impl PgExecutor<'e>, id: &str, tx_hash: Option<&str>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE payouts SET status = 'CONFIRMED', tx_hash = COALESCE($2, tx_hash), last_error = NULL, next_attempt_at = NULL, updated_at = now() WHERE id = $1",
    )
    .bind(id)
    .bind(tx_hash)
    .execute(ex)
    .await
    .map(|_| ())
}

/// Records the submitted hash BEFORE anyone waits on it, so a crash can never lead to a second submission.
pub async fn mark_submitted<'e>(ex: impl PgExecutor<'e>, id: &str, tx_hash: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET status = 'SUBMITTED', tx_hash = $2, attempts = attempts + 1, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(tx_hash)
        .execute(ex)
        .await
        .map(|_| ())
}

/// #107: claims the one "payout needs attention" PR comment for this payout. Returns `true` the
/// first time it is called against a FAILED row; subsequent calls (another pass through
/// `relay_release`, another `advance`) return `false` and the caller must not comment again.
///
/// Guarded on `failure_notified_at IS NULL` so that concurrent callers resolve to exactly one
/// writer. The row's status check keeps the column from being set on a payout that is still
/// moving (QUEUED / SUBMITTED) and would later succeed.
pub async fn claim_failure_notice<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query("UPDATE payouts SET failure_notified_at = now() WHERE id = $1 AND status = 'FAILED' AND failure_notified_at IS NULL")
        .bind(id)
        .execute(ex)
        .await
        .map(|r| r.rows_affected() == 1)
}

pub async fn record_attempt_error<'e>(ex: impl PgExecutor<'e>, id: &str, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET last_error = $2, attempts = attempts + 1, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(error)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Persists when the relayer may next attempt a transiently failed payout.
pub async fn schedule_retry<'e>(ex: impl PgExecutor<'e>, id: &str, next_attempt_at: DateTime<Utc>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET next_attempt_at = $2, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(next_attempt_at)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Clears any persisted retry backoff so the payout has no stale schedule.
pub async fn clear_retry<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET next_attempt_at = NULL, updated_at = now() WHERE id = $1").bind(id).execute(ex).await.map(|_| ())
}

/// A submitted transaction that provably cannot land any more: forget its hash and submit afresh.
pub async fn requeue<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE payouts SET status = 'QUEUED', tx_hash = NULL, attempts = 0, last_error = NULL, next_attempt_at = NULL, updated_at = now() WHERE id = $1")
        .bind(id)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Admin retry: only a FAILED payout with no submitted transaction. Returns whether it was re-queued.
pub async fn retry_failed<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query("UPDATE payouts SET status = 'QUEUED', attempts = 0, last_error = NULL, next_attempt_at = NULL, updated_at = now() WHERE id = $1 AND status = 'FAILED' AND tx_hash IS NULL")
        .bind(id)
        .execute(ex)
        .await
        .map(|r| r.rows_affected() == 1)
}

/// #104: admin reconcile path - a FAILED payout whose on-chain transaction is gone and whose
/// bounty is still OPEN. Clears the hash and re-queues so the relayer submits a fresh one.
/// Guarded to a FAILED row with a hash; returns whether the row was re-queued.
pub async fn requeue_failed_with_hash<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query(
        "UPDATE payouts SET status = 'QUEUED', tx_hash = NULL, attempts = 0, last_error = NULL, next_attempt_at = NULL, updated_at = now()
         WHERE id = $1 AND status = 'FAILED' AND tx_hash IS NOT NULL",
    )
    .bind(id)
    .execute(ex)
    .await
    .map(|r| r.rows_affected() == 1)
}

/// The indexer saw the release on chain: whatever state we were in, the payout is done.
pub async fn confirm_from_chain<'e>(ex: impl PgExecutor<'e>, bounty_id: i64, tx_hash: &str, winner: &str) -> Result<u64, sqlx::Error> {
    sqlx::query(
        "UPDATE payouts SET status = 'CONFIRMED', tx_hash = $2, winner_address = $3, next_attempt_at = NULL, updated_at = now()
         WHERE bounty_id = $1 AND status IN ('QUEUED','SUBMITTED','AWAITING_MAINTAINER')",
    )
    .bind(bounty_id)
    .bind(tx_hash)
    .bind(winner)
    .execute(ex)
    .await
    .map(|r| r.rows_affected())
}

/// A deferred release remains claimable until its Claimed event arrives.
pub async fn defer_from_chain_returning<'e>(ex: impl PgExecutor<'e>, bounty_id: i64, tx_hash: &str, winner: &str) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as("WITH prior AS (SELECT id, status FROM payouts WHERE bounty_id = $1 AND (winner_address IS NULL OR winner_address = $3) AND status IN ('PENDING_WALLET','QUEUED','SUBMITTED','AWAITING_MAINTAINER')), upd AS (UPDATE payouts SET status = 'AWAITING_MAINTAINER', tx_hash = $2, winner_address = $3, next_attempt_at = NULL, updated_at = now() WHERE bounty_id = $1 AND (winner_address IS NULL OR winner_address = $3) AND status IN ('PENDING_WALLET','QUEUED','SUBMITTED','AWAITING_MAINTAINER') RETURNING id) SELECT p.id, p.status FROM prior p JOIN upd u ON u.id = p.id")
        .bind(bounty_id).bind(tx_hash).bind(winner).fetch_all(ex).await
}

/// A claimed deferred payout is final. Matching address and bounty protects split recipients.
pub async fn confirm_claimed_from_chain_returning<'e>(ex: impl PgExecutor<'e>, bounty_id: i64, tx_hash: &str, winner: &str) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as("WITH prior AS (SELECT id, status FROM payouts WHERE bounty_id = $1 AND winner_address = $3 AND status IN ('PENDING_WALLET','QUEUED','SUBMITTED','AWAITING_MAINTAINER','FAILED')), upd AS (UPDATE payouts SET status = 'CONFIRMED', tx_hash = $2, winner_address = $3, last_error = NULL, next_attempt_at = NULL, updated_at = now() WHERE bounty_id = $1 AND winner_address = $3 AND status IN ('PENDING_WALLET','QUEUED','SUBMITTED','AWAITING_MAINTAINER','FAILED') RETURNING id) SELECT p.id, p.status FROM prior p JOIN upd u ON u.id = p.id")
        .bind(bounty_id).bind(tx_hash).bind(winner).fetch_all(ex).await
}
/// #105: audit-friendly variant of `confirm_from_chain`. Returns the id and prior status of
/// every payout the UPDATE touched, so the indexer can write a `payout.confirmed` audit entry
/// inside the same transaction. The CTE snapshots the pre-UPDATE status via a data-modifying
/// subquery - in Postgres a CTE's SELECT shares its snapshot with the enclosing statement,
/// so `prior.status` is the value before the write.
pub async fn confirm_from_chain_returning<'e>(
    ex: impl PgExecutor<'e>,
    bounty_id: i64,
    tx_hash: &str,
    winner: &str,
) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as(
        "WITH prior AS (
             SELECT id, status FROM payouts
             WHERE bounty_id = $1 AND status IN ('QUEUED','SUBMITTED','AWAITING_MAINTAINER')
         ),
         upd AS (
             UPDATE payouts SET status = 'CONFIRMED', tx_hash = $2, winner_address = $3, next_attempt_at = NULL, updated_at = now()
             WHERE bounty_id = $1 AND status IN ('QUEUED','SUBMITTED','AWAITING_MAINTAINER')
             RETURNING id
         )
         SELECT p.id, p.status FROM prior p JOIN upd u ON u.id = p.id",
    )
    .bind(bounty_id)
    .bind(tx_hash)
    .bind(winner)
    .fetch_all(ex)
    .await
}

/// Payouts the relayer should work on at `now`, oldest first, excluding those still backing off.
pub async fn due<'e>(ex: impl PgExecutor<'e>, now: DateTime<Utc>, limit: i64) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLS} FROM payouts
         WHERE status IN ('QUEUED','SUBMITTED')
           AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
         ORDER BY created_at
         LIMIT $2"
    )))
    .bind(now)
    .bind(limit)
    .fetch_all(ex)
    .await
}

#[derive(Debug, Clone)]
pub struct ListFilter {
    pub status: PayoutStatus,
    pub bounty_id: Option<i64>,
    pub cursor: Option<String>,
    pub limit: i64,
}

/// Returns up to `limit + 1` rows ordered newest-first (`updated_at DESC, id DESC`) so the caller
/// can tell whether another page exists.
pub async fn list<'e>(ex: impl PgExecutor<'e>, f: &ListFilter) -> Result<Vec<Payout>, sqlx::Error> {
    let mut q: QueryBuilder<Postgres> = QueryBuilder::new(format!("SELECT {COLS} FROM payouts WHERE status = "));
    q.push_bind(f.status.as_str());
    if let Some(bounty_id) = f.bounty_id {
        q.push(" AND bounty_id = ").push_bind(bounty_id);
    }
    if let Some(cursor) = &f.cursor {
        q.push(" AND (updated_at, id) < (SELECT updated_at, id FROM payouts WHERE id = ").push_bind(cursor.clone()).push(")");
    }
    q.push(" ORDER BY updated_at DESC, id DESC LIMIT ").push_bind(f.limit + 1);
    q.build_query_as::<Payout>().fetch_all(ex).await
}

pub async fn by_status<'e>(ex: impl PgExecutor<'e>, status: PayoutStatus, limit: i64) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM payouts WHERE status = $1 ORDER BY updated_at DESC, id DESC LIMIT $2")))
        .bind(status.as_str())
        .bind(limit)
        .fetch_all(ex)
        .await
}

pub async fn pending_for_winner<'e>(ex: impl PgExecutor<'e>, github_id: i64) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLS} FROM payouts WHERE winner_github_id = $1 AND status = 'PENDING_WALLET' ORDER BY created_at"
    )))
    .bind(github_id)
    .fetch_all(ex)
    .await
}

/// Payouts still in `PENDING_WALLET` whose winner already has a wallet linked.
pub async fn pending_with_wallet<'e>(ex: impl PgExecutor<'e>, limit: i64) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLS} FROM payouts
         WHERE status = 'PENDING_WALLET'
           AND EXISTS (SELECT 1 FROM users u WHERE u.github_id = payouts.winner_github_id AND u.wallet IS NOT NULL)
         ORDER BY created_at LIMIT $1"
    )))
    .bind(limit)
    .fetch_all(ex)
    .await
}

pub async fn count_by_status<'e>(ex: impl PgExecutor<'e>, statuses: &[PayoutStatus]) -> Result<i64, sqlx::Error> {
    let s: Vec<&str> = statuses.iter().map(|s| s.as_str()).collect();
    sqlx::query_scalar("SELECT count(*) FROM payouts WHERE status = ANY($1)").bind(s).fetch_one(ex).await
}

/// A payout with the bounty facts a contributor's earnings page needs.
#[derive(Debug, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Earning {
    #[serde(flatten)]
    #[sqlx(flatten)]
    pub payout: Payout,
    #[sqlx(skip)]
    pub bounty: Option<EarningBounty>,
    #[serde(skip)]
    pub b_token: String,
    #[serde(skip)]
    pub b_amount: String,
    #[serde(skip)]
    pub b_fee_bps: i32,
    #[serde(skip)]
    pub b_title: String,
    #[serde(skip)]
    pub b_id: i64,
    #[serde(skip)]
    pub b_url: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EarningBounty {
    #[serde(serialize_with = "crate::serde_helpers::i64_string")]
    pub id: i64,
    pub issue_url: String,
    pub token: String,
    pub amount: String,
    pub fee_bps: i32,
    pub issue_title: String,
}

/// One page of a contributor's payouts, newest first (`created_at DESC, id DESC`). `cursor` is the id of the
/// last payout on the previous page; returns up to `limit + 1` rows so the caller can tell whether another page exists.
pub async fn earnings<'e>(
    ex: impl PgExecutor<'e>,
    github_id: i64,
    only_confirmed: bool,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<Earning>, sqlx::Error> {
    let mut rows: Vec<Earning> = sqlx::query_as(
        "SELECT p.id, p.bounty_id, p.pr_number, p.winner_github_id, p.winner_address, p.status, p.idempotency_key, p.tx_hash, p.attempts,
                p.last_error, p.created_at, p.updated_at, p.failure_notified_at, p.payout_amount::text AS payout_amount,
                b.token AS b_token, b.amount::text AS b_amount, b.fee_bps AS b_fee_bps, b.issue_title AS b_title, b.id AS b_id, b.issue_url AS b_url
         FROM payouts p JOIN bounties b ON b.id = p.bounty_id
         WHERE p.winner_github_id = $1 AND ($2 = FALSE OR p.status = 'CONFIRMED')
           AND ($3::text IS NULL OR (p.created_at, p.id) < (SELECT c.created_at, c.id FROM payouts c WHERE c.id = $3 AND c.winner_github_id = $1))
         ORDER BY p.created_at DESC, p.id DESC LIMIT $4",
    )
    .bind(github_id)
    .bind(only_confirmed)
    .bind(cursor)
    .bind(limit + 1)
    .fetch_all(ex)
    .await?;
    for r in &mut rows {
        r.bounty = Some(EarningBounty {
            id: r.b_id,
            issue_url: r.b_url.clone(),
            token: r.b_token.clone(),
            amount: r.b_amount.clone(),
            fee_bps: r.b_fee_bps,
            issue_title: r.b_title.clone(),
        });
    }
    Ok(rows)
}
