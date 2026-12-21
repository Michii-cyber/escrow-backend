use crate::{models::User, new_id};
use chrono::{DateTime, Utc};
use sqlx::PgExecutor;

const COLS: &str = "id, github_id, github_login, avatar_url, wallet, wallet_linked_at, is_admin, created_at, updated_at";

/// Creates the user on first sign-in and refreshes login/avatar/admin flag on every later one.
/// The admin flag follows configuration on each login, never what the browser says.
pub async fn upsert_github<'e>(
    ex: impl PgExecutor<'e>,
    github_id: i64,
    login: &str,
    avatar_url: Option<&str>,
    is_admin: bool,
) -> Result<User, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO users (id, github_id, github_login, avatar_url, is_admin) VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (github_id) DO UPDATE SET github_login = EXCLUDED.github_login, avatar_url = EXCLUDED.avatar_url,
           is_admin = EXCLUDED.is_admin, updated_at = now()
         RETURNING {COLS}"
    )))
    .bind(new_id())
    .bind(github_id)
    .bind(login)
    .bind(avatar_url)
    .bind(is_admin)
    .fetch_one(ex)
    .await
}

pub async fn get<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<Option<User>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM users WHERE id = $1"))).bind(id).fetch_optional(ex).await
}

pub async fn by_github_id<'e>(ex: impl PgExecutor<'e>, github_id: i64) -> Result<Option<User>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM users WHERE github_id = $1"))).bind(github_id).fetch_optional(ex).await
}

pub async fn by_wallet<'e>(ex: impl PgExecutor<'e>, wallet: &str) -> Result<Option<User>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM users WHERE wallet = $1"))).bind(wallet).fetch_optional(ex).await
}

pub async fn by_login<'e>(ex: impl PgExecutor<'e>, login: &str) -> Result<Option<User>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLS} FROM users WHERE lower(github_login) = lower($1) ORDER BY id LIMIT 1")))
        .bind(login)
        .fetch_optional(ex)
        .await
}

/// Fails with a unique violation when another account already holds the address.
pub async fn set_wallet<'e>(ex: impl PgExecutor<'e>, id: &str, address: &str, at: DateTime<Utc>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE users SET wallet = $2, wallet_linked_at = $3, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(address)
        .bind(at)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Bounties this account funded straight on chain (no funding link named them) can now be attributed:
/// once their maintainer wallet is linked to an account, fill in that account's GitHub id. No-op for
/// bounties that already have a maintainer_github_id (from a funding link). Returns the rows changed.
pub async fn backfill_maintainer_github_id<'e>(ex: impl PgExecutor<'e>, user_id: &str) -> Result<u64, sqlx::Error> {
    sqlx::query(
        "UPDATE bounties b SET maintainer_github_id = u.github_id, updated_at = now()
         FROM users u
         WHERE u.id = $1 AND b.maintainer = u.wallet AND b.maintainer_github_id IS NULL",
    )
    .bind(user_id)
    .execute(ex)
    .await
    .map(|r| r.rows_affected())
}

pub async fn clear_wallet<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE users SET wallet = NULL, wallet_linked_at = NULL, updated_at = now() WHERE id = $1")
        .bind(id)
        .execute(ex)
        .await
        .map(|_| ())
}

/// What stops an account from being deleted (#18): anything a payout or a dispute still needs the account for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct DeletionBlockers {
    /// Bounties this account funded that are still `OPEN` or `DISPUTED`.
    pub open_bounties: i64,
    /// Payouts to this account that have not been paid (`CONFIRMED`) and can still be (a `FAILED` payout counts
    /// only while its bounty is open).
    pub unpaid_payouts: i64,
    /// Disputes this account opened that are not resolved or rejected.
    pub open_disputes: i64,
}

impl DeletionBlockers {
    pub fn is_empty(&self) -> bool {
        self.open_bounties == 0 && self.unpaid_payouts == 0 && self.open_disputes == 0
    }
}

pub async fn deletion_blockers<'e>(ex: impl PgExecutor<'e>, user: &User) -> Result<DeletionBlockers, sqlx::Error> {
    sqlx::query_as(
        "SELECT
           (SELECT count(*) FROM bounties b
             WHERE b.status IN ('OPEN', 'DISPUTED')
               AND (b.maintainer_github_id = $1 OR ($2::TEXT IS NOT NULL AND b.maintainer = $2))) AS open_bounties,
           (SELECT count(*) FROM payouts p JOIN bounties b ON b.id = p.bounty_id
             WHERE p.winner_github_id = $1 AND p.status <> 'CONFIRMED'
               AND (p.status <> 'FAILED' OR b.status IN ('OPEN', 'DISPUTED'))) AS unpaid_payouts,
           (SELECT count(*) FROM disputes d
             WHERE d.opened_by_github_id = $1 AND d.status IN ('requested', 'opened_onchain')) AS open_disputes",
    )
    .bind(user.github_id)
    .bind(user.wallet.as_deref())
    .fetch_one(ex)
    .await
}

/// The login an anonymised account gets: `deleted-` and the last 8 characters of its (random) id.
pub fn anonymised_login(id: &str) -> String {
    format!("deleted-{}", &id[id.len().saturating_sub(8)..])
}

/// Account deletion (#18): replaces the login with [`anonymised_login`], drops the avatar, the wallet link and
/// the admin flag. The row itself stays because payouts and disputes refer to its GitHub id. A later GitHub
/// sign-in with the same account fills the profile in again.
pub async fn anonymise<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<Option<User>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE users SET github_login = $2, avatar_url = NULL, wallet = NULL, wallet_linked_at = NULL, is_admin = FALSE,
           updated_at = now()
         WHERE id = $1 RETURNING {COLS}"
    )))
    .bind(id)
    .bind(anonymised_login(id))
    .fetch_optional(ex)
    .await
}
