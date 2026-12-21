//! Webhook delivery de-duplication, the indexer's resume point, and outbound subscriptions.

use crate::models::IndexerCursor;
use chrono::{DateTime, Utc};
use sqlx::PgExecutor;

/// `true` for a delivery we have not seen; `false` for a redelivery (GitHub retries).
pub async fn insert_delivery<'e>(ex: impl PgExecutor<'e>, id: &str, event: &str) -> Result<bool, sqlx::Error> {
    sqlx::query("INSERT INTO webhook_deliveries (id, event) VALUES ($1,$2) ON CONFLICT (id) DO NOTHING")
        .bind(id)
        .bind(event)
        .execute(ex)
        .await
        .map(|r| r.rows_affected() == 1)
}

pub async fn mark_processed<'e>(ex: impl PgExecutor<'e>, id: &str, error: Option<&str>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE webhook_deliveries SET processed_at = now(), error = $2 WHERE id = $1")
        .bind(id)
        .bind(error)
        .execute(ex)
        .await
        .map(|_| ())
}

/// Clears a terminal failure so GitHub's "Redeliver" can be processed again. `true` means this row was
/// failed and is now ready; the conditional update makes concurrent redeliveries safe: only one wins.
/// Successful and still-queued deliveries have no error and are left untouched.
pub async fn retry_failed_delivery<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query("UPDATE webhook_deliveries SET processed_at = NULL, error = NULL WHERE id = $1 AND error IS NOT NULL")
        .bind(id)
        .execute(ex)
        .await
        .map(|r| r.rows_affected() == 1)
}

/// Retention (#18): deletes up to `limit` deliveries received before `before` that were processed without
/// an error. Failed and still-queued deliveries stay, so GitHub's "Redeliver" keeps working for them.
pub async fn prune_delivered<'e>(ex: impl PgExecutor<'e>, before: DateTime<Utc>, limit: i64) -> Result<u64, sqlx::Error> {
    sqlx::query(
        "DELETE FROM webhook_deliveries WHERE id IN (
             SELECT id FROM webhook_deliveries
             WHERE processed_at IS NOT NULL AND error IS NULL AND received_at < $1
             ORDER BY received_at LIMIT $2
         )",
    )
    .bind(before)
    .bind(limit)
    .execute(ex)
    .await
    .map(|r| r.rows_affected())
}

pub async fn get_cursor<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<Option<IndexerCursor>, sqlx::Error> {
    sqlx::query_as("SELECT id, cursor, ledger, updated_at FROM indexer_cursors WHERE id = $1").bind(id).fetch_optional(ex).await
}

pub async fn save_cursor<'e>(ex: impl PgExecutor<'e>, id: &str, cursor: &str, ledger: i32) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO indexer_cursors (id, cursor, ledger) VALUES ($1,$2,$3)
         ON CONFLICT (id) DO UPDATE SET cursor = EXCLUDED.cursor, ledger = EXCLUDED.ledger, updated_at = now()",
    )
    .bind(id)
    .bind(cursor)
    .bind(ledger)
    .execute(ex)
    .await
    .map(|_| ())
}

pub async fn delete_cursor<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM indexer_cursors WHERE id = $1").bind(id).execute(ex).await.map(|_| ())
}

pub mod subscriptions {
    use super::*;

    #[derive(sqlx::FromRow, Clone, Debug)]
    pub struct WebhookSubscription {
        pub id: String,
        pub url: String,
        pub secret: String,
        pub events: Vec<String>,
        pub enabled: bool,
        pub created_by: Option<i64>,
        pub created_at: DateTime<Utc>,
    }

    pub async fn create<'e>(
        ex: impl PgExecutor<'e>,
        id: &str,
        url: &str,
        secret: &str,
        events: &[&str],
        created_by: i64,
    ) -> Result<WebhookSubscription, sqlx::Error> {
        sqlx::query_as(
            "INSERT INTO webhook_subscriptions (id, url, secret, events, created_by)
             VALUES ($1, $2, $3, $4::TEXT[], $5)
             RETURNING id, url, secret, events, enabled, created_by, created_at",
        )
        .bind(id)
        .bind(url)
        .bind(secret)
        .bind(events)
        .bind(created_by)
        .fetch_one(ex)
        .await
    }

    pub async fn get<'e>(ex: impl PgExecutor<'e>, id: &str) -> Result<Option<WebhookSubscription>, sqlx::Error> {
        sqlx::query_as("SELECT id, url, secret, events, enabled, created_by, created_at FROM webhook_subscriptions WHERE id = $1")
            .bind(id)
            .fetch_optional(ex)
            .await
    }

    pub async fn list_by_user<'e>(ex: impl PgExecutor<'e>, user_id: i64) -> Result<Vec<WebhookSubscription>, sqlx::Error> {
        sqlx::query_as(
            "SELECT id, url, secret, events, enabled, created_by, created_at FROM webhook_subscriptions
             WHERE created_by = $1 ORDER BY created_at DESC",
        )
        .bind(user_id)
        .fetch_all(ex)
        .await
    }

    pub async fn delete<'e>(ex: impl PgExecutor<'e>, id: &str, user_id: i64) -> Result<bool, sqlx::Error> {
        sqlx::query("DELETE FROM webhook_subscriptions WHERE id = $1 AND created_by = $2")
            .bind(id)
            .bind(user_id)
            .execute(ex)
            .await
            .map(|r| r.rows_affected() == 1)
    }

    /// Removes every subscription `user_id` (a GitHub id) created (account deletion).
    pub async fn delete_for_user<'e>(ex: impl PgExecutor<'e>, user_id: i64) -> Result<u64, sqlx::Error> {
        sqlx::query("DELETE FROM webhook_subscriptions WHERE created_by = $1").bind(user_id).execute(ex).await.map(|r| r.rows_affected())
    }

    pub async fn list_all<'e>(ex: impl PgExecutor<'e>, enabled_only: bool) -> Result<Vec<WebhookSubscription>, sqlx::Error> {
        if enabled_only {
            sqlx::query_as(
                "SELECT id, url, secret, events, enabled, created_by, created_at FROM webhook_subscriptions
                 WHERE enabled = true ORDER BY created_at DESC",
            )
            .fetch_all(ex)
            .await
        } else {
            sqlx::query_as(
                "SELECT id, url, secret, events, enabled, created_by, created_at FROM webhook_subscriptions
                 ORDER BY created_at DESC",
            )
            .fetch_all(ex)
            .await
        }
    }

    pub async fn update_events<'e>(ex: impl PgExecutor<'e>, id: &str, events: &[&str], user_id: i64) -> Result<bool, sqlx::Error> {
        sqlx::query("UPDATE webhook_subscriptions SET events = $1::TEXT[] WHERE id = $2 AND created_by = $3")
            .bind(events)
            .bind(id)
            .bind(user_id)
            .execute(ex)
            .await
            .map(|r| r.rows_affected() == 1)
    }

    pub async fn toggle_enabled<'e>(ex: impl PgExecutor<'e>, id: &str, user_id: i64, enabled: bool) -> Result<bool, sqlx::Error> {
        sqlx::query("UPDATE webhook_subscriptions SET enabled = $1 WHERE id = $2 AND created_by = $3")
            .bind(enabled)
            .bind(id)
            .bind(user_id)
            .execute(ex)
            .await
            .map(|r| r.rows_affected() == 1)
    }
}
