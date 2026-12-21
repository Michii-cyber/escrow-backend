mod common;

use async_trait::async_trait;
use chrono::{Duration, Utc};
use common::*;
use escrow_chain::{ChainBounty, ChainError, ChainReader, ContractConfig};
use escrow_core::BountyStatus;
use escrow_db::{MIGRATOR, audit, bounties, disputes, jobs, payouts, prs, webhooks};
use escrow_engine::{
    indexer::CURSOR_ID,
    jobs as kinds,
    ops::{Alert, AlertInputs, AlertSender, collect_alerts, health_report},
    ports::{ReviewFailure, ReviewRunner},
    sync::{
        CardOutcome, GithubCommenter, GithubNotifier, IssueCommenter, announce_payout, dispute_comment_body, post_dispute_comment,
        refresh_bounty_card, send_refund_reminders, sync_installations,
    },
    worker::{WorkerDeps, drain_batches, handle_job, run_alerts_tick, run_queue, run_queue_with_lease, run_retention},
};
use escrow_github::{GithubError, InstallationInfo, RepoInfo};
use escrow_payouts::Notifier;
use escrow_testkit::seed;
use serde_json::json;
use sqlx::PgPool;
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

async fn world(pool: PgPool) -> World {
    let w = World::new(pool);
    seed::repo(&w.db).await;
    w.gh.set_issue(seed::REPO, 3, "Retry failed HTTP requests", "## Acceptance criteria\n- Retries up to 3 times\n- Adds a test");
    w
}

async fn open_bounty(w: &World, id: i64, issue: i32) {
    let mut b = seed::B::new(id, issue);
    b.deadline = chrono::DateTime::from_timestamp(Utc::now().timestamp() + 14 * 86_400, 0).unwrap();
    seed::bounty(&w.db, &b).await;
    sqlx::query("UPDATE bounties SET token = $2 WHERE id = $1").bind(id).bind(TOKEN_XLM).execute(&w.db.pool).await.unwrap();
}

// ---------------- the bounty card ----------------

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_card_is_posted_once_then_edited_in_place_and_the_label_is_set(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    assert_eq!(refresh_bounty_card(&w.sync(), 4).await.unwrap(), CardOutcome::Posted);
    let card = w.gh.comments()[0].clone();
    assert_eq!(card.issue, 3);
    assert!(
        card.body.contains("### SkillEscrow bounty: 5.00 XLM · 🟢 Open")
            && card.body.contains("- Retries up to 3 times")
            && card.body.contains("`Closes #3`"),
        "{}",
        card.body
    );
    assert_eq!(w.gh.with(|s| s.labels.clone()), [(seed::REPO.to_string(), 3, "bounty: 5 XLM".to_string())]);
    let b = bounties::get(&pool, 4).await.unwrap().unwrap();
    assert_eq!((b.issue_title.as_str(), b.criteria.len(), b.card_comment_id), ("Retry failed HTTP requests", 2, Some(card.id)));

    // #413: a second refresh with nothing changed renders the same body and makes no GitHub call
    let calls_before = w.gh.calls().len();
    assert_eq!(refresh_bounty_card(&w.sync(), 4).await.unwrap(), CardOutcome::Unchanged);
    assert_eq!(w.gh.with(|s| s.edits.len()), 0, "identical body is not re-sent");
    assert_eq!(w.gh.calls().len() - calls_before, 1, "only the issue read: {:?}", w.gh.calls());

    // a real change edits the card in place
    bounties::apply_released(&pool, 4, "e9", "txhash", "GWIN", None).await.unwrap();
    assert_eq!(refresh_bounty_card(&w.sync(), 4).await.unwrap(), CardOutcome::Updated);
    assert_eq!(w.gh.comments().len(), 1, "still one card");
    assert_eq!(w.gh.with(|s| s.edits.len()), 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_card_reflects_the_new_status_and_drops_the_label_when_the_bounty_closes(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    refresh_bounty_card(&w.sync(), 4).await.unwrap();
    assert_eq!(w.gh.with(|s| s.labels.clone()), [(seed::REPO.to_string(), 3, "bounty: 5 XLM".to_string())]);

    bounties::apply_released(&pool, 4, "e9", "txhash", "GWIN", None).await.unwrap();
    refresh_bounty_card(&w.sync(), 4).await.unwrap();
    let edited = w.gh.with(|s| s.edits.last().cloned()).unwrap().1;
    assert!(edited.contains("✅ Paid") && !edited.contains("How to claim"));
    assert!(w.gh.with(|s| s.labels.is_empty()), "bounty label is dropped once released");
    assert!(w.gh.calls().contains(&"remove_bounty_label".to_string()));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_card_reflects_the_new_status_and_drops_the_label_when_the_bounty_is_refunded(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    refresh_bounty_card(&w.sync(), 4).await.unwrap();
    assert_eq!(w.gh.with(|s| s.labels.clone()), [(seed::REPO.to_string(), 3, "bounty: 5 XLM".to_string())]);

    bounties::apply_refunded(&pool, 4, "e10", "refund_tx").await.unwrap();
    refresh_bounty_card(&w.sync(), 4).await.unwrap();
    let edited = w.gh.with(|s| s.edits.last().cloned()).unwrap().1;
    assert!(edited.contains("↩️ Refunded") && !edited.contains("How to claim"));
    assert!(w.gh.with(|s| s.labels.is_empty()), "bounty label is dropped once refunded");
    assert!(w.gh.calls().contains(&"remove_bounty_label".to_string()));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn concurrent_refreshes_post_exactly_one_card(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    w.gh.with(|s| s.delay_ms = 30); // the GitHub round-trip that used to let two refreshes both see "no card yet"
    let mut tasks = vec![];
    for _ in 0..6 {
        let d = w.sync();
        tasks.push(tokio::spawn(async move { refresh_bounty_card(&d, 4).await.unwrap() }));
    }
    let mut posted = 0;
    for t in tasks {
        posted += usize::from(t.await.unwrap() == CardOutcome::Posted);
    }
    assert_eq!(posted, 1);
    assert_eq!(w.gh.comments().len(), 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn if_the_issue_cannot_be_read_the_card_renders_from_stored_data(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    bounties::set_issue_data(&pool, 4, "Stored title", &["stored criterion".into()]).await.unwrap();
    w.gh.with(|s| s.issues.clear());
    assert_eq!(refresh_bounty_card(&w.sync(), 4).await.unwrap(), CardOutcome::Posted);
    assert!(w.gh.comments()[0].body.contains("stored criterion"));
    assert_eq!(refresh_bounty_card(&w.sync(), 999).await.unwrap(), CardOutcome::Skipped);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn hostile_criteria_text_cannot_inject_markup_into_the_card(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    w.gh.set_issue(seed::REPO, 3, "t", "## Acceptance criteria\n- [click me](http://evil.example) @everyone <img src=x>");
    refresh_bounty_card(&w.sync(), 4).await.unwrap();
    let body = &w.gh.comments()[0].body;
    assert!(
        !body.contains("[click me](") && body.contains("\\[click me\\]\\(") && body.contains("\\<img") && body.contains("\\@everyone"),
        "{body}"
    );
}

// ---------------- the "Paid" announcement ----------------

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_paid_comment_names_the_contributor_and_links_the_transaction_once(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    prs::upsert(
        &pool,
        &prs::PrUpsert { id: 100, number: 7, author_github_id: 900, author_login: "dev", head_sha: "a", state: "merged", merged_at: None },
    )
    .await
    .unwrap();
    prs::link(&pool, 100, 4).await.unwrap();
    payouts::create_pending(&pool, 4, 7, 900).await.unwrap();

    assert!(!announce_payout(&w.sync(), 4).await.unwrap(), "nothing to announce while the bounty is open");
    bounties::apply_released(&pool, 4, "e9", &"ab".repeat(32), "GWIN", Some(900)).await.unwrap();
    assert!(announce_payout(&w.sync(), 4).await.unwrap());
    let c = &w.gh.comments()[0];
    assert_eq!(c.issue, 7, "on the merged PR");
    assert!(c.body.starts_with("**Paid 4.85 XLM to @dev.**") && c.body.contains("](https://explorer.example/tx/abababab"), "{}", c.body);
    assert!(!announce_payout(&w.sync(), 4).await.unwrap(), "a replayed event never comments twice");
    assert_eq!(w.gh.comments().len(), 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn dispute_comment_jobs_post_the_outcome_and_the_arbiter_note_once(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    kinds::enqueue_dispute_comment(&pool, 4, "disputed", None, "event-111").await.unwrap();
    kinds::enqueue_dispute_comment(&pool, 4, "resolved", None, "event-120").await.unwrap();
    kinds::enqueue_dispute_comment(&pool, 4, "rejected", Some("no merit"), "dispute:xyz").await.unwrap();
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 2, std::time::Duration::from_millis(10)));
    until(|| async { status_of(&pool, "dispute.comment").await == ["done", "done", "done"] }).await;
    stop.cancel();
    q.await.unwrap();

    let comments = w.gh.comments();
    assert_eq!(comments.len(), 3);
    assert!(comments.iter().all(|c| c.issue == 3));
    let bodies: Vec<&str> = comments.iter().map(|c| c.body.as_str()).collect();
    assert_eq!(bodies[0], dispute_comment_body("disputed", None));
    assert_eq!(bodies[1], dispute_comment_body("resolved", None));
    assert!(bodies[2].contains("no merit"), "{}", bodies[2]);

    // A replay of the same event/decision is a no-op: the audit marker was written after GitHub accepted it.
    assert!(!post_dispute_comment(&w.sync(), 4, bodies[0], "event-111").await.unwrap());
    assert_eq!(w.gh.comments().len(), 3);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn without_a_payout_row_the_announcement_goes_on_the_issue_with_a_short_address(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    bounties::apply_released(&pool, 4, "e9", "tx", "GABCDEFGHIJKLMNOPQRSTUVWXYZ234567ABCDEFGHIJKLMNOPQRSTUVW", None).await.unwrap();
    announce_payout(&w.sync(), 4).await.unwrap();
    let c = &w.gh.comments()[0];
    assert_eq!(c.issue, 3);
    assert!(c.body.contains("`GABCDE…TUVW`"), "{}", c.body);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_notifier_comments_on_the_pr_or_falls_back_to_the_issue(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    let n = GithubNotifier { db: w.db.clone(), gh: w.gh.clone() };
    n.notify(4, 7, "on the PR").await.unwrap();
    n.notify(4, 0, "on the issue").await.unwrap();
    n.notify(999, 7, "unknown bounty: nothing happens").await.unwrap();
    assert_eq!(w.gh.comments().iter().map(|c| (c.issue, c.body.as_str())).collect::<Vec<_>>(), [(7, "on the PR"), (3, "on the issue")]);
}

// ---------------- refund reminders ----------------

#[sqlx::test(migrator = "MIGRATOR")]
async fn refund_reminders_go_out_once_each_at_the_right_time(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    let commenter = GithubCommenter { db: w.db.clone(), gh: w.gh.clone() };
    let grace = Duration::hours(72);
    let deadline = bounties::get(&pool, 4).await.unwrap().unwrap().deadline;
    let send = |at| send_refund_reminders(&w.db, &commenter, grace, "https://app.example", at);

    assert!(send(Utc::now()).await.unwrap().is_empty(), "weeks before the window: silent");
    let soon = deadline + grace - Duration::hours(47);
    assert_eq!(send(soon).await.unwrap().sent, ["soon:4"]);
    assert!(send(soon + Duration::minutes(5)).await.unwrap().is_empty(), "not twice");
    let open = deadline + grace + Duration::minutes(1);
    assert_eq!(send(open).await.unwrap().sent, ["open:4"]);
    assert!(send(open + Duration::hours(5)).await.unwrap().is_empty());
    let b = w.gh.bodies();
    assert!(b[0].contains("opens in under 48 hours") && b[1].contains("is now open"));
    // closed bounties get none
    bounties::apply_refunded(&pool, 4, "e", "t").await.unwrap();
    assert!(send(open + Duration::days(9)).await.unwrap().is_empty());
}

/// #103: when the maintainer's GitHub login is known, the reminder is prefixed with an
/// @mention so GitHub notifies them even if they are not watching the issue.
#[sqlx::test(migrator = "MIGRATOR")]
async fn refund_reminder_mentions_the_maintainer_when_login_is_known(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    // The seed defaults `maintainer_github_id = Some(500)`; this ensures the login can resolve.
    escrow_testkit::seed::user(&w.db, 500, "octocat", None).await;
    let commenter = GithubCommenter { db: w.db.clone(), gh: w.gh.clone() };
    let deadline = bounties::get(&pool, 4).await.unwrap().unwrap().deadline;
    let at = deadline + Duration::hours(72) + Duration::minutes(1); // "open" kind
    let sent = send_refund_reminders(&w.db, &commenter, Duration::hours(72), "https://app.example", at).await.unwrap();
    assert_eq!(sent.sent, ["open:4"]);
    let body = &w.gh.bodies()[0];
    assert!(body.starts_with("@octocat "), "body must start with the mention: {body}");
    assert!(body.contains("is now open"));
}

/// #103: when the maintainer login cannot be resolved (never-linked wallet, deleted account)
/// the reminder text is unchanged - no stray leading "@" or empty mention.
#[sqlx::test(migrator = "MIGRATOR")]
async fn refund_reminder_has_no_mention_when_maintainer_login_is_unknown(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    // No `users` row for github_id 500 - the join returns None and the mention stays empty.
    let commenter = GithubCommenter { db: w.db.clone(), gh: w.gh.clone() };
    let deadline = bounties::get(&pool, 4).await.unwrap().unwrap().deadline;
    let at = deadline + Duration::hours(72) + Duration::minutes(1);
    let sent = send_refund_reminders(&w.db, &commenter, Duration::hours(72), "https://app.example", at).await.unwrap();
    assert_eq!(sent.sent, ["open:4"]);
    let body = &w.gh.bodies()[0];
    assert!(body.starts_with("The refund window"), "no @mention prefix when unknown: {body}");
    assert!(!body.contains('@'), "no stray @ anywhere: {body}");
}

struct FlakyCommenter(Mutex<u32>);
#[async_trait]
impl IssueCommenter for FlakyCommenter {
    async fn comment(&self, _b: i64, _body: &str) -> Result<(), escrow_engine::EngineError> {
        let mut n = self.0.lock().unwrap();
        *n += 1;
        if *n == 1 { Err(GithubError::Status { status: 502, what: "x".into() }.into()) } else { Ok(()) }
    }
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_reminder_whose_comment_failed_is_retried_not_forgotten(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    let deadline = bounties::get(&pool, 4).await.unwrap().unwrap().deadline;
    let c = FlakyCommenter(Mutex::new(0));
    let at = deadline + Duration::hours(72) + Duration::minutes(1);
    let first = send_refund_reminders(&w.db, &c, Duration::hours(72), "w", at).await.unwrap();
    assert!(first.sent.is_empty());
    assert_eq!(first.failed, ["open:4"], "a failed comment is reported, not raised");
    assert!(!audit::exists(&pool, "reminder.refund_open", "bounty:4").await.unwrap(), "only marked sent after the comment succeeded");
    assert_eq!(send_refund_reminders(&w.db, &c, Duration::hours(72), "w", at).await.unwrap().sent, ["open:4"]);
}

/// Fails for one bounty, as when its repository's installation was revoked.
struct FailsFor(i64);
#[async_trait]
impl IssueCommenter for FailsFor {
    async fn comment(&self, bounty_id: i64, _body: &str) -> Result<(), escrow_engine::EngineError> {
        if bounty_id == self.0 { Err(GithubError::Status { status: 404, what: "installation revoked".into() }.into()) } else { Ok(()) }
    }
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn one_failing_reminder_does_not_stop_the_other_bounties(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    open_bounty(&w, 5, 6).await;
    let deadline = bounties::get(&pool, 4).await.unwrap().unwrap().deadline;
    let at = deadline + Duration::hours(72) + Duration::minutes(1);

    let report = send_refund_reminders(&w.db, &FailsFor(4), Duration::hours(72), "w", at).await.unwrap();
    assert_eq!(report.sent, ["open:5"]);
    assert_eq!(report.failed, ["open:4"]);
    assert!(audit::exists(&pool, "reminder.refund_open", "bounty:5").await.unwrap());
    assert!(!audit::exists(&pool, "reminder.refund_open", "bounty:4").await.unwrap());
}

// ---------------- installations backfill ----------------

#[sqlx::test(migrator = "MIGRATOR")]
async fn backfill_reconciles_installations_and_skips_suspended_ones(pool: PgPool) {
    let w = World::new(pool.clone());
    w.gh.with(|s| {
        s.installations = vec![
            InstallationInfo {
                id: 1,
                account: escrow_github::api::AccountInfo { login: "acme".into(), kind: "Organization".into() },
                suspended_at: None,
            },
            InstallationInfo {
                id: 2,
                account: escrow_github::api::AccountInfo { login: "paused".into(), kind: "User".into() },
                suspended_at: Some(Utc::now()),
            },
        ];
        s.repos = vec![RepoInfo { id: 10, full_name: "acme/widgets".into(), private: false }];
    });
    let (installs, repos) = sync_installations(&w.db, w.gh.as_ref()).await.unwrap();
    assert_eq!((installs, repos), (2, 1), "the suspended installation's repositories are not listed");
    assert!(escrow_db::github::get_installation(&pool, 2).await.unwrap().unwrap().suspended_at.is_some());
}

// ---------------- health and alerts ----------------

struct Down;
#[async_trait]
impl ChainReader for Down {
    async fn get_bounty(&self, _id: u64) -> Result<ChainBounty, ChainError> {
        Err(ChainError::Http("down".into()))
    }
    async fn get_config(&self) -> Result<ContractConfig, ChainError> {
        Err(ChainError::Http("down".into()))
    }
    async fn latest_ledger(&self) -> Result<u32, ChainError> {
        Err(ChainError::Http("down".into()))
    }
    async fn get_totals(&self, _token: &str) -> Result<escrow_chain::TokenTotals, ChainError> {
        Err(ChainError::Http("down".into()))
    }
    async fn get_token(&self, _token: &str) -> Result<Option<escrow_chain::TokenInfo>, ChainError> {
        Err(ChainError::Http("down".into()))
    }
    async fn get_oldest_ledger(&self) -> Result<u32, ChainError> {
        Err(ChainError::Http("down".into()))
    }
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn health_is_ok_when_dependencies_answer_and_the_indexer_keeps_up(pool: PgPool) {
    let w = World::new(pool.clone());
    webhooks::save_cursor(&pool, CURSOR_ID, "c", 9_990).await.unwrap();
    let h = health_report(&w.db, w.chain.as_ref(), true).await;
    assert!(h.ok && h.db && h.rpc);
    assert_eq!(h.indexer_lag_ledgers, Some(10));

    webhooks::save_cursor(&pool, CURSOR_ID, "c", 9_000).await.unwrap();
    let lagging = health_report(&w.db, w.chain.as_ref(), true).await;
    assert!(!lagging.ok, "1000 ledgers behind is not healthy when running the indexer");
    assert_eq!(lagging.indexer_lag_ledgers, Some(1000));

    let api_only = health_report(&w.db, w.chain.as_ref(), false).await;
    assert!(api_only.ok && api_only.db && api_only.rpc, "API-only instances stay healthy when indexer lags");
    assert_eq!(api_only.indexer_lag_ledgers, Some(1000));

    let rpc_down = health_report(&w.db, &Down, false).await;
    assert!(!rpc_down.ok && !rpc_down.rpc && rpc_down.db);
    let json = serde_json::to_value(&rpc_down).unwrap();
    assert_eq!(json["indexerLagLedgers"], serde_json::Value::Null);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn every_alert_condition_is_reported_and_a_calm_system_is_silent(pool: PgPool) {
    let w = world(pool.clone()).await;
    let calm = AlertInputs {
        relayer_balance_xlm: Some(Ok(500.0)),
        min_relayer_xlm: 50.0,
        channel_balances: vec![],
        latest_ledger: Some(10_000),
        now: Utc::now(),
    };
    assert!(collect_alerts(&w.db, &calm).await.unwrap().is_empty());

    open_bounty(&w, 4, 3).await;
    sqlx::query("UPDATE bounties SET deadline = now() + interval '1 day'").execute(&pool).await.unwrap();
    let p = payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    payouts::mark_failed(&pool, &p.id, "boom", true).await.unwrap();
    webhooks::save_cursor(&pool, CURSOR_ID, "c", 9_000).await.unwrap();
    let d = disputes::create(&pool, 4, 500, "x").await.unwrap();
    sqlx::query("UPDATE disputes SET created_at = now() - interval '2 days' WHERE id = $1").bind(&d.id).execute(&pool).await.unwrap();
    jobs::enqueue(&pool, "webhook", &json!({}), Utc::now(), 1, None).await.unwrap();
    let j = jobs::claim(&pool, &["webhook"], 60).await.unwrap().unwrap();
    jobs::fail(&pool, j.id, "x", 1).await.unwrap();

    let all = collect_alerts(
        &w.db,
        &AlertInputs {
            relayer_balance_xlm: Some(Ok(3.0)),
            min_relayer_xlm: 50.0,
            channel_balances: vec![],
            latest_ledger: Some(10_000),
            now: Utc::now(),
        },
    )
    .await
    .unwrap();
    let text = all.iter().map(|a| a.text.as_str()).collect::<Vec<_>>().join("\n");
    for needle in [
        "Relayer balance low: 3.00 XLM",
        "1 payout(s) FAILED",
        "Indexer is 1000 ledgers behind",
        "1 dispute(s) older than 36 h",
        "Bounty 4 has a merged PR (FAILED)",
        "1 background job(s) gave up",
    ] {
        assert!(text.contains(needle), "missing `{needle}` in:\n{text}");
    }
}

/// #108: a failing balance read fires its own alert, so the operator pages when the signer
/// can't speak to the network (account missing, RPC error) just as if the balance were low.
#[sqlx::test(migrator = "MIGRATOR")]
async fn a_failing_balance_read_produces_its_own_alert(pool: PgPool) {
    let w = world(pool.clone()).await;

    // A reading that succeeded does not surface a read-failed alert, even though the balance is low.
    let ok = collect_alerts(
        &w.db,
        &AlertInputs {
            relayer_balance_xlm: Some(Ok(1.0)),
            min_relayer_xlm: 50.0,
            channel_balances: vec![],
            latest_ledger: Some(10_000),
            now: Utc::now(),
        },
    )
    .await
    .unwrap();
    assert!(ok.iter().any(|a| a.key == "relayer_balance"), "low-balance alert still fires when the read succeeded");
    assert!(ok.iter().all(|a| a.key != "relayer_balance_read_failed"));

    // Simulate the failing signer fake: the real worker builds this from
    // `ReleaseSigner::balance_xlm().await.map_err(|e| e.to_string())`.
    let signer_error = ChainError::Simulation("account not found".to_string()).to_string();
    let alerts = collect_alerts(
        &w.db,
        &AlertInputs {
            relayer_balance_xlm: Some(Err(signer_error.clone())),
            min_relayer_xlm: 50.0,
            channel_balances: vec![],
            latest_ledger: Some(10_000),
            now: Utc::now(),
        },
    )
    .await
    .unwrap();
    let read_fail = alerts.iter().find(|a| a.key == "relayer_balance_read_failed").expect("read-failed alert present");
    assert!(read_fail.text.contains("account not found"));
    // The two alerts are keyed separately so the sender's per-key cooldown does not swallow one when
    // the operator has already acknowledged the other.
    assert!(alerts.iter().all(|a| a.key != "relayer_balance"), "a failed read does not also fire low-balance");

    // The AlertSender keys on `key`, so a second poll inside the cooldown is silent (not a storm).
    let s = AlertSender::new(None, std::time::Duration::from_secs(60));
    let t0 = Instant::now();
    assert_eq!(s.send(&alerts, t0).await.len(), alerts.len());
    assert!(s.send(&alerts, t0 + std::time::Duration::from_secs(10)).await.is_empty());
}

#[tokio::test]
async fn an_alert_is_sent_once_per_cooldown() {
    let s = AlertSender::new(None, std::time::Duration::from_secs(3600));
    let t0 = Instant::now();
    let msgs = vec![Alert::new("relayer", "relayer low"), Alert::new("payouts", "payout failed")];
    assert_eq!(s.send(&msgs, t0).await.len(), 2);
    assert!(s.send(&msgs, t0 + std::time::Duration::from_secs(60)).await.is_empty(), "no spam");
    assert_eq!(s.send(&[Alert::new("new", "new problem")], t0 + std::time::Duration::from_secs(61)).await, ["new problem"]);
    assert_eq!(s.send(&msgs, t0 + std::time::Duration::from_secs(3601)).await.len(), 2, "reminded after the cooldown");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_growing_indexer_lag_is_sent_once_per_cooldown(pool: PgPool) {
    let w = world(pool.clone()).await;
    webhooks::save_cursor(&pool, CURSOR_ID, "c", 9_000).await.unwrap();
    let s = AlertSender::new(None, std::time::Duration::from_secs(3600));
    let t0 = Instant::now();
    let mut delivered = vec![];
    for (mins, tip) in [(0u64, 9_075u32), (1, 9_090), (10, 9_200), (59, 9_900), (60, 9_960)] {
        let inputs = AlertInputs {
            relayer_balance_xlm: None,
            min_relayer_xlm: 50.0,
            channel_balances: vec![],
            latest_ledger: Some(tip),
            now: Utc::now(),
        };
        let alerts = collect_alerts(&w.db, &inputs).await.unwrap();
        delivered.extend(s.send(&alerts, t0 + std::time::Duration::from_secs(mins * 60)).await);
    }
    assert_eq!(delivered, ["Indexer is 75 ledgers behind", "Indexer is 960 ledgers behind"]);
}

// ---------------- the worker ----------------

struct Runner {
    calls: Mutex<Vec<(i64, bool)>>,
    result: Mutex<Option<ReviewFailure>>,
}
#[async_trait]
impl ReviewRunner for Runner {
    async fn run(&self, pr_id: i64, force: bool) -> Result<String, ReviewFailure> {
        self.calls.lock().unwrap().push((pr_id, force));
        self.result.lock().unwrap().take().map_or(Ok("reviewed".into()), Err)
    }
}

fn worker(w: &World, reviews: Option<Arc<dyn ReviewRunner>>) -> Arc<WorkerDeps> {
    Arc::new(WorkerDeps {
        db: w.db.clone(),
        dispatch: w.dispatch(None),
        sync: w.sync(),
        reviews,
        chain: w.chain.clone(),
        relayer: None,
        alerts: Arc::new(AlertSender::new(None, std::time::Duration::from_secs(60))),
        github_configured: true,
        min_relayer_xlm: 50.0,
        grace: Duration::hours(72),
    })
}

async fn until<F: std::future::Future<Output = bool>>(mut f: impl FnMut() -> F) {
    for _ in 0..200 {
        if f().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("condition not reached in time");
}

async fn status_of(pool: &PgPool, kind: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT status FROM jobs WHERE kind = $1 ORDER BY id").bind(kind).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn without_the_github_app_jobs_stay_queued_instead_of_retrying(pool: PgPool) {
    let w = world(pool.clone()).await;
    kinds::enqueue_card_refresh(&pool, 4).await.unwrap();
    kinds::enqueue_payout_announcement(&pool, 4).await.unwrap();
    let mut deps = worker(&w, None);
    Arc::get_mut(&mut deps).unwrap().github_configured = false;
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(deps, stop.clone(), 2, std::time::Duration::from_millis(10)));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    stop.cancel();
    q.await.unwrap();
    let rows: Vec<(String, i32)> = sqlx::query_as("SELECT status, attempts FROM jobs ORDER BY id").fetch_all(&pool).await.unwrap();
    assert_eq!(rows, [("queued".to_string(), 0), ("queued".to_string(), 0)], "never claimed, so never retried to death");
    assert_eq!(kinds::count_waiting_for_github(&pool).await.unwrap(), 2);
}

fn issue_comment_payload(body: &str) -> serde_json::Value {
    json!({ "action": "created", "installation": { "id": 1 }, "repository": { "id": seed::REPO_ID, "full_name": seed::REPO },
        "issue": { "number": 3, "state": "open" }, "comment": { "id": 1, "body": body, "user": { "id": 500, "login": "alice", "type": "User" } } })
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_queued_webhook_is_processed_end_to_end_and_the_delivery_is_marked(pool: PgPool) {
    let w = world(pool.clone()).await;
    webhooks::insert_delivery(&pool, "delivery-1", "issue_comment").await.unwrap();
    kinds::enqueue_webhook(&pool, "delivery-1", "issue_comment", &issue_comment_payload("/bounty help")).await.unwrap();
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 2, std::time::Duration::from_millis(10)));
    until(|| async { status_of(&pool, "webhook").await == ["done"] }).await;
    stop.cancel();
    q.await.unwrap();
    assert!(w.gh.bodies()[0].contains("SkillEscrow commands"));
    let processed: Option<chrono::DateTime<Utc>> =
        sqlx::query_scalar("SELECT processed_at FROM webhook_deliveries WHERE id = 'delivery-1'").fetch_one(&pool).await.unwrap();
    assert!(processed.is_some());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_transient_failure_is_retried_later_and_then_succeeds(pool: PgPool) {
    let w = world(pool.clone()).await;
    w.gh.allow("alice", "write");
    webhooks::insert_delivery(&pool, "d2", "issue_comment").await.unwrap();
    kinds::enqueue_webhook(&pool, "d2", "issue_comment", &issue_comment_payload("/bounty help")).await.unwrap();
    w.gh.with(|s| s.fail_next = Some(GithubError::Status { status: 503, what: "x".into() }));
    let job = jobs::claim(&pool, &[kinds::WEBHOOK], 60).await.unwrap().unwrap();
    let wd = worker(&w, None);
    let err = handle_job(&wd, &job).await.unwrap_err();
    assert!(err.is_transient());
    jobs::fail(&pool, job.id, &err.to_string(), 0).await.unwrap();
    assert_eq!(status_of(&pool, "webhook").await, ["queued"]);
    let again = jobs::claim(&pool, &[kinds::WEBHOOK], 60).await.unwrap().unwrap();
    assert_eq!(again.attempts, 2);
    assert!(handle_job(&wd, &again).await.is_ok());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_job_that_can_never_succeed_is_parked_dead_with_its_reason_and_the_delivery_records_it(pool: PgPool) {
    let w = world(pool.clone()).await;
    webhooks::insert_delivery(&pool, "d3", "pull_request").await.unwrap();
    kinds::enqueue_webhook(&pool, "d3", "pull_request", &json!({ "action": "closed" })).await.unwrap();
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 1, std::time::Duration::from_millis(10)));
    until(|| async { status_of(&pool, "webhook").await == ["dead"] }).await;
    stop.cancel();
    q.await.unwrap();
    let (err, attempts): (Option<String>, i32) =
        sqlx::query_as("SELECT last_error, attempts FROM jobs WHERE kind = 'webhook'").fetch_one(&pool).await.unwrap();
    assert!(err.unwrap().contains("bad webhook payload"));
    assert_eq!(attempts, 1, "no pointless retries");
    let delivery_err: Option<String> =
        sqlx::query_scalar("SELECT error FROM webhook_deliveries WHERE id = 'd3'").fetch_one(&pool).await.unwrap();
    assert!(delivery_err.is_some());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn webhook_job_with_missing_id_or_event_is_buried_dead(pool: PgPool) {
    let w = world(pool.clone()).await;
    jobs::enqueue(&pool, kinds::WEBHOOK, &json!({ "event": "ping" }), Utc::now(), 3, None).await.unwrap();
    jobs::enqueue(&pool, kinds::WEBHOOK, &json!({ "id": "d-no-event", "event": 123 }), Utc::now(), 3, None).await.unwrap();
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 1, std::time::Duration::from_millis(10)));
    until(|| async { status_of(&pool, "webhook").await == ["dead", "dead"] }).await;
    stop.cancel();
    q.await.unwrap();
    let errors: Vec<(Option<String>, i32)> =
        sqlx::query_as("SELECT last_error, attempts FROM jobs WHERE kind = 'webhook' ORDER BY id").fetch_all(&pool).await.unwrap();
    assert_eq!(errors.len(), 2);
    assert!(errors[0].0.as_deref().unwrap_or_default().contains("`id`"));
    assert!(errors[1].0.as_deref().unwrap_or_default().contains("`event`"));
    assert!(errors.iter().all(|(_, attempts)| *attempts == 1));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn exhausted_expired_lease_is_reaped_on_alerts_tick(pool: PgPool) {
    let w = world(pool.clone()).await;
    jobs::enqueue(&pool, kinds::WEBHOOK, &json!({ "id": "d-exp", "event": "ping" }), Utc::now(), 1, None).await.unwrap();
    // Claim with an already-expired lease and no attempts left (attempts == 1 == max_attempts).
    let job = jobs::claim(&pool, &[kinds::WEBHOOK], -10).await.unwrap().unwrap();
    assert_eq!(job.attempts, 1);
    assert_eq!(jobs::count_dead(&pool).await.unwrap(), 0);

    run_alerts_tick(&worker(&w, None)).await;
    assert_eq!(jobs::count_dead(&pool).await.unwrap(), 1);
    assert_eq!(status_of(&pool, kinds::WEBHOOK).await, ["dead"]);
    let last_error: Option<String> =
        sqlx::query_scalar("SELECT last_error FROM jobs WHERE kind = $1").bind(kinds::WEBHOOK).fetch_one(&pool).await.unwrap();
    assert_eq!(last_error.as_deref(), Some("lease expired"));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn many_jobs_across_several_workers_each_run_exactly_once(pool: PgPool) {
    let w = world(pool.clone()).await;
    for n in 0..25 {
        kinds::enqueue_webhook(&pool, &format!("d-{n}"), "ping", &json!({})).await.unwrap();
        webhooks::insert_delivery(&pool, &format!("d-{n}"), "ping").await.unwrap();
    }
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 6, std::time::Duration::from_millis(5)));
    until(|| async { jobs::count_pending(&pool).await.unwrap() == 0 }).await;
    stop.cancel();
    q.await.unwrap();
    let attempts: Vec<i32> = sqlx::query_scalar("SELECT attempts FROM jobs").fetch_all(&pool).await.unwrap();
    assert_eq!((attempts.len(), attempts.iter().all(|a| *a == 1)), (25, true));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn review_jobs_run_only_when_a_reviewer_is_configured(pool: PgPool) {
    let w = world(pool.clone()).await;
    kinds::enqueue_review(&pool, 100, std::time::Duration::ZERO, true).await.unwrap();
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 1, std::time::Duration::from_millis(10)));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    stop.cancel();
    q.await.unwrap();
    assert_eq!(status_of(&pool, "review").await, ["queued"], "left for a worker that has an API key");

    let runner = Arc::new(Runner { calls: Mutex::default(), result: Mutex::default() });
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, Some(runner.clone())), stop.clone(), 1, std::time::Duration::from_millis(10)));
    until(|| async { status_of(&pool, "review").await == ["done"] }).await;
    stop.cancel();
    q.await.unwrap();
    assert_eq!(*runner.calls.lock().unwrap(), [(100, true)]);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn reviews_are_debounced_so_a_burst_of_pushes_costs_one_job(pool: PgPool) {
    for _ in 0..5 {
        kinds::enqueue_review(&pool, 100, std::time::Duration::from_secs(300), false).await.unwrap();
    }
    assert_eq!(status_of(&pool, "review").await, ["queued"]);
    let (due,): (bool,) = sqlx::query_as("SELECT run_at > now() + interval '4 minutes' FROM jobs").fetch_one(&pool).await.unwrap();
    assert!(due, "waits for the quiet period");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_failing_review_is_retryable_only_when_the_failure_is_transient(pool: PgPool) {
    let w = world(pool.clone()).await;
    let runner =
        Arc::new(Runner { calls: Mutex::default(), result: Mutex::new(Some(ReviewFailure { message: "529".into(), transient: true })) });
    let wd = worker(&w, Some(runner.clone()));
    kinds::enqueue_review(&pool, 100, std::time::Duration::ZERO, false).await.unwrap();
    let job = jobs::claim(&pool, &[kinds::REVIEW], 60).await.unwrap().unwrap();
    assert!(handle_job(&wd, &job).await.unwrap_err().is_transient());
    *runner.result.lock().unwrap() = Some(ReviewFailure { message: "bad".into(), transient: false });
    assert!(!handle_job(&wd, &job).await.unwrap_err().is_transient());
    assert!(handle_job(&worker(&w, None), &job).await.is_err(), "no reviewer: an error, not a silent success");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn card_and_announce_jobs_validate_their_payload(pool: PgPool) {
    let w = world(pool.clone()).await;
    open_bounty(&w, 4, 3).await;
    kinds::enqueue_card_refresh(&pool, 4).await.unwrap();
    kinds::enqueue_card_refresh(&pool, 4).await.unwrap();
    assert_eq!(status_of(&pool, "card.refresh").await.len(), 1, "duplicates collapse while queued");
    let job = jobs::claim(&pool, &[kinds::CARD_REFRESH], 60).await.unwrap().unwrap();
    assert!(handle_job(&worker(&w, None), &job).await.unwrap().starts_with("card Posted"));

    let mut bad = job.clone();
    bad.payload = json!({});
    assert!(matches!(handle_job(&worker(&w, None), &bad).await, Err(escrow_engine::EngineError::Payload(_))));
    let mut unknown = job;
    unknown.kind = "mystery".into();
    assert!(handle_job(&worker(&w, None), &unknown).await.is_err());
    let _ = (BountyStatus::Open, prs::get(&pool, 1).await);
}

// ---------------- enqueue notifications ----------------

#[sqlx::test(migrator = "MIGRATOR")]
async fn enqueue_notifies_only_on_commit_and_not_when_deduplicated(pool: PgPool) {
    use std::time::Duration;
    let mut listener = jobs::listen(&pool).await.unwrap();
    let quiet = Duration::from_millis(200);

    let mut tx = pool.begin().await.unwrap();
    kinds::enqueue_card_refresh(&mut *tx, 1).await.unwrap();
    assert!(tokio::time::timeout(quiet, listener.recv()).await.is_err(), "nothing before commit");
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), listener.recv()).await.expect("notified on commit").unwrap();

    kinds::enqueue_card_refresh(&pool, 1).await.unwrap();
    assert!(tokio::time::timeout(quiet, listener.recv()).await.is_err(), "a deduplicated enqueue is silent");
}

/// Latency from enqueue to done, with a fallback poll far longer than a notification takes.
#[sqlx::test(migrator = "MIGRATOR")]
async fn a_notification_beats_the_poll_interval(pool: PgPool) {
    use std::time::Duration;
    const POLL: Duration = Duration::from_secs(3);
    let settle = Duration::from_millis(500); // long enough for the worker to find nothing and go idle
    let w = world(pool.clone()).await;

    // before: the old loop, claim then sleep for the whole interval
    let polling = tokio::spawn({
        let pool = pool.clone();
        async move {
            while jobs::claim(&pool, &[kinds::WEBHOOK], 60).await.unwrap().is_none() {
                tokio::time::sleep(POLL).await;
            }
        }
    });
    tokio::time::sleep(settle).await;
    let start = Instant::now();
    kinds::enqueue_webhook(&pool, "before", "ping", &json!({})).await.unwrap();
    polling.await.unwrap();
    let before = start.elapsed();

    // after: the real worker
    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue(worker(&w, None), stop.clone(), 1, POLL));
    tokio::time::sleep(settle).await;
    webhooks::insert_delivery(&pool, "after", "ping").await.unwrap();
    let start = Instant::now();
    kinds::enqueue_webhook(&pool, "after", "ping", &json!({})).await.unwrap();
    until(|| async {
        sqlx::query_scalar::<_, bool>("SELECT status = 'done' FROM jobs WHERE dedupe_key = 'webhook:after'").fetch_one(&pool).await.unwrap()
    })
    .await;
    let after = start.elapsed();
    stop.cancel();
    q.await.unwrap();

    println!("enqueue latency: before (polling) {before:?}, after (LISTEN/NOTIFY) {after:?}");
    assert!(after < before && after < Duration::from_secs(1), "before {before:?}, after {after:?}");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn rpc_totals_accumulate_across_saves(pool: PgPool) {
    let row = |v| ("getHealth".to_string(), "success".to_string(), v);
    escrow_db::rpc_metrics::add(&pool, &[row(2)]).await.unwrap();
    escrow_db::rpc_metrics::add(&pool, &[row(3)]).await.unwrap();
    assert_eq!(escrow_db::rpc_metrics::all(&pool).await.unwrap(), [row(5)]);
}

struct SlowRunner {
    delay: std::time::Duration,
    started: tokio::sync::Notify,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl ReviewRunner for SlowRunner {
    async fn run(&self, _pr_id: i64, _force: bool) -> Result<String, ReviewFailure> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.started.notify_waiters();
        tokio::time::sleep(self.delay).await;
        Ok("ok".into())
    }
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_slow_job_extends_its_lease_so_no_second_worker_claims_it(pool: PgPool) {
    let w = world(pool.clone()).await;
    // Handler runs for 1.6s against a 1s lease, with heartbeat every 200ms.
    let runner = Arc::new(SlowRunner {
        delay: std::time::Duration::from_millis(1600),
        started: tokio::sync::Notify::new(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    jobs::enqueue(&pool, kinds::REVIEW, &json!({ "prId": 100, "force": true }), Utc::now(), 3, None).await.unwrap();

    let stop = CancellationToken::new();
    let q = tokio::spawn(run_queue_with_lease(
        worker(&w, Some(runner.clone())),
        stop.clone(),
        2,
        std::time::Duration::from_millis(20),
        1,
        std::time::Duration::from_millis(200),
    ));

    // Wait until the slow handler has started, then wait past the initial 1s lease window.
    let notified = runner.started.notified();
    if runner.calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        tokio::time::timeout(std::time::Duration::from_secs(5), notified).await.expect("handler started");
    }
    tokio::time::sleep(std::time::Duration::from_millis(1150)).await;

    // Even after the initial 1s lease would have expired, another worker cannot claim it.
    assert!(jobs::claim(&pool, &[kinds::REVIEW], 60).await.unwrap().is_none(), "heartbeat must keep the lease alive");

    until(|| async { status_of(&pool, kinds::REVIEW).await == ["done"] }).await;
    stop.cancel();
    q.await.unwrap();

    assert_eq!(runner.calls.load(std::sync::atomic::Ordering::SeqCst), 1, "handler ran exactly once");
    let attempts: i32 = sqlx::query_scalar("SELECT attempts FROM jobs WHERE kind = 'review'").fetch_one(&pool).await.unwrap();
    assert_eq!(attempts, 1, "no second claim occurred");
}

// ================= data retention (#18) =================

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_retention_pass_drains_every_step_in_batches_and_is_idempotent(pool: PgPool) {
    let db = escrow_db::Db::from_pool(pool.clone());
    for i in 0..5 {
        sqlx::query(
            "INSERT INTO webhook_deliveries (id, event, received_at, processed_at) VALUES ($1, 'push', now() - interval '31 days', now())",
        )
        .bind(format!("d{i}"))
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query("INSERT INTO webhook_deliveries (id, event, received_at, processed_at) VALUES ('fresh', 'push', now(), now())")
        .execute(&pool)
        .await
        .unwrap();
    for (status, days) in [("done", 15), ("done", 15), ("done", 1), ("dead", 91), ("dead", 30)] {
        sqlx::query("INSERT INTO jobs (kind, payload, status, updated_at) VALUES ('k', '{}', $1, now() - make_interval(days => $2))")
            .bind(status)
            .bind(days)
            .execute(&pool)
            .await
            .unwrap();
    }
    let policy = escrow_core::config::Retention { batch_size: 2, ..Default::default() };

    let report = run_retention(&db, Utc::now(), &policy).await;
    let counts: Vec<(&str, u64)> = report.iter().map(|(step, r)| (*step, *r.as_ref().unwrap())).collect();
    assert_eq!(
        counts,
        [("webhook_deliveries", 5), ("jobs", 2), ("dead_jobs", 1), ("sessions", 0), ("wallet_challenges", 0), ("ai_reviews", 0)]
    );
    let left: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM webhook_deliveries), (SELECT count(*) FROM jobs)").fetch_one(&pool).await.unwrap();
    assert_eq!(left, (1, 2), "rows inside their window stay");

    let again = run_retention(&db, Utc::now(), &policy).await;
    assert!(again.iter().all(|(_, r)| matches!(r, Ok(0))), "a second run removes nothing");

    // every step is counted in the shared housekeeping metrics
    let metrics = escrow_db::housekeeping_metrics::all(&pool).await.unwrap();
    let purged = |step: &str| metrics.iter().find(|(s, series, _)| s == step && series == "rows_purged").map(|r| r.2);
    let runs = |step: &str| metrics.iter().find(|(s, series, _)| s == step && series == "runs").map(|r| r.2);
    assert_eq!((purged("webhook_deliveries"), runs("webhook_deliveries")), (Some(5), Some(2)));
    assert_eq!((purged("ai_reviews"), runs("ai_reviews")), (Some(0), Some(2)));
}

#[tokio::test]
async fn draining_stops_after_a_short_batch_and_on_the_first_error() {
    let sizes = std::sync::Mutex::new(vec![3u64, 3, 1, 9]);
    let total = drain_batches(3, |limit| {
        assert_eq!(limit, 3);
        let next = sizes.lock().unwrap().remove(0);
        async move { Ok(next) }
    })
    .await
    .unwrap();
    assert_eq!(total, 7, "the short third batch ends the loop");

    let err = drain_batches(3, |_| async { Err(sqlx::Error::PoolTimedOut) }).await.unwrap_err();
    assert!(matches!(err, sqlx::Error::PoolTimedOut));
}
