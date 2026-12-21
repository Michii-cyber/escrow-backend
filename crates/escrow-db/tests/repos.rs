//! Repository behaviour against a real Postgres. `#[sqlx::test]` creates a fresh database per test
//! (needs DATABASE_URL pointing at a server where the role may CREATE DATABASE).

use chrono::{Duration, Utc};
use escrow_core::PayoutStatus;
use escrow_db::{Db, MIGRATOR, audit, bounties, disputes, github, intents, jobs, payouts, prs, reviews, sessions, users, webhooks};
use sqlx::PgPool;

async fn seed_repo(pool: &PgPool) {
    github::upsert_installation(pool, 1, "acme", "Organization", None).await.unwrap();
    github::upsert_repo(pool, 10, 1, "acme/widgets", false).await.unwrap();
}

/// One fixed instant for the whole process, so "the same number of days" really is the same deadline.
fn base() -> chrono::DateTime<Utc> {
    static BASE: std::sync::OnceLock<chrono::DateTime<Utc>> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap())
}

async fn bounty(pool: &PgPool, id: i64, issue: i32, amount: i128, deadline_days: i64) {
    bounties::insert(
        pool,
        &bounties::NewBounty {
            id,
            repo_id: 10,
            issue_number: issue,
            issue_url: "https://github.com/acme/widgets/issues/1",
            maintainer: "GMAINTAINER",
            maintainer_github_id: Some(500),
            token: "CTOKEN",
            amount,
            fee_bps: 300,
            deadline: base() + Duration::days(deadline_days),
            relayer_allowed: true,
            fund_tx: "fundtx",
            created_at: Utc::now(),
            last_event_id: &format!("{id:019}-0000000001"),
        },
    )
    .await
    .unwrap();
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn schema_applies_and_pings(pool: PgPool) {
    Db::from_pool(pool).ping().await.unwrap();
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn upserting_a_github_user_refreshes_profile_and_follows_config_for_admin(pool: PgPool) {
    let a = users::upsert_github(&pool, 42, "octocat", Some("http://a"), true).await.unwrap();
    assert!(a.is_admin);
    let b = users::upsert_github(&pool, 42, "octocat-renamed", None, false).await.unwrap();
    assert_eq!(a.id, b.id, "same account, not a duplicate");
    assert_eq!(b.github_login, "octocat-renamed");
    assert!(!b.is_admin, "admin is revoked when config no longer lists the id");
    assert!(users::by_login(&pool, "OCTOCAT-RENAMED").await.unwrap().is_some(), "login lookup is case-insensitive");
    assert!(users::by_github_id(&pool, 7).await.unwrap().is_none());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_wallet_can_belong_to_only_one_account(pool: PgPool) {
    let a = users::upsert_github(&pool, 1, "a", None, false).await.unwrap();
    let b = users::upsert_github(&pool, 2, "b", None, false).await.unwrap();
    users::set_wallet(&pool, &a.id, "GWALLET", Utc::now()).await.unwrap();
    let e = users::set_wallet(&pool, &b.id, "GWALLET", Utc::now()).await.unwrap_err();
    assert!(escrow_db::is_unique_violation(&e));
    assert_eq!(users::by_wallet(&pool, "GWALLET").await.unwrap().unwrap().id, a.id);
    users::clear_wallet(&pool, &a.id).await.unwrap();
    users::set_wallet(&pool, &b.id, "GWALLET", Utc::now()).await.unwrap();
}

// #218: linking a wallet backfills the maintainer_github_id on bounties that were funded on chain with no
// funding link (maintainer_github_id NULL). Bounties that already have one are left untouched.
#[sqlx::test(migrator = "MIGRATOR")]
async fn linking_a_wallet_backfills_bounties_that_had_no_maintainer_github_id(pool: PgPool) {
    seed_repo(&pool).await;
    bounties::insert(
        &pool,
        &bounties::NewBounty {
            id: 4,
            repo_id: 10,
            issue_number: 3,
            issue_url: "https://github.com/acme/widgets/issues/3",
            maintainer: "GWALLET",
            maintainer_github_id: None,
            token: "CTOKEN",
            amount: 50_000_000,
            fee_bps: 300,
            deadline: base() + Duration::days(14),
            relayer_allowed: true,
            fund_tx: "fundtx",
            created_at: Utc::now(),
            last_event_id: "0000000000000004-0000000001",
        },
    )
    .await
    .unwrap();
    // a bounty that already has a maintainer_github_id must not be rewritten
    bounty(&pool, 5, 4, 50_000_000, 14).await;

    let u = users::upsert_github(&pool, 700, "maintainer", None, false).await.unwrap();
    users::set_wallet(&pool, &u.id, "GWALLET", Utc::now()).await.unwrap();
    let filled = users::backfill_maintainer_github_id(&pool, &u.id).await.unwrap();
    assert_eq!(filled, 1, "only the orphaned bounty is backfilled");

    assert_eq!(bounties::get(&pool, 4).await.unwrap().unwrap().maintainer_github_id, Some(700));
    assert_eq!(bounties::get(&pool, 5).await.unwrap().unwrap().maintainer_github_id, Some(500), "an existing id is kept");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn sessions_expire_and_can_be_revoked(pool: PgPool) {
    let u = users::upsert_github(&pool, 1, "a", None, false).await.unwrap();
    let now = Utc::now();
    sessions::create(&pool, "hash-live", &u.id, now + Duration::days(1)).await.unwrap();
    sessions::create(&pool, "hash-dead", &u.id, now - Duration::seconds(1)).await.unwrap();
    assert!(sessions::user_for(&pool, "hash-live", now).await.unwrap().is_some());
    assert!(sessions::user_for(&pool, "hash-dead", now).await.unwrap().is_none());
    assert!(sessions::user_for(&pool, "nope", now).await.unwrap().is_none());
    assert_eq!(sessions::prune_expired(&pool, now, 100).await.unwrap(), 1);
    sessions::delete(&pool, "hash-live").await.unwrap();
    assert!(sessions::user_for(&pool, "hash-live", now).await.unwrap().is_none());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn of_many_simultaneous_verifications_exactly_one_burns_the_challenge(pool: PgPool) {
    let u = users::upsert_github(&pool, 1, "a", None, false).await.unwrap();
    sessions::create_challenge(&pool, "c1", &u.id, "GADDR", "msg", "nonce1", Utc::now() + Duration::minutes(5)).await.unwrap();
    let mut tasks = vec![];
    for _ in 0..12 {
        let p = pool.clone();
        tasks.push(tokio::spawn(async move { sessions::burn_challenge(&p, "c1", Utc::now()).await.unwrap() }));
    }
    let mut wins = 0;
    for t in tasks {
        wins += usize::from(t.await.unwrap());
    }
    assert_eq!(wins, 1);
    assert!(sessions::get_challenge(&pool, "c1").await.unwrap().unwrap().used_at.is_some());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn funding_intents_match_exact_funding_and_are_single_use(pool: PgPool) {
    let exp = Utc::now() + Duration::hours(24);
    let new = |id| intents::NewIntent {
        id,
        repo_id: 10,
        issue_number: 3,
        requested_by: 500,
        token: "CTOKEN",
        amount: 50_000_000,
        duration_days: 14,
        comment_id: 9,
        expires_at: exp,
    };
    intents::create(&pool, &new("intent-aaaaaaaaaa")).await.unwrap();
    assert!(intents::find_unused_match(&pool, 10, 3, "CTOKEN", 49_999_999).await.unwrap().is_none(), "amount must match exactly");
    assert!(intents::find_unused_match(&pool, 10, 4, "CTOKEN", 50_000_000).await.unwrap().is_none(), "issue must match");
    let m = intents::find_unused_match(&pool, 10, 3, "CTOKEN", 50_000_000).await.unwrap().unwrap();
    assert_eq!((m.requested_by, m.amount_i128(), m.duration_days), (500, 50_000_000, 14));
    intents::mark_used(&pool, &m.id, Utc::now()).await.unwrap();
    assert!(intents::find_unused_match(&pool, 10, 3, "CTOKEN", 50_000_000).await.unwrap().is_none());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn amounts_beyond_u64_round_trip_exactly(pool: PgPool) {
    seed_repo(&pool).await;
    let big = 123_456_789_012_345_678_901_234_567_890i128;
    bounty(&pool, 1, 1, big, 14).await;
    assert_eq!(bounties::get(&pool, 1).await.unwrap().unwrap().amount_i128(), big);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn status_is_only_changed_by_the_apply_functions(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 1, 1, 100, 14).await;
    assert!(bounties::find_active_for_issue(&pool, 10, 1).await.unwrap().is_some());
    bounties::apply_disputed(&pool, 1, "e2").await.unwrap();
    assert_eq!(bounties::get(&pool, 1).await.unwrap().unwrap().status, "DISPUTED");
    assert!(bounties::find_active_for_issue(&pool, 10, 1).await.unwrap().is_some(), "a disputed bounty still blocks a new one");
    bounties::apply_resolved(&pool, 1, "e3", "tx3", Some("GWIN")).await.unwrap();
    let b = bounties::get(&pool, 1).await.unwrap().unwrap();
    assert_eq!(
        (b.status.as_str(), b.close_tx.as_deref(), b.winner_address.as_deref(), b.last_event_id.as_deref()),
        ("RESOLVED", Some("tx3"), Some("GWIN"), Some("e3"))
    );
    assert!(bounties::find_active_for_issue(&pool, 10, 1).await.unwrap().is_none());
    // the CHECK constraint refuses made-up statuses
    assert!(sqlx::query("UPDATE bounties SET status = 'PAID' WHERE id = 1").execute(&pool).await.is_err());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn listing_filters_sorts_and_paginates_without_gaps_or_repeats(pool: PgPool) {
    seed_repo(&pool).await;
    // ids 1..=7 with deliberately tied amounts and deadlines
    let spec = [(1, 500, 10), (2, 100, 3), (3, 500, 7), (4, 300, 3), (5, 100, 20), (6, 900, 7), (7, 300, 1)];
    for (id, amount, days) in spec {
        bounty(&pool, id, id as i32, amount, days).await;
    }
    for sort in [bounties::Sort::Newest, bounties::Sort::Highest, bounties::Sort::Ending] {
        let mut seen: Vec<i64> = vec![];
        let mut cursor = None;
        loop {
            let f = bounties::ListFilter { sort, cursor, limit: 3, ..Default::default() };
            let rows = bounties::list(&pool, &f).await.unwrap();
            let page: Vec<i64> = rows.iter().take(3).map(|r| r.bounty.id).collect();
            seen.extend(&page);
            if rows.len() <= 3 {
                break;
            }
            cursor = page.last().copied();
        }
        let mut uniq = seen.clone();
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(uniq.len(), 7, "{sort:?} lost or repeated rows: {seen:?}");
        match sort {
            bounties::Sort::Newest => assert_eq!(seen, [7, 6, 5, 4, 3, 2, 1]),
            bounties::Sort::Highest => assert_eq!(seen, [6, 3, 1, 7, 4, 5, 2]),
            bounties::Sort::Ending => assert_eq!(seen, [7, 4, 2, 6, 3, 1, 5]),
        }
    }
    let high = bounties::list(&pool, &bounties::ListFilter { min_amount: Some("400".into()), ..Default::default() }).await.unwrap();
    assert_eq!(high.iter().map(|r| r.bounty.id).collect::<Vec<_>>(), [6, 3, 1]);
    let none = bounties::list(&pool, &bounties::ListFilter { status: "RELEASED".into(), ..Default::default() }).await.unwrap();
    assert!(none.is_empty());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn search_treats_wildcards_literally_and_matches_repo_or_title(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 1, 1, 100, 14).await;
    bounty(&pool, 2, 2, 100, 14).await;
    bounties::set_issue_data(&pool, 1, "100% faster parsing", &["x".into()]).await.unwrap();
    bounties::set_issue_data(&pool, 2, "Fix the thing", &[]).await.unwrap();
    async fn find(pool: &PgPool, q: &str) -> Result<Vec<bounties::Listed>, sqlx::Error> {
        bounties::list(pool, &bounties::ListFilter { q: Some(q.into()), ..Default::default() }).await
    }
    assert_eq!(find(&pool, "100%").await.unwrap().len(), 1);
    assert_eq!(find(&pool, "%").await.unwrap().len(), 1, "a lone % must not match everything");
    assert_eq!(find(&pool, "_").await.unwrap().len(), 0);
    assert_eq!(find(&pool, "WIDGETS").await.unwrap().len(), 2, "repo name, case-insensitive");
    assert_eq!(find(&pool, "thing").await.unwrap().len(), 1);
    let row = &find(&pool, "thing").await.unwrap()[0];
    assert_eq!(row.repo.full_name, "acme/widgets");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn list_reports_linked_pr_counts_and_serialises_like_the_web_app_expects(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 50_000_000, 14).await;
    for (id, n) in [(100, 7), (101, 8)] {
        prs::upsert(
            &pool,
            &prs::PrUpsert { id, number: n, author_github_id: 9, author_login: "dev", head_sha: "abc", state: "open", merged_at: None },
        )
        .await
        .unwrap();
        prs::link(&pool, id, 4).await.unwrap();
        prs::link(&pool, id, 4).await.unwrap(); // idempotent
    }
    let rows = bounties::list(&pool, &Default::default()).await.unwrap();
    let j = serde_json::to_value(&rows[0]).unwrap();
    assert_eq!(j["id"], "4", "ids are strings");
    assert_eq!(j["amount"], "50000000");
    assert_eq!(j["status"], "OPEN");
    assert_eq!(j["repo"]["fullName"], "acme/widgets");
    assert_eq!(j["_count"]["prs"], 2);
    assert_eq!(j["issueNumber"], 3);
    assert!(j.get("lastEventId").is_none(), "internal bookkeeping stays internal");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn only_the_first_merged_pr_creates_the_payout(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    let first = payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    assert_eq!(first.idempotency_key, "release:4");
    assert!(payouts::create_pending(&pool, 4, 8, 901).await.unwrap().is_none(), "a second PR gets no second payout");
    assert_eq!(payouts::for_bounty(&pool, 4).await.unwrap().unwrap().winner_github_id, 900);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn payout_transitions_are_guarded(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    let p = payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    let mut tasks = vec![];
    for _ in 0..8 {
        let (pool, id) = (pool.clone(), p.id.clone());
        tasks.push(tokio::spawn(async move { payouts::release_from_pending(&pool, &id, PayoutStatus::Queued, "GWIN").await.unwrap() }));
    }
    let mut wins = 0;
    for t in tasks {
        wins += usize::from(t.await.unwrap());
    }
    assert_eq!(wins, 1, "exactly one caller moves it out of PENDING_WALLET");
    assert!(!payouts::release_from_pending(&pool, &p.id, PayoutStatus::AwaitingMaintainer, "GOTHER").await.unwrap());

    payouts::mark_submitted(&pool, &p.id, "hash1").await.unwrap();
    let s = payouts::get(&pool, &p.id).await.unwrap().unwrap();
    assert_eq!((s.status.as_str(), s.tx_hash.as_deref(), s.attempts), ("SUBMITTED", Some("hash1"), 1));
    assert_eq!(payouts::due(&pool, Utc::now(), 10).await.unwrap().len(), 1);

    // the chain says it landed (maybe via another path): payout is confirmed with the chain's hash
    assert_eq!(payouts::confirm_from_chain(&pool, 4, "chainhash", "GWIN").await.unwrap(), 1);
    let c = payouts::get(&pool, &p.id).await.unwrap().unwrap();
    assert_eq!((c.status.as_str(), c.tx_hash.as_deref()), ("CONFIRMED", Some("chainhash")));
    assert_eq!(payouts::confirm_from_chain(&pool, 4, "again", "GWIN").await.unwrap(), 0, "confirming twice changes nothing");
    assert!(payouts::due(&pool, Utc::now(), 10).await.unwrap().is_empty());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn admin_retry_refuses_a_payout_that_has_a_transaction(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    bounty(&pool, 5, 4, 100, 14).await;
    let a = payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    let b = payouts::create_pending(&pool, 5, 7, 900).await.unwrap().unwrap();
    payouts::mark_failed(&pool, &a.id, "boom", true).await.unwrap();
    payouts::mark_submitted(&pool, &b.id, "h").await.unwrap();
    payouts::mark_failed(&pool, &b.id, "later failure", false).await.unwrap();
    assert!(payouts::retry_failed(&pool, &a.id).await.unwrap());
    assert!(!payouts::retry_failed(&pool, &b.id).await.unwrap(), "must verify the submitted tx on chain instead");
    assert_eq!(payouts::get(&pool, &a.id).await.unwrap().unwrap().status, "QUEUED");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn earnings_join_the_bounty_facts(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 50_000_000, 14).await;
    let p = payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    payouts::mark_confirmed(&pool, &p.id, Some("h")).await.unwrap();
    let all = payouts::earnings(&pool, 900, false, None, 20).await.unwrap();
    let j = serde_json::to_value(&all[0]).unwrap();
    assert_eq!(j["bounty"]["amount"], "50000000");
    assert_eq!(j["bounty"]["feeBps"], 300);
    assert_eq!(j["status"], "CONFIRMED");
    assert_eq!(payouts::earnings(&pool, 901, false, None, 20).await.unwrap().len(), 0);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn duplicate_diffs_and_review_ranking_inputs(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    for (id, n) in [(100, 7), (101, 8)] {
        prs::upsert(
            &pool,
            &prs::PrUpsert { id, number: n, author_github_id: id, author_login: "dev", head_sha: "abc", state: "open", merged_at: None },
        )
        .await
        .unwrap();
        prs::link(&pool, id, 4).await.unwrap();
    }
    prs::set_diff(&pool, 100, "samehash", "abc").await.unwrap();
    assert!(prs::has_duplicate_diff(&pool, 101, 4, "samehash").await.unwrap());
    assert!(!prs::has_duplicate_diff(&pool, 100, 4, "samehash").await.unwrap(), "a PR is not its own duplicate");

    let result = serde_json::json!({"verdict": "likely_meets"});
    let r = reviews::upsert(
        &pool,
        &reviews::NewReview {
            pr_id: 100,
            head_sha: "abc",
            model: "m",
            verdict: "likely_meets",
            score: 90,
            result: &result,
            flags: &["tests_missing".into()],
            input_tokens: 10,
            output_tokens: 5,
            comment_id: None,
        },
    )
    .await
    .unwrap();
    reviews::set_comment(&pool, &r.id, 777).await.unwrap();
    // the same (pr, sha) updates in place instead of adding a row
    reviews::upsert(
        &pool,
        &reviews::NewReview {
            pr_id: 100,
            head_sha: "abc",
            model: "m",
            verdict: "partially_meets",
            score: 60,
            result: &result,
            flags: &[],
            input_tokens: 1,
            output_tokens: 1,
            comment_id: None,
        },
    )
    .await
    .unwrap();
    let got = reviews::get(&pool, 100, "abc").await.unwrap().unwrap();
    assert_eq!((got.score, got.comment_id), (60, Some(777)), "re-review keeps the comment id");
    assert_eq!(reviews::count_for_pr_since(&pool, 100, Utc::now() - Duration::hours(1)).await.unwrap(), 1);
    assert_eq!(reviews::count_for_repo_since(&pool, 10, Utc::now() - Duration::hours(1)).await.unwrap(), 1);
    assert_eq!(reviews::count_for_repo_since(&pool, 99, Utc::now() - Duration::hours(1)).await.unwrap(), 0);

    let open = prs::open_with_latest_review(&pool, 4).await.unwrap();
    assert_eq!(open.len(), 2);
    assert_eq!(open[0].1.as_ref().map(|r| r.score), Some(60));
    assert!(open[1].1.is_none());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_bounty_has_at_most_one_open_dispute(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    bounty(&pool, 5, 4, 100, 14).await;

    let first = match disputes::create_if_none_open(&pool, 4, 500, "one").await.unwrap() {
        disputes::NewDispute::Created(d) => d,
        other => panic!("expected a new dispute, got {other:?}"),
    };
    match disputes::create_if_none_open(&pool, 4, 900, "two").await.unwrap() {
        disputes::NewDispute::AlreadyOpen(d) => assert_eq!((d.id.as_str(), d.reason.as_str()), (first.id.as_str(), "one")),
        other => panic!("expected the existing dispute, got {other:?}"),
    }
    assert_eq!(disputes::open_for_bounty(&pool, 4).await.unwrap().unwrap().id, first.id);
    assert_eq!(disputes::count_open(&pool).await.unwrap(), 1);

    // the database itself refuses a second open row, not only this function
    assert!(disputes::create(&pool, 4, 900, "sneaky").await.is_err());

    // other bounties are unaffected
    assert!(matches!(disputes::create_if_none_open(&pool, 5, 500, "other").await.unwrap(), disputes::NewDispute::Created(_)));
    assert_eq!(disputes::count_open(&pool).await.unwrap(), 2);

    // an opened-on-chain dispute still counts as open; a resolved one does not
    disputes::mark_opened_onchain(&pool, 4).await.unwrap();
    assert!(matches!(disputes::create_if_none_open(&pool, 4, 500, "again").await.unwrap(), disputes::NewDispute::AlreadyOpen(_)));
    disputes::mark_resolved(&pool, 4).await.unwrap();
    assert!(disputes::open_for_bounty(&pool, 4).await.unwrap().is_none());
    assert!(matches!(disputes::create_if_none_open(&pool, 4, 500, "new round").await.unwrap(), disputes::NewDispute::Created(_)));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn concurrent_dispute_requests_create_exactly_one_row(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    let tasks: Vec<_> = (0..8)
        .map(|i| {
            let pool = pool.clone();
            tokio::spawn(async move { disputes::create_if_none_open(&pool, 4, 500 + i, "race").await.unwrap() })
        })
        .collect();
    let mut created = 0;
    for t in tasks {
        if matches!(t.await.unwrap(), disputes::NewDispute::Created(_)) {
            created += 1;
        }
    }
    assert_eq!((created, disputes::count_open(&pool).await.unwrap()), (1, 1));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn dispute_lifecycle_follows_chain_events(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    let d = disputes::create(&pool, 4, 500, "no review").await.unwrap();
    assert_eq!(d.status, "requested");
    assert_eq!(disputes::count_open(&pool).await.unwrap(), 1);
    assert_eq!(disputes::mark_opened_onchain(&pool, 4).await.unwrap(), 1);
    assert_eq!(disputes::mark_opened_onchain(&pool, 4).await.unwrap(), 0);
    assert_eq!(disputes::mark_resolved(&pool, 4).await.unwrap(), 1);
    assert_eq!(disputes::count_open(&pool).await.unwrap(), 0);
    assert_eq!(disputes::count_open_older_than(&pool, Utc::now() + Duration::hours(1)).await.unwrap(), 0);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn webhook_redelivery_and_cursor_and_audit(pool: PgPool) {
    assert!(webhooks::insert_delivery(&pool, "d1", "issue_comment").await.unwrap());
    assert!(!webhooks::insert_delivery(&pool, "d1", "issue_comment").await.unwrap(), "GitHub redelivery is recognised");
    webhooks::mark_processed(&pool, "d1", Some("boom")).await.unwrap();
    assert!(webhooks::retry_failed_delivery(&pool, "d1").await.unwrap(), "a failed delivery may be retried");
    assert!(!webhooks::retry_failed_delivery(&pool, "d1").await.unwrap(), "the failure has been cleared");
    webhooks::mark_processed(&pool, "d1", None).await.unwrap();
    assert!(!webhooks::retry_failed_delivery(&pool, "d1").await.unwrap(), "a success stays a duplicate");
    webhooks::insert_delivery(&pool, "d2", "ping").await.unwrap();
    assert!(!webhooks::retry_failed_delivery(&pool, "d2").await.unwrap(), "a still-queued delivery stays a duplicate");

    assert!(webhooks::get_cursor(&pool, "bounty_escrow").await.unwrap().is_none());
    webhooks::save_cursor(&pool, "bounty_escrow", "c1", 10).await.unwrap();
    webhooks::save_cursor(&pool, "bounty_escrow", "c2", 12).await.unwrap();
    let c = webhooks::get_cursor(&pool, "bounty_escrow").await.unwrap().unwrap();
    assert_eq!((c.cursor.as_deref(), c.ledger), (Some("c2"), 12));
    webhooks::delete_cursor(&pool, "bounty_escrow").await.unwrap();
    assert!(webhooks::get_cursor(&pool, "bounty_escrow").await.unwrap().is_none());

    assert!(!audit::exists(&pool, "payout.announced", "bounty:4").await.unwrap());
    audit::log(&pool, "system", "payout.announced", "bounty:4", &serde_json::json!({})).await.unwrap();
    assert!(audit::exists(&pool, "payout.announced", "bounty:4").await.unwrap());
    assert_eq!(audit::recent(&pool, 10).await.unwrap().len(), 1);
}

// ---- the job queue ----

fn payload() -> serde_json::Value {
    serde_json::json!({"n": 1})
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn jobs_run_in_due_order_and_only_when_due(pool: PgPool) {
    let now = Utc::now();
    jobs::enqueue(&pool, "k", &serde_json::json!({"n": "later"}), now + Duration::hours(1), 5, None).await.unwrap();
    jobs::enqueue(&pool, "k", &serde_json::json!({"n": "second"}), now - Duration::seconds(1), 5, None).await.unwrap();
    jobs::enqueue(&pool, "k", &serde_json::json!({"n": "first"}), now - Duration::seconds(10), 5, None).await.unwrap();
    jobs::enqueue(&pool, "other", &payload(), now - Duration::seconds(20), 5, None).await.unwrap();
    let a = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    let b = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    assert_eq!((a.payload["n"].clone(), b.payload["n"].clone()), ("first".into(), "second".into()));
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none(), "the later job is not due; the other kind is not ours");
    assert_eq!(a.attempts, 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn concurrent_workers_never_claim_the_same_job(pool: PgPool) {
    for i in 0..30 {
        jobs::enqueue(&pool, "k", &serde_json::json!({"i": i}), Utc::now(), 5, None).await.unwrap();
    }
    let mut tasks = vec![];
    for _ in 0..6 {
        let p = pool.clone();
        tasks.push(tokio::spawn(async move {
            let mut got = vec![];
            while let Some(j) = jobs::claim(&p, &["k"], 60).await.unwrap() {
                got.push(j.id);
            }
            got
        }));
    }
    let mut all = vec![];
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    all.sort_unstable();
    let n = all.len();
    all.dedup();
    assert_eq!((n, all.len()), (30, 30), "every job claimed exactly once");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn failures_back_off_then_die_and_success_completes(pool: PgPool) {
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 2, None).await.unwrap();
    let j = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    assert!(!jobs::fail(&pool, j.id, "try 1", 3600).await.unwrap());
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none(), "backed off for an hour");
    sqlx::query("UPDATE jobs SET run_at = now() WHERE id = $1").bind(j.id).execute(&pool).await.unwrap();
    let j2 = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    assert_eq!(j2.attempts, 2);
    assert!(jobs::fail(&pool, j2.id, "try 2", 1).await.unwrap(), "out of attempts: dead");
    assert_eq!(jobs::count_dead(&pool).await.unwrap(), 1);
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none());

    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 2, None).await.unwrap();
    let ok = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    jobs::complete(&pool, ok.id).await.unwrap();
    assert_eq!(jobs::count_pending(&pool).await.unwrap(), 0);
    assert_eq!(jobs::prune_done(&pool, Utc::now() + Duration::hours(1), 100).await.unwrap(), 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn a_crashed_workers_job_is_reclaimed_after_its_lease(pool: PgPool) {
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 3, None).await.unwrap();
    let j = jobs::claim(&pool, &["k"], 3600).await.unwrap().unwrap();
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none(), "lease still held");
    sqlx::query("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = $1").bind(j.id).execute(&pool).await.unwrap();
    let again = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    assert_eq!((again.id, again.attempts), (j.id, 2));

    // a lease that expires with no attempts left is reaped, not retried forever
    sqlx::query("UPDATE jobs SET locked_until = now() - interval '1 second', attempts = max_attempts WHERE id = $1")
        .bind(j.id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none());
    assert_eq!(jobs::reap_exhausted(&pool).await.unwrap(), 1);
    assert_eq!(jobs::count_dead(&pool).await.unwrap(), 1);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn dedupe_keys_collapse_queued_jobs_and_debounce_moves_the_run_time(pool: PgPool) {
    let now = Utc::now();
    assert!(jobs::enqueue(&pool, "k", &payload(), now, 5, Some("same")).await.unwrap());
    assert!(!jobs::enqueue(&pool, "k", &payload(), now, 5, Some("same")).await.unwrap(), "already queued");

    // debounce: a newer push pushes the review out instead of adding another
    jobs::enqueue_debounced(&pool, "review", &serde_json::json!({"v": 1}), now + Duration::minutes(5), 3, "review:7").await.unwrap();
    jobs::enqueue_debounced(&pool, "review", &serde_json::json!({"v": 2}), now + Duration::minutes(10), 3, "review:7").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs WHERE dedupe_key = 'review:7'").fetch_one(&pool).await.unwrap();
    assert_eq!(n, 1);
    let (v, run_at): (serde_json::Value, chrono::DateTime<Utc>) =
        sqlx::query_as("SELECT payload, run_at FROM jobs WHERE dedupe_key = 'review:7'").fetch_one(&pool).await.unwrap();
    assert_eq!(v["v"], 2);
    assert!(run_at > now + Duration::minutes(9));

    // once the first is running, a new request queues behind it
    sqlx::query("UPDATE jobs SET run_at = now() WHERE dedupe_key = 'review:7'").execute(&pool).await.unwrap();
    let running = jobs::claim(&pool, &["review"], 60).await.unwrap().unwrap();
    jobs::enqueue_debounced(&pool, "review", &serde_json::json!({"v": 3}), now, 3, "review:7").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs WHERE dedupe_key = 'review:7'").fetch_one(&pool).await.unwrap();
    assert_eq!(n, 2, "the running job is untouched; the new one waits");
    let _ = running;
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn the_card_lock_serialises_concurrent_refreshes(pool: PgPool) {
    seed_repo(&pool).await;
    bounty(&pool, 4, 3, 100, 14).await;
    let posted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut tasks = vec![];
    for _ in 0..6 {
        let (pool, posted) = (pool.clone(), posted.clone());
        tasks.push(tokio::spawn(async move {
            let mut tx = pool.begin().await.unwrap();
            bounties::lock_card(&mut tx, 4).await.unwrap();
            if bounties::card_comment(&mut *tx, 4).await.unwrap().is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(40)).await; // the GitHub call
                posted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                bounties::set_card_comment(&mut *tx, 4, 999).await.unwrap();
            }
            tx.commit().await.unwrap();
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(posted.load(std::sync::atomic::Ordering::SeqCst), 1, "exactly one card is posted");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn job_killed_on_final_attempt_becomes_dead_with_lease_expired(pool: PgPool) {
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 2, None).await.unwrap();

    // First attempt fails transiently and is re-queued immediately.
    let first = jobs::claim(&pool, &["k"], 60).await.unwrap().unwrap();
    assert_eq!(first.attempts, 1);
    assert!(!jobs::fail(&pool, first.id, "try 1", 0).await.unwrap());

    // Final attempt: worker claims it and dies before completing or failing (lease expires).
    // Clear last_error? Wait: fail() set last_error = "try 1", so if we test a fresh job with
    // max_attempts = 1 OR check that reap_exhausted sets 'lease expired' when last_error is NULL:
    // Let's test both: first a job whose worker dies on attempt 1 of 1 (last_error is NULL -> 'lease expired'),
    // and verify claim() never picks up the exhausted job after its lease expires.
    let final_try = jobs::claim(&pool, &["k"], -1).await.unwrap().unwrap();
    assert_eq!((final_try.id, final_try.attempts), (first.id, 2));
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none(), "no attempts remain");
    assert_eq!(jobs::reap_exhausted(&pool).await.unwrap(), 1);

    let (status, last_error): (String, Option<String>) =
        sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = $1").bind(first.id).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "dead");
    assert_eq!(last_error.as_deref(), Some("try 1"), "preserves prior failure reason when present");

    // When a job dies on its final (only) attempt with no prior error, reap_exhausted records 'lease expired'.
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 1, None).await.unwrap();
    let only_try = jobs::claim(&pool, &["k"], -1).await.unwrap().unwrap();
    assert_eq!(only_try.attempts, 1);
    assert!(jobs::claim(&pool, &["k"], 60).await.unwrap().is_none());
    assert_eq!(jobs::reap_exhausted(&pool).await.unwrap(), 1);

    let (status, last_error): (String, Option<String>) =
        sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = $1").bind(only_try.id).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "dead");
    assert_eq!(last_error.as_deref(), Some("lease expired"));
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn jobs_with_equal_run_at_are_claimed_in_fifo_order(pool: PgPool) {
    let same_time = Utc::now() - Duration::seconds(5);
    for seq in 0..5 {
        jobs::enqueue(&pool, "k", &serde_json::json!({"seq": seq}), same_time, 3, None).await.unwrap();
    }
    let mut got = vec![];
    while let Some(j) = jobs::claim(&pool, &["k"], 60).await.unwrap() {
        got.push(j.payload["seq"].as_i64().unwrap());
    }
    assert_eq!(got, vec![0, 1, 2, 3, 4]);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn single_job_is_never_claimed_by_two_workers_concurrently(pool: PgPool) {
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 5, None).await.unwrap();
    let workers = 8;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(workers));
    let mut tasks = vec![];
    for _ in 0..workers {
        let (p, b) = (pool.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            b.wait().await;
            jobs::claim(&p, &["k"], 60).await.unwrap()
        }));
    }
    let mut claimed = vec![];
    for t in tasks {
        if let Some(j) = t.await.unwrap() {
            claimed.push(j.id);
        }
    }
    assert_eq!(claimed.len(), 1, "exactly one worker claims the single job");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn extend_lease_only_renews_while_owned_on_the_same_attempt(pool: PgPool) {
    jobs::enqueue(&pool, "k", &payload(), Utc::now(), 3, None).await.unwrap();
    let j = jobs::claim(&pool, &["k"], 2).await.unwrap().unwrap();
    assert_eq!(j.attempts, 1);

    // Owner extends the lease.
    assert!(jobs::extend_lease(&pool, j.id, j.attempts, 120).await.unwrap());
    let extended: bool = sqlx::query_scalar("SELECT locked_until > now() + interval '60 seconds' FROM jobs WHERE id = $1")
        .bind(j.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(extended, "locked_until moved forward");

    // Wrong attempt count is rejected.
    assert!(!jobs::extend_lease(&pool, j.id, j.attempts + 1, 120).await.unwrap());

    // Simulate expiry and reclaim by another worker (attempts becomes 2).
    sqlx::query("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = $1").bind(j.id).execute(&pool).await.unwrap();
    let reclaimed = jobs::claim(&pool, &["k"], 30).await.unwrap().unwrap();
    assert_eq!((reclaimed.id, reclaimed.attempts), (j.id, 2));

    // The stale first owner cannot extend anymore; the new owner can.
    assert!(!jobs::extend_lease(&pool, j.id, 1, 120).await.unwrap(), "stale attempt must not extend");
    assert!(jobs::extend_lease(&pool, j.id, 2, 120).await.unwrap(), "current owner extends");

    // Once completed, extending is refused.
    jobs::complete(&pool, j.id).await.unwrap();
    assert!(!jobs::extend_lease(&pool, j.id, 2, 120).await.unwrap(), "done job cannot be extended");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn dead_jobs_can_be_listed_and_requeued_with_fresh_attempts(pool: PgPool) {
    jobs::enqueue(&pool, "webhook", &serde_json::json!({"id": "d1", "event": "ping"}), Utc::now(), 1, Some("webhook:d1")).await.unwrap();
    jobs::enqueue(&pool, "card.refresh", &serde_json::json!({"bountyId": 4}), Utc::now(), 1, Some("card:4")).await.unwrap();
    let j1 = jobs::claim(&pool, &["webhook"], 60).await.unwrap().unwrap();
    let j2 = jobs::claim(&pool, &["card.refresh"], 60).await.unwrap().unwrap();
    jobs::fail(&pool, j1.id, "boom 1", 1).await.unwrap();
    jobs::fail(&pool, j2.id, "boom 2", 1).await.unwrap();

    // Newest-first listing with status and kind filters and keyset cursor.
    let dead = jobs::list(&pool, &jobs::ListFilter { status: "dead", kind: None, cursor: None, limit: 1 }).await.unwrap();
    assert_eq!(dead.len(), 2, "limit + 1 probe indicates another page");
    assert_eq!(dead[0].id, j2.id);
    let page2 = jobs::list(&pool, &jobs::ListFilter { status: "dead", kind: None, cursor: Some(j2.id), limit: 1 }).await.unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].id, j1.id);
    let only_card =
        jobs::list(&pool, &jobs::ListFilter { status: "dead", kind: Some("card.refresh"), cursor: None, limit: 10 }).await.unwrap();
    assert_eq!(only_card.len(), 1);
    assert_eq!(only_card[0].id, j2.id);

    // Requeuing resets status, attempts, last_error, and wakes listeners via NOTIFY.
    let mut listener = jobs::listen(&pool).await.unwrap();
    assert_eq!(jobs::requeue_dead(&pool, j1.id).await.unwrap(), jobs::RequeueOutcome::Requeued);
    tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv()).await.expect("requeue notifies workers").unwrap();

    let refreshed = jobs::get(&pool, j1.id).await.unwrap().unwrap();
    assert_eq!((refreshed.status.as_str(), refreshed.attempts, refreshed.last_error.as_deref()), ("queued", 0, None));
    assert_eq!(jobs::requeue_dead(&pool, j1.id).await.unwrap(), jobs::RequeueOutcome::NotDead, "already queued");

    // Requeuing when another queued job already holds the same dedupe_key returns DuplicateQueued.
    jobs::enqueue(&pool, "card.refresh", &serde_json::json!({"bountyId": 4}), Utc::now(), 5, Some("card:4")).await.unwrap();
    assert_eq!(jobs::requeue_dead(&pool, j2.id).await.unwrap(), jobs::RequeueOutcome::DuplicateQueued);
}

// ================= data retention (#18) =================

async fn delivery(pool: &PgPool, id: &str, days_ago: i64, processed: bool, error: Option<&str>) {
    sqlx::query(
        "INSERT INTO webhook_deliveries (id, event, received_at, processed_at, error)
         VALUES ($1, 'issue_comment', now() - make_interval(days => $2::INT), CASE WHEN $3 THEN now() END, $4)",
    )
    .bind(id)
    .bind(i32::try_from(days_ago).unwrap())
    .bind(processed)
    .bind(error)
    .execute(pool)
    .await
    .unwrap();
}

async fn finished_job(pool: &PgPool, status: &str, days_ago: i64) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO jobs (kind, payload, status, updated_at) VALUES ('k', '{}', $1, now() - make_interval(days => $2::INT)) RETURNING id",
    )
    .bind(status)
    .bind(i32::try_from(days_ago).unwrap())
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn ids(pool: &PgPool, sql: &str) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_string())).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn webhook_deliveries_are_pruned_only_when_delivered_and_past_the_window(pool: PgPool) {
    delivery(&pool, "old-ok", 31, true, None).await;
    delivery(&pool, "new-ok", 29, true, None).await;
    delivery(&pool, "old-failed", 31, true, Some("boom")).await;
    delivery(&pool, "old-queued", 31, false, None).await;
    let cutoff = Utc::now() - Duration::days(30);
    assert_eq!(webhooks::prune_delivered(&pool, cutoff, 100).await.unwrap(), 1);
    assert_eq!(
        ids(&pool, "SELECT id FROM webhook_deliveries ORDER BY id").await,
        ["new-ok", "old-failed", "old-queued"],
        "failed deliveries stay redeliverable and queued ones are still in flight"
    );
    assert_eq!(webhooks::prune_delivered(&pool, cutoff, 100).await.unwrap(), 0, "re-running removes nothing");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn prunes_honour_the_batch_limit(pool: PgPool) {
    for i in 0..5 {
        delivery(&pool, &format!("d{i}"), 40, true, None).await;
    }
    let cutoff = Utc::now() - Duration::days(30);
    let batches: Vec<u64> = {
        let mut v = vec![];
        for _ in 0..4 {
            v.push(webhooks::prune_delivered(&pool, cutoff, 2).await.unwrap());
        }
        v
    };
    assert_eq!(batches, [2, 2, 1, 0]);
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn done_and_dead_jobs_have_their_own_windows(pool: PgPool) {
    let old_done = finished_job(&pool, "done", 15).await;
    let new_done = finished_job(&pool, "done", 13).await;
    let old_dead = finished_job(&pool, "dead", 91).await;
    let new_dead = finished_job(&pool, "dead", 15).await;
    jobs::enqueue(&pool, "k", &serde_json::json!({}), Utc::now() - Duration::days(200), 5, None).await.unwrap();
    let now = Utc::now();
    assert_eq!(jobs::prune_done(&pool, now - Duration::days(14), 100).await.unwrap(), 1);
    assert_eq!(jobs::prune_dead(&pool, now - Duration::days(90), 100).await.unwrap(), 1);
    for (id, kept) in [(old_done, false), (new_done, true), (old_dead, false), (new_dead, true)] {
        assert_eq!(jobs::get(&pool, id).await.unwrap().is_some(), kept, "job {id}");
    }
    assert_eq!(jobs::count_pending(&pool).await.unwrap(), 1, "queued jobs are never pruned");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn sessions_and_challenges_are_pruned_a_week_after_expiry(pool: PgPool) {
    let u = users::upsert_github(&pool, 1, "a", None, false).await.unwrap();
    let now = Utc::now();
    sessions::create(&pool, "expired-long-ago", &u.id, now - Duration::days(8)).await.unwrap();
    sessions::create(&pool, "expired-recently", &u.id, now - Duration::days(1)).await.unwrap();
    sessions::create(&pool, "live", &u.id, now + Duration::days(1)).await.unwrap();
    sessions::create_challenge(&pool, "c-old", &u.id, "GA", "m", "n1", now - Duration::days(8)).await.unwrap();
    sessions::create_challenge(&pool, "c-new", &u.id, "GA", "m", "n2", now - Duration::days(1)).await.unwrap();
    let cutoff = now - Duration::days(7);
    assert_eq!(sessions::prune_expired(&pool, cutoff, 100).await.unwrap(), 1);
    assert_eq!(sessions::prune_challenges(&pool, cutoff, 100).await.unwrap(), 1);
    assert_eq!(ids(&pool, "SELECT id FROM sessions ORDER BY id").await, ["expired-recently", "live"]);
    assert_eq!(ids(&pool, "SELECT id FROM wallet_challenges").await, ["c-new"]);
}

/// PR `pr_id`, linked to `bounty_id` when given, with one AI review made `days_ago` days ago.
async fn reviewed_pr(pool: &PgPool, bounty_id: Option<i64>, pr_id: i64, days_ago: i64) {
    prs::upsert(
        pool,
        &prs::PrUpsert {
            id: pr_id,
            number: 1,
            author_github_id: 9,
            author_login: "dev",
            head_sha: "sha",
            state: "merged",
            merged_at: None,
        },
    )
    .await
    .unwrap();
    if let Some(b) = bounty_id {
        prs::link(pool, pr_id, b).await.unwrap();
    }
    let r = reviews::upsert(
        pool,
        &reviews::NewReview {
            pr_id,
            head_sha: "sha",
            model: "m",
            verdict: "likely_meets",
            score: 90,
            result: &serde_json::json!({ "summary": "personal data" }),
            flags: &[],
            input_tokens: 1,
            output_tokens: 1,
            comment_id: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE ai_reviews SET created_at = now() - make_interval(days => $2::INT) WHERE id = $1")
        .bind(&r.id)
        .bind(i32::try_from(days_ago).unwrap())
        .execute(pool)
        .await
        .unwrap();
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn ai_reviews_are_pruned_only_for_closed_bounties_nothing_still_needs(pool: PgPool) {
    seed_repo(&pool).await;
    for (id, status) in [(1, "RELEASED"), (2, "OPEN"), (3, "RESOLVED"), (4, "REFUNDED"), (5, "RELEASED"), (6, "REFUNDED")] {
        bounty(&pool, id, i32::try_from(id).unwrap(), 100, 14).await;
        sqlx::query("UPDATE bounties SET status = $2 WHERE id = $1").bind(id).bind(status).execute(&pool).await.unwrap();
    }
    // 1: released and paid -> pruned
    let paid = payouts::create_pending(&pool, 1, 1, 900).await.unwrap().unwrap();
    sqlx::query("UPDATE payouts SET status = 'CONFIRMED' WHERE id = $1").bind(&paid.id).execute(&pool).await.unwrap();
    reviewed_pr(&pool, Some(1), 1001, 181).await;
    // 2: still open -> kept
    reviewed_pr(&pool, Some(2), 1002, 181).await;
    // 3: resolved through a dispute -> kept (disputes keep their evidence)
    disputes::create(&pool, 3, 9, "why").await.unwrap();
    reviewed_pr(&pool, Some(3), 1003, 181).await;
    // 4: refunded but its payout never confirmed -> kept
    payouts::create_pending(&pool, 4, 1, 900).await.unwrap().unwrap();
    reviewed_pr(&pool, Some(4), 1004, 181).await;
    // 5: released, but the review is inside the window -> kept
    reviewed_pr(&pool, Some(5), 1005, 179).await;
    // a PR linked to no bounty -> kept
    reviewed_pr(&pool, None, 1007, 181).await;
    // a PR linked to a closed and an open bounty -> kept
    reviewed_pr(&pool, Some(6), 1008, 181).await;
    prs::link(&pool, 1008, 2).await.unwrap();

    let cutoff = Utc::now() - Duration::days(180);
    assert_eq!(reviews::prune_closed(&pool, cutoff, 100).await.unwrap(), 1);
    let left: Vec<i64> = sqlx::query_scalar("SELECT pr_id FROM ai_reviews ORDER BY pr_id").fetch_all(&pool).await.unwrap();
    assert_eq!(left, [1002, 1003, 1004, 1005, 1007, 1008]);
    assert_eq!(reviews::prune_closed(&pool, cutoff, 100).await.unwrap(), 0, "idempotent");
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn deletion_blockers_count_open_bounties_unpaid_payouts_and_open_disputes(pool: PgPool) {
    seed_repo(&pool).await;
    let maintainer = users::upsert_github(&pool, 500, "maint", None, false).await.unwrap();
    let winner = users::upsert_github(&pool, 900, "win", None, false).await.unwrap();
    let bystander = users::upsert_github(&pool, 1, "nobody", None, false).await.unwrap();
    bounty(&pool, 4, 3, 100, 14).await; // maintainer_github_id 500
    payouts::create_pending(&pool, 4, 7, 900).await.unwrap().unwrap();
    disputes::create(&pool, 4, 900, "r").await.unwrap();

    let b = users::deletion_blockers(&pool, &maintainer).await.unwrap();
    assert_eq!((b.open_bounties, b.unpaid_payouts, b.open_disputes), (1, 0, 0));
    let b = users::deletion_blockers(&pool, &winner).await.unwrap();
    assert_eq!((b.open_bounties, b.unpaid_payouts, b.open_disputes), (0, 1, 1));
    assert!(users::deletion_blockers(&pool, &bystander).await.unwrap().is_empty());

    // a wallet-matched maintainer counts too, before the GitHub id is backfilled
    users::set_wallet(&pool, &bystander.id, "GMAINTAINER", Utc::now()).await.unwrap();
    let bystander = users::get(&pool, &bystander.id).await.unwrap().unwrap();
    assert_eq!(users::deletion_blockers(&pool, &bystander).await.unwrap().open_bounties, 1);

    // once closed and paid, nothing blocks
    sqlx::query("UPDATE bounties SET status = 'RELEASED'").execute(&pool).await.unwrap();
    sqlx::query("UPDATE payouts SET status = 'CONFIRMED'").execute(&pool).await.unwrap();
    sqlx::query("UPDATE disputes SET status = 'resolved'").execute(&pool).await.unwrap();
    for u in [&maintainer, &winner, &bystander] {
        assert!(users::deletion_blockers(&pool, u).await.unwrap().is_empty(), "{}", u.github_login);
    }
    // a failed payout on a closed bounty can no longer be paid, so it does not block either
    sqlx::query("UPDATE payouts SET status = 'FAILED'").execute(&pool).await.unwrap();
    assert!(users::deletion_blockers(&pool, &winner).await.unwrap().is_empty());
}

#[sqlx::test(migrator = "MIGRATOR")]
async fn anonymising_a_user_keeps_the_row_and_github_id(pool: PgPool) {
    let u = users::upsert_github(&pool, 42, "octocat", Some("https://a/42"), true).await.unwrap();
    users::set_wallet(&pool, &u.id, "GWALLET", Utc::now()).await.unwrap();
    let a = users::anonymise(&pool, &u.id).await.unwrap().unwrap();
    assert_eq!(a.github_login, format!("deleted-{}", &u.id[u.id.len() - 8..]));
    assert_eq!((a.github_id, a.avatar_url, a.wallet, a.wallet_linked_at, a.is_admin), (42, None, None, None, false));
    assert!(users::by_wallet(&pool, "GWALLET").await.unwrap().is_none());
    assert!(users::anonymise(&pool, "missing").await.unwrap().is_none());
}
