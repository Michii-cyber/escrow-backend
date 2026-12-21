//! The `/bounty` comment commands.

use crate::{error::EngineError, ports::ReviewScheduler};
use chrono::{DateTime, Duration, Utc};
use escrow_chain::ChainReader;
use escrow_core::{
    BountyStatus, PayoutStatus, TokenRegistry,
    amounts::display,
    command::{Command, DEFAULT_DAYS, parse_command},
    security::random_b64url,
};
use escrow_db::{Db, audit, bounties, disputes, github, intents, payouts, prs};
use escrow_github::{GithubApi, payloads::IssueCommentEvent};
use std::sync::Arc;

#[derive(Clone)]
pub struct CommandDeps {
    pub db: Db,
    pub gh: Arc<dyn GithubApi>,
    /// read for the live deadline and the contract's limits
    pub chain: Arc<dyn ChainReader>,
    pub web_url: String,
    pub tokens: TokenRegistry,
    /// Per-bounty amount limits in base units.
    pub min_amount: i128,
    pub max_amount: i128,
    pub min_days: u32,
    pub max_days: u32,
    /// where `/bounty review` sends its request (absent when AI review is off)
    pub reviews: Option<Arc<dyn ReviewScheduler>>,
    pub now: fn() -> DateTime<Utc>,
}

/// Longest dispute reason kept, in characters; anything beyond it is dropped (and the user is told).
pub const MAX_DISPUTE_REASON_CHARS: usize = 2000;

const DAY_SECS: u64 = 86_400;
const WRITERS: [&str; 3] = ["admin", "maintain", "write"];
const HELP: &str = "**SkillEscrow commands**\n\
- `/bounty <amount> [USDC|XLM] [<days>d]` fund this issue, e.g. `/bounty 50 USDC 14d` (needs write access)\n\
- `/bounty extend <days>d` push back the deadline of this issue's bounty (needs write access)\n\
- `/bounty topup <amount>` raise an open bounty, e.g. `/bounty topup 25` (needs write access)\n\
- `/bounty review` request an AI review of a PR linked to a bounty (PRs only, needs write access)\n\
- `/bounty dispute <reason>` flag a problem on a bountied issue\n\
- `/bounty status` show this issue's bounty and what happens next\n\
- `/bounty help`";

/// What happened, as a short label for logs and tests. User mistakes get a friendly reply and are not errors;
/// only infrastructure failures are.
pub async fn handle_issue_comment(d: &CommandDeps, ev: &IssueCommentEvent) -> Result<String, EngineError> {
    if ev.comment.user.kind == "Bot" {
        return Ok("ignored:bot".into());
    }
    let Some(cmd) = parse_command(&ev.comment.body) else {
        return Ok("ignored:not-a-command".into());
    };
    let Some(inst) = ev.installation.as_ref().map(|i| i.id) else {
        return Ok("ignored:no-installation".into());
    };
    let repo = ev.repository.full_name.as_str();
    let number = ev.issue.number;
    let reply = |body: String| async move { d.gh.post_comment(inst, repo, number, &body).await };
    let login = ev.comment.user.login.as_str();

    match cmd {
        Command::Help => {
            reply(HELP.into()).await?;
            Ok("help".into())
        }
        Command::Error(m) => {
            reply(format!("{m}\n\n{HELP}")).await?;
            Ok("error".into())
        }
        Command::Review => {
            if ev.issue.pull_request.is_none() {
                return Ok("ignored:review-not-on-issues".into());
            }
            if !WRITERS.contains(&d.gh.get_permission(inst, repo, login).await?.as_str()) {
                reply(format!("@{login} only collaborators with write access can request a review.")).await?;
                return Ok("denied".into());
            }
            let Some(pr) = prs::find_linked_by_number(&d.db.pool, ev.repository.id, number).await? else {
                reply("This pull request is not linked to a bounty, so there is nothing to review against.".into()).await?;
                return Ok("rejected:not-linked".into());
            };
            let Some(reviews) = &d.reviews else {
                return Ok("ignored:reviews-disabled".into());
            };
            if !github::ai_reviews_enabled(&d.db.pool, ev.repository.id).await? {
                reply("AI reviews are turned off for this repository.".into()).await?;
                return Ok("ignored:repo-opted-out".into());
            }
            reviews.schedule(pr.id, std::time::Duration::ZERO, true).await.map_err(EngineError::Other)?;
            reply("Re-review queued. The review comment on this PR will be updated shortly.".into()).await?;
            Ok("review-requested".into())
        }
        Command::Extend { days } => {
            if ev.issue.pull_request.is_some() {
                reply("Deadlines are extended from the bounty's issue, not a pull request.".into()).await?;
                return Ok("rejected:pr".into());
            }
            let Some(b) = bounties::find_active_for_issue(&d.db.pool, ev.repository.id, number).await? else {
                reply("There is no active bounty on this issue.".into()).await?;
                return Ok("rejected:no-bounty".into());
            };
            if !WRITERS.contains(&d.gh.get_permission(inst, repo, login).await?.as_str()) {
                reply(format!("@{login} only collaborators with write access can extend a bounty.")).await?;
                return Ok("denied".into());
            }
            // the chain, not the database, has the current status and deadline
            let live = d.chain.get_bounty(u64::try_from(b.id).unwrap_or(0)).await?;
            if live.status != BountyStatus::Open {
                reply(format!("This bounty is {}; only an open bounty can be extended.", live.status.to_string().to_lowercase())).await?;
                return Ok("rejected:inactive".into());
            }
            let config = d.chain.get_config().await?;
            let now = u64::try_from((d.now)().timestamp()).unwrap_or(0);
            let deadline = live.deadline.saturating_add(u64::from(days) * DAY_SECS);
            if !config.allows_extension(live.deadline, deadline, now) {
                let most = now.saturating_add(config.max_duration_secs).saturating_sub(live.deadline) / DAY_SECS;
                reply(if most == 0 {
                    "The deadline is already as far out as the contract allows. Try again in a few days.".into()
                } else {
                    format!("That is past the contract's limit. Right now you can extend by at most {most} days.")
                })
                .await?;
                return Ok("rejected:duration".into());
            }
            let date = i64::try_from(deadline)
                .ok()
                .and_then(|t| DateTime::<Utc>::from_timestamp(t, 0))
                .ok_or_else(|| EngineError::Other(format!("deadline {deadline} is out of range")))?;
            reply(format!(
                "@{login}, [extend this bounty]({}/b/{}?extend={deadline}) by {days} days. The new deadline will be **{}**. The maintainer wallet has to sign it.",
                d.web_url,
                b.id,
                date.format("%Y-%m-%d %H:%M UTC")
            ))
            .await?;
            Ok("extend-link".into())
        }
        Command::Status => {
            let (label, text) = status_reply(d, ev).await?;
            reply(text).await?;
            Ok(format!("status:{label}"))
        }
        Command::Dispute { reason } => {
            let Some(b) = bounties::latest_for_issue(&d.db.pool, ev.repository.id, number).await? else {
                reply("There is no bounty on this issue.".into()).await?;
                return Ok("rejected:no-bounty".into());
            };
            let uid = ev.comment.user.id;
            let pr_author = prs::for_bounty(&d.db.pool, b.id).await?.iter().any(|p| p.author_github_id == uid);
            if b.maintainer_github_id != Some(uid) && !pr_author {
                reply("Only the maintainer or an author of a linked PR can open a dispute.".into()).await?;
                return Ok("denied".into());
            }
            if !b.status().is_active() {
                reply(format!(
                    "This bounty is already {}, so a dispute can no longer change anything on chain.",
                    b.status().as_str().to_lowercase()
                ))
                .await?;
                return Ok("rejected:inactive".into());
            }
            let truncated = reason.chars().count() > MAX_DISPUTE_REASON_CHARS;
            let reason: String = reason.chars().take(MAX_DISPUTE_REASON_CHARS).collect();
            let dsp = match disputes::create_if_none_open(&d.db.pool, b.id, uid, &reason).await? {
                disputes::NewDispute::Created(dsp) => dsp,
                disputes::NewDispute::AlreadyOpen(existing) => {
                    reply(format!(
                        "A dispute is already open on this bounty (requested {}, status: {}). A human will review that one, so there is no need to file another.",
                        existing.created_at.format("%Y-%m-%d"),
                        existing.status.replace('_', " ")
                    ))
                    .await?;
                    return Ok("rejected:dispute-open".into());
                }
            };
            audit::log(
                &d.db.pool,
                &format!("github:{uid}"),
                "dispute.requested",
                &format!("bounty:{}", b.id),
                &serde_json::json!({ "dispute": dsp.id }),
            )
            .await?;
            let mut text = format!("Dispute recorded. A human will review this within {} hours.", escrow_core::DISPUTE_RESPONSE_HOURS);
            if truncated {
                text.push_str(&format!(
                    "\n\nYour reason was longer than {MAX_DISPUTE_REASON_CHARS} characters, so it was shortened to the first {MAX_DISPUTE_REASON_CHARS}. Post any further detail in a follow-up comment."
                ));
            }
            reply(text).await?;
            Ok("dispute-requested".into())
        }
        Command::Fund { amount, token, days } => {
            if ev.issue.pull_request.is_some() {
                reply("Bounties can only be placed on issues, not pull requests.".into()).await?;
                return Ok("rejected:pr".into());
            }
            if ev.issue.state != "open" {
                reply("This issue is closed.".into()).await?;
                return Ok("rejected:closed".into());
            }
            if bounties::find_active_for_issue(&d.db.pool, ev.repository.id, number).await?.is_some() {
                reply("This issue already has an active bounty.".into()).await?;
                return Ok("rejected:active".into());
            }
            let Some(address) = d.tokens.address(token) else {
                reply(format!("{} bounties are not enabled on this deployment.", token.as_str())).await?;
                return Ok("rejected:token".into());
            };
            if amount < d.min_amount || amount > d.max_amount {
                reply(format!("Amount must be between {} and {} {}.", display(d.min_amount, 0), display(d.max_amount, 0), token.as_str()))
                    .await?;
                return Ok("rejected:amount".into());
            }
            if days < d.min_days || days > d.max_days {
                reply(format!("Duration must be between {} and {} days.", d.min_days, d.max_days)).await?;
                return Ok("rejected:duration".into());
            }
            if !WRITERS.contains(&d.gh.get_permission(inst, repo, login).await?.as_str()) {
                reply(format!("@{login} only collaborators with write access can fund a bounty.")).await?;
                return Ok("denied".into());
            }

            // Store the link first, then announce it, so a link in a comment always exists.
            let id = random_b64url::<24>();
            let expires_at = (d.now)() + Duration::hours(24);
            intents::create(
                &d.db.pool,
                &intents::NewIntent {
                    id: &id,
                    repo_id: ev.repository.id,
                    issue_number: number,
                    requested_by: ev.comment.user.id,
                    token: address,
                    amount,
                    duration_days: days as i32,
                    comment_id: 0,
                    expires_at,
                },
            )
            .await?;
            let link = format!("{}/fund/{id}", d.web_url);
            let comment_id = reply(format!(
                "**Bounty requested: {} {}**, open for {days} days.\n\n@{login}, [fund this bounty]({link}) to activate it (link valid 24 h).",
                display(amount, 2),
                token.as_str()
            ))
            .await?;
            intents::set_comment(&d.db.pool, &id, comment_id).await?;
            Ok("intent-created".into())
        }
        Command::Topup { amount } => {
            if ev.issue.pull_request.is_some() {
                reply("Bounties can only be topped up on issues, not pull requests.".into()).await?;
                return Ok("rejected:pr".into());
            }
            let Some(b) = bounties::find_active_for_issue(&d.db.pool, ev.repository.id, number).await? else {
                reply("There is no open bounty on this issue to top up.".into()).await?;
                return Ok("rejected:no-bounty".into());
            };
            if b.status != "OPEN" {
                reply("This bounty is not open, so it cannot be topped up.".into()).await?;
                return Ok("rejected:not-open".into());
            }
            if amount < d.min_amount || amount > d.max_amount {
                reply(format!("Amount must be between {} and {}.", display(d.min_amount, 0), display(d.max_amount, 0))).await?;
                return Ok("rejected:amount".into());
            }
            if !WRITERS.contains(&d.gh.get_permission(inst, repo, login).await?.as_str()) {
                reply(format!("@{login} only collaborators with write access can top up a bounty.")).await?;
                return Ok("denied".into());
            }
            let current: i128 = b.amount.parse().unwrap_or(0);
            let new_total = current.saturating_add(amount);
            if new_total > d.max_amount {
                reply(format!(
                    "A {} top-up would take the bounty to {}, above the maximum of {}.",
                    display(amount, 2),
                    display(new_total, 2),
                    display(d.max_amount, 2)
                ))
                .await?;
                return Ok("rejected:amount".into());
            }
            let remaining = d.max_amount - new_total;

            let id = random_b64url::<24>();
            let expires_at = (d.now)() + Duration::hours(24);
            intents::create(
                &d.db.pool,
                &intents::NewIntent {
                    id: &id,
                    repo_id: ev.repository.id,
                    issue_number: number,
                    requested_by: ev.comment.user.id,
                    token: &b.token,
                    amount,
                    duration_days: DEFAULT_DAYS as i32,
                    comment_id: 0,
                    expires_at,
                },
            )
            .await?;
            let link = format!("{}/fund/{id}", d.web_url);
            let comment_id = reply(format!(
                "**Top-up requested: {}**. New total if funded: {}. You can still add up to {}.\n\n@{login}, [fund this top-up]({link}) (link valid 24 h).",
                display(amount, 2),
                display(new_total, 2),
                display(remaining, 2)
            ))
            .await?;
            intents::set_comment(&d.db.pool, &id, comment_id).await?;
            Ok("topup-intent-created".into())
        }
    }
}

/// `/bounty status`: the state of this issue's bounty and the next step for whoever reads it (#412).
/// Returns a short label for logs and tests, and the reply text.
async fn status_reply(d: &CommandDeps, ev: &IssueCommentEvent) -> Result<(&'static str, String), EngineError> {
    let (repo_id, number) = (ev.repository.id, ev.issue.number);
    let web = &d.web_url;
    let issue_open = ev.issue.state == "open";

    let Some(b) = bounties::latest_for_issue(&d.db.pool, repo_id, number).await? else {
        if let Some(i) = intents::latest_open_for_issue(&d.db.pool, repo_id, number, (d.now)()).await? {
            return Ok((
                "awaiting-funding",
                format!(
                    "A bounty of **{} {}** was requested but is not funded yet. [Fund this bounty]({web}/fund/{}) to activate it (link valid until {} UTC).",
                    display(i.amount.parse().unwrap_or(0), 2),
                    d.tokens.symbol_for(&i.token),
                    i.id,
                    i.expires_at.format("%Y-%m-%d %H:%M"),
                ),
            ));
        }
        return Ok(if issue_open {
            (
                "no-bounty",
                "There is no bounty on this issue yet. A collaborator with write access can fund one with `/bounty <amount> [USDC|XLM] [<days>d]`, e.g. `/bounty 50 USDC 14d`.".into(),
            )
        } else {
            ("closed-no-bounty", "This issue is closed and has no bounty, so there is nothing to fund or claim.".into())
        });
    };

    let amount = format!("**{} {}**", display(b.amount_i128(), 2), d.tokens.symbol_for(&b.token));
    let details = format!("[Bounty details]({web}/b/{})", b.id);
    let deadline = b.deadline.format("%Y-%m-%d %H:%M");
    let payout = payouts::for_bounty(&d.db.pool, b.id).await?;

    Ok(match (b.status(), payout.as_ref().map(|p| (p.status(), p.pr_number))) {
        (BountyStatus::Open, Some((PayoutStatus::PendingWallet, pr))) => (
            "missing-wallet",
            format!(
                "PR #{pr} won this bounty ({amount}), but its author has not linked a Stellar wallet yet. [Link a wallet]({web}/me) to receive the payout. If none is linked before {deadline} UTC, the maintainer may reclaim the funds. {details}"
            ),
        ),
        (BountyStatus::Open, Some((st, pr))) => {
            ("paying", format!("PR #{pr} won this bounty ({amount}). Payout status: {}. {details}", st.label().to_lowercase()))
        }
        (BountyStatus::Open, None) if issue_open => (
            "open",
            format!(
                "This issue has an open bounty of {amount}, until {deadline} UTC. Open a pull request that closes this issue; when a maintainer merges it, the author is paid. {details}"
            ),
        ),
        (BountyStatus::Open, None) => (
            "open-issue-closed",
            format!(
                "This issue is closed but its bounty of {amount} is still funded and unpaid. Reopen the issue if work is still wanted; otherwise the maintainer can reclaim the funds after {deadline} UTC at [your bounties]({web}/me). {details}"
            ),
        ),
        (BountyStatus::Disputed, _) => (
            "disputed",
            format!(
                "This bounty ({amount}) is in dispute. A human will review it within {} hours; nothing can be paid or refunded until then. {details}",
                escrow_core::DISPUTE_RESPONSE_HOURS
            ),
        ),
        (st, _) => (
            "closed",
            format!("This bounty ({amount}) is closed: {}. There is nothing left to claim. {details}", st.label().to_lowercase()),
        ),
    })
}
