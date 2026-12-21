//! GitHub sign-in, the session, wallet linking and the signed-in user's own data.

use crate::{
    error::{ApiError, ApiResult},
    extract::{ApiJson, ClientIp},
    metrics::Metrics,
    routes::public::{EarningsQuery, earnings_page},
    session::{self, Authed, limit_key, require_user},
    state::AppState,
    wallet,
};
use axum::{
    Json,
    extract::{Extension, Query, State},
    http::{HeaderMap, HeaderValue, header},
    response::{IntoResponse, Redirect, Response},
};
use escrow_core::{
    oauth::{
        OAUTH_COOKIE, SESSION_COOKIE, StateError, clear_cookie, cookie_value, safe_next, session_cookie, start_login, state_cookie,
        verify_state,
    },
    security::csrf_token,
};
use escrow_db::{audit, bounties, sessions, users, webhooks::subscriptions};
use escrow_github::OAuthError;
use escrow_payouts::on_wallet_linked;
use serde::Deserialize;
use serde_json::json;
use std::time::Instant;

/// Per-user budget for state-changing calls: keyed by the verified user, or by address when there is
/// no signed-in user. Pass the `Authed` from `require_user`; never key off an unverified cookie.
pub fn mutation_limit(s: &AppState, user: Option<&Authed>, ip: &ClientIp, max: u32) -> ApiResult<()> {
    if s.limiter.check(&format!("m:{}", limit_key(user, &ip.0)), max, Instant::now()) {
        Ok(())
    } else {
        Metrics::inc(&s.metrics.http_rate_limited);
        Err(ApiError::rate_limited())
    }
}

fn login_not_configured() -> ApiError {
    ApiError::new(501, "login_not_configured", "GitHub sign-in is not configured on this server")
}

fn callback_url(s: &AppState) -> String {
    format!("{}/auth/callback", s.cfg.api_public_url)
}

#[derive(Deserialize)]
pub struct LoginQuery {
    next: Option<String>,
}

pub async fn login(State(s): State<AppState>, Query(q): Query<LoginQuery>) -> ApiResult<Response> {
    let login = s.login.as_ref().ok_or_else(login_not_configured)?;
    let started = start_login(login.client_id(), &callback_url(&s), &s.cfg.session_secret, q.next.as_deref(), (s.now)().timestamp_millis());
    let mut r = Redirect::to(&started.authorize_url).into_response();
    r.headers_mut().append(header::SET_COOKIE, state_cookie(&started.cookie_value, s.cfg.secure_cookies).parse().expect("cookie is ascii"));
    Ok(r)
}

#[derive(Deserialize)]
pub struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
}

pub async fn callback(State(s): State<AppState>, headers: HeaderMap, Query(q): Query<CallbackQuery>) -> ApiResult<Response> {
    let login = s.login.as_ref().ok_or_else(login_not_configured)?;
    let clear = || [(header::SET_COOKIE, clear_cookie(OAUTH_COOKIE, s.cfg.secure_cookies))];
    let fail = |status, code: &str, msg: &str| {
        let mut r = ApiError::new(status, code, msg).into_response();
        r.headers_mut().append(header::SET_COOKIE, clear_cookie(OAUTH_COOKIE, s.cfg.secure_cookies).parse().expect("ascii"));
        Ok(r)
    };

    let cookie = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()).and_then(|c| cookie_value(c, OAUTH_COOKIE));
    let (Some(cookie), Some(code), Some(state)) = (cookie, q.code.as_deref(), q.state.as_deref()) else {
        return fail(400, "bad_request", "missing login state");
    };
    let st = match verify_state(&s.cfg.session_secret, cookie, state, (s.now)().timestamp_millis()) {
        Ok(st) => st,
        Err(StateError::Expired) => return fail(400, "state_expired", "login took too long, please try again"),
        Err(StateError::Mismatch) => return fail(400, "bad_state", "login state does not match"),
        Err(StateError::Invalid) => return fail(400, "bad_state", "login state is invalid"),
    };
    let token = match login.exchange_code(code, &callback_url(&s), &st.verifier).await {
        Ok(t) => t,
        Err(OAuthError::Rejected(why)) => {
            return fail(
                400,
                "github_rejected",
                &format!("GitHub rejected the login{}", if why.is_empty() { String::new() } else { format!(" ({why})") }),
            );
        }
        Err(OAuthError::Unavailable) => return fail(502, "github_unavailable", "could not reach GitHub"),
    };
    let Ok(gh) = login.fetch_user(&token).await else {
        return fail(502, "github_unavailable", "could not read your GitHub profile");
    };
    // the admin flag follows configuration on every login, not what the browser says
    let user =
        users::upsert_github(&s.db.pool, gh.id, &gh.login, gh.avatar_url.as_deref(), s.cfg.admin_github_ids.contains(&gh.id)).await?;
    let (sid, max_age) = session::create(&s.db, &user.id, (s.now)()).await?;
    Metrics::inc(&s.metrics.logins);

    let mut r = Redirect::to(&format!("{}{}", s.cfg.web_public_url, safe_next(Some(&st.next)))).into_response();
    r.headers_mut().append(header::SET_COOKIE, session_cookie(&sid, max_age, s.cfg.secure_cookies).parse().expect("ascii"));
    for (k, v) in clear() {
        r.headers_mut().append(k, v.parse().expect("ascii"));
    }
    Ok(r)
}

pub async fn me(State(s): State<AppState>, headers: HeaderMap) -> ApiResult<Json<serde_json::Value>> {
    let a = require_user(&s, &headers, false).await?;
    Ok(Json(json!({
        "id": a.user.id, "login": a.user.github_login, "avatarUrl": a.user.avatar_url, "wallet": a.user.wallet,
        "isAdmin": a.user.is_admin, "csrfToken": csrf_token(&s.cfg.csrf_secret, &a.session_id),
    })))
}

pub async fn logout(State(s): State<AppState>, headers: HeaderMap) -> ApiResult<Response> {
    let a = require_user(&s, &headers, true).await?;
    session::destroy(&s.db, &a.session_id).await?;
    let clearing: HeaderValue = clear_cookie(SESSION_COOKIE, s.cfg.secure_cookies).parse().expect("ascii");
    Ok(([(header::SET_COOKIE, clearing)], Json(json!({ "ok": true }))).into_response())
}

#[derive(Deserialize)]
pub struct AddressBody {
    address: String,
}

pub async fn wallet_challenge(
    State(s): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
    ApiJson(b): ApiJson<AddressBody>,
) -> ApiResult<Json<wallet::Challenge>> {
    let a = require_user(&s, &headers, true).await?;
    mutation_limit(&s, Some(&a), &ip, 20)?;
    Ok(Json(wallet::create_challenge(&s.db, &a.user.id, &b.address, (s.now)()).await?))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyBody {
    challenge_id: String,
    signature: String,
}

pub async fn wallet_verify(
    State(s): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
    ApiJson(b): ApiJson<VerifyBody>,
) -> ApiResult<Json<serde_json::Value>> {
    let a = require_user(&s, &headers, true).await?;
    mutation_limit(&s, Some(&a), &ip, 20)?;
    let address = wallet::verify_challenge(&s.db, &a.user, &b.challenge_id, &b.signature, (s.now)()).await?;
    Metrics::inc(&s.metrics.wallets_linked);
    // a payout that was waiting for this wallet continues now; the link itself has already succeeded
    if let Err(e) = on_wallet_linked(&s.payouts, a.user.github_id).await {
        tracing::error!(error = %e, "could not continue pending payouts after a wallet link");
    }
    Ok(Json(json!({ "address": address })))
}

pub async fn wallet_unlink(
    State(s): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
) -> ApiResult<Json<serde_json::Value>> {
    let a = require_user(&s, &headers, true).await?;
    mutation_limit(&s, Some(&a), &ip, 20)?;
    wallet::unlink(&s.db, &a.user).await?;
    Ok(Json(json!({ "ok": true })))
}

pub async fn my_earnings(
    State(s): State<AppState>,
    headers: HeaderMap,
    q: Result<Query<EarningsQuery>, axum::extract::rejection::QueryRejection>,
) -> ApiResult<Response> {
    let a = require_user(&s, &headers, false).await?;
    let page = earnings_page(&s, a.user.github_id, false, q).await?;
    Ok(Json(json!({ "items": page.items, "nextCursor": page.next_cursor })).into_response())
}

pub async fn my_funded(State(s): State<AppState>, headers: HeaderMap) -> ApiResult<Response> {
    let a = require_user(&s, &headers, false).await?;
    // the current wallet's bounties plus any recorded against this account (e.g. funded from an earlier wallet)
    Ok(Json(bounties::by_maintainer(&s.db.pool, a.user.wallet.as_deref(), a.user.github_id).await?).into_response())
}

/// `DELETE /me` (#18): deletes the signed-in account. Needs the CSRF token and a sign-in within the last
/// [`session::RECENT_SIGN_IN_MINUTES`] minutes. Refused with `409 account_in_use` while the account has an open
/// bounty, an unpaid payout or an open dispute. Otherwise, in one transaction: unlinks the wallet, removes every
/// session, wallet challenge and webhook subscription of the account, and anonymises the user row (login
/// `deleted-<short id>`, no avatar). The row stays because payouts and disputes refer to it.
pub async fn delete_me(State(s): State<AppState>, Extension(ip): Extension<ClientIp>, headers: HeaderMap) -> ApiResult<Response> {
    let a = require_user(&s, &headers, true).await?;
    mutation_limit(&s, Some(&a), &ip, 5)?;
    if !session::signed_in_recently(&s.db, &a.session_id, (s.now)()).await? {
        return Err(ApiError::forbidden(
            "reauth_required",
            &format!("sign in again (within the last {} minutes) before deleting your account", session::RECENT_SIGN_IN_MINUTES),
        ));
    }
    let mut tx = s.db.pool.begin().await?;
    let blockers = users::deletion_blockers(&mut *tx, &a.user).await?;
    if !blockers.is_empty() {
        return Err(ApiError::conflict("account_in_use", &deletion_blocked_message(&blockers)));
    }
    subscriptions::delete_for_user(&mut *tx, a.user.github_id).await?;
    sessions::delete_challenges_for_user(&mut *tx, &a.user.id).await?;
    let revoked = sessions::delete_for_user(&mut *tx, &a.user.id).await?;
    users::anonymise(&mut *tx, &a.user.id).await?;
    audit::log(
        &mut *tx,
        &format!("user:{}", a.user.github_id),
        "user.deleted",
        &format!("user:{}", a.user.id),
        &json!({ "walletUnlinked": a.user.wallet.is_some(), "sessionsRevoked": revoked }),
    )
    .await?;
    tx.commit().await?;
    let clearing: HeaderValue = clear_cookie(SESSION_COOKIE, s.cfg.secure_cookies).parse().expect("ascii");
    Ok(([(header::SET_COOKIE, clearing)], Json(json!({ "ok": true }))).into_response())
}

/// What the person has to finish first, in words.
fn deletion_blocked_message(b: &users::DeletionBlockers) -> String {
    let mut open = Vec::new();
    if b.open_bounties > 0 {
        open.push(format!("{} open bount{} you funded", b.open_bounties, if b.open_bounties == 1 { "y" } else { "ies" }));
    }
    if b.unpaid_payouts > 0 {
        open.push(format!("{} unpaid payout{} to you", b.unpaid_payouts, if b.unpaid_payouts == 1 { "" } else { "s" }));
    }
    if b.open_disputes > 0 {
        open.push(format!("{} open dispute{} you opened", b.open_disputes, if b.open_disputes == 1 { "" } else { "s" }));
    }
    format!("your account cannot be deleted while it has {}; wait until they are closed", open.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_blocked_message_names_each_reason() {
        let m = deletion_blocked_message(&users::DeletionBlockers { open_bounties: 1, unpaid_payouts: 2, open_disputes: 0 });
        assert_eq!(
            m,
            "your account cannot be deleted while it has 1 open bounty you funded, 2 unpaid payouts to you; wait until they are closed"
        );
        let m = deletion_blocked_message(&users::DeletionBlockers { open_bounties: 0, unpaid_payouts: 0, open_disputes: 1 });
        assert!(m.contains("1 open dispute you opened"), "{m}");
    }
}
