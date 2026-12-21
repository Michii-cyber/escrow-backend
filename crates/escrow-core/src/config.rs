//! Typed configuration. This is the only place that knows the environment's shape; it validates
//! everything up front and reports every problem at once, so a bad deploy fails at start, not at 3 a.m.
//! Variable names match the TypeScript API, so an existing `.env` keeps working.

use regex::Regex;
use serde_json::{Map, Value, json};
use std::{collections::HashMap, fmt, ops::RangeInclusive, str::FromStr};

/// Duration of a worker job lease in seconds; AI request timeouts must stay below this.
pub const JOB_LEASE_SECS: u64 = 180;

/// At this limit the recommended pool is 69 connections, inside Postgres's default `max_connections` of 100.
pub const MAX_WORKER_CONCURRENCY: usize = 32;
pub const MAX_INDEXER_INTERVAL_SECS: u64 = 3600;
/// Bounds (seconds) for the worker's periodic loops (#342). The floors keep a typo such as `0` from turning a
/// loop into a busy spin; the ceilings keep a loop from going silent for longer than the thing it guards.
pub const MIN_REMINDER_INTERVAL_SECS: u64 = 60;
pub const MAX_REMINDER_INTERVAL_SECS: u64 = 86_400;
pub const MIN_ALERT_INTERVAL_SECS: u64 = 5;
pub const MAX_ALERT_INTERVAL_SECS: u64 = 3600;
pub const MIN_MERGE_RECOVERY_INTERVAL_SECS: u64 = 30;
pub const MAX_MERGE_RECOVERY_INTERVAL_SECS: u64 = 86_400;
pub const MIN_HOUSEKEEPING_INTERVAL_SECS: u64 = 60;
pub const MAX_HOUSEKEEPING_INTERVAL_SECS: u64 = 604_800;
/// Bounds for the data retention settings (#18). A window of at least a day keeps a typo from wiping live rows;
/// the batch cap keeps one DELETE short enough not to hold locks for long.
pub const MAX_RETENTION_DAYS: u32 = 3650;
pub const MAX_RETENTION_BATCH_SIZE: u32 = 100_000;
pub const MIN_RETENTION_INTERVAL_SECS: u64 = 3600;
pub const MAX_RETENTION_INTERVAL_SECS: u64 = 604_800;
/// Just under the Stellar RPC default history retention (120,960 ledgers, about 7 days): starting at
/// exactly the window's edge would already be out of range by the time the request arrives.
pub const MAX_INDEXER_LOOKBACK_LEDGERS: u32 = 120_000;
pub const MAX_REVIEW_DEBOUNCE_SECS: u64 = 3600;
/// How long a wallet-signed transaction stays valid. Floor leaves time to open a wallet;
/// ceiling stops an operator setting a window that outlives a typical session.
pub const MIN_USER_TX_VALID_SECS: u64 = 30;
pub const MAX_USER_TX_VALID_SECS: u64 = 3600;

/// Every environment variable [`Config`] reads. Reading an unlisted name panics in debug builds, and a test
/// requires each listed name to appear in `docs/CONFIGURATION.md` and `.env.example`.
pub const ENV_VARS: &[&str] = &[
    "STELLAR_NETWORK",
    "STELLAR_RPC_URL",
    "STELLAR_NETWORK_PASSPHRASE",
    "STELLAR_RPC_TIMEOUT_SECS",
    "BOUNTY_CONTRACT_ID",
    "TOKEN_USDC_CONTRACT_ID",
    "TOKEN_XLM_CONTRACT_ID",
    "TOKEN_MIN_AMOUNT",
    "TOKEN_MAX_AMOUNT",
    "MIN_DAYS",
    "MAX_DAYS",
    "PORT",
    "LOG_LEVEL",
    "LOG_FORMAT",
    "DATABASE_URL",
    "DB_MAX_CONNECTIONS",
    "WORKER_CONCURRENCY",
    "API_PUBLIC_URL",
    "WEB_PUBLIC_URL",
    "SESSION_SECRET",
    "CSRF_SECRET",
    "GITHUB_WEBHOOK_SECRET",
    "TRUST_PROXY",
    "TRUST_PROXY_HOPS",
    "METRICS_TOKEN",
    "RATE_LIMIT_STORE",
    "GITHUB_APP_ID",
    "GITHUB_APP_SLUG",
    "GITHUB_APP_PRIVATE_KEY",
    "GITHUB_CLIENT_ID",
    "GITHUB_CLIENT_SECRET",
    "ADMIN_GITHUB_IDS",
    "ANTHROPIC_API_KEY",
    "AI_MODEL",
    "AI_TIMEOUT_SECS",
    "AI_MAX_REVIEWS_PER_PR_PER_DAY",
    "AI_MAX_REVIEWS_PER_REPO_PER_DAY",
    "AI_REPO_CONTEXT",
    "AI_PRICE_INPUT_PER_MTOK",
    "AI_PRICE_OUTPUT_PER_MTOK",
    "AI_DAILY_BUDGET_USD",
    "AI_MONTHLY_BUDGET_USD",
    "REVIEW_DEBOUNCE_SECS",
    "EXPLORER_TX_URL_TEMPLATE",
    "RELAYER_SECRET",
    "RELAYER_CHANNEL_SECRETS",
    "RELAYER_MIN_XLM_ALERT",
    "RELAYER_CONFIRM_WAIT_SECS",
    "USER_TX_VALID_SECS",
    "RELAYER_SIGNER",
    "VAULT_ADDR",
    "VAULT_TRANSIT_KEY",
    "VAULT_TOKEN",
    "VAULT_ROLE_ID",
    "VAULT_SECRET_ID",
    "TX_INCLUSION_FEE_CAP",
    "AI_MAX_DIFF_CHARS",
    "AI_MAX_PR_BODY_CHARS",
    "AI_MAX_ISSUE_CHARS",
    "AI_MAX_CONTEXT_CHARS",
    "ALERT_WEBHOOK_URL",
    "INDEXER_START_LEDGER",
    "INDEXER_INTERVAL_SECS",
    "INDEXER_LOOKBACK_LEDGERS",
    "REMINDER_INTERVAL_SECS",
    "ALERT_INTERVAL_SECS",
    "MERGE_RECOVERY_INTERVAL_SECS",
    "HOUSEKEEPING_INTERVAL_SECS",
    "RETENTION_WEBHOOK_DELIVERIES_DAYS",
    "RETENTION_DONE_JOBS_DAYS",
    "RETENTION_DEAD_JOBS_DAYS",
    "RETENTION_EXPIRED_SESSIONS_DAYS",
    "RETENTION_AI_REVIEWS_DAYS",
    "RETENTION_BATCH_SIZE",
    "RETENTION_INTERVAL_SECS",
];

/// Data retention (#18): how long finished rows are kept before `escrowd prune` and the worker's daily pass
/// delete them, and the most rows one DELETE statement may remove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// Webhook deliveries processed without error (default 30 days after receipt).
    pub webhook_deliveries_days: u32,
    /// Jobs in `done` (default 14 days after they finished).
    pub done_jobs_days: u32,
    /// Jobs in `dead` (default 90 days after they gave up).
    pub dead_jobs_days: u32,
    /// Sessions and wallet challenges (default 7 days after they expired).
    pub expired_sessions_days: u32,
    /// AI reviews of PRs whose bounties are all closed (default 180 days after the review).
    pub ai_reviews_days: u32,
    /// Rows removed per DELETE statement (default 1000).
    pub batch_size: u32,
    /// How often the worker runs the retention pass (seconds, default 86400).
    pub interval_secs: u64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            webhook_deliveries_days: 30,
            done_jobs_days: 14,
            dead_jobs_days: 90,
            expired_sessions_days: 7,
            ai_reviews_days: 180,
            batch_size: 1000,
            interval_secs: 86_400,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    Testnet,
    Mainnet,
    Local,
}

impl FromStr for Network {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        match s {
            "testnet" => Ok(Self::Testnet),
            "mainnet" => Ok(Self::Mainnet),
            "local" => Ok(Self::Local),
            _ => Err(()),
        }
    }
}

/// How log lines are written (`LOG_FORMAT`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl LogFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}

impl FromStr for LogFormat {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        match s {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err(()),
        }
    }
}

#[derive(Clone)]
pub struct GithubAppConfig {
    pub app_id: String,
    pub slug: String,
    pub private_key: String,
    pub client_id: String,
    pub client_secret: String,
}

/// Secrets never appear in `Debug` output, so a stray `{:?}` cannot leak them into logs.
impl fmt::Debug for GithubAppConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GithubAppConfig").field("app_id", &self.app_id).field("slug", &self.slug).finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Config {
    pub log_level: String,
    pub log_format: LogFormat,
    pub port: u16,
    pub database_url: String,
    pub network: Network,
    pub rpc_url: String,
    pub network_passphrase: String,
    pub contract_id: String,
    pub api_public_url: String,
    pub web_public_url: String,
    pub session_secret: String,
    pub csrf_secret: String,
    pub webhook_secret: String,
    pub github: Option<GithubAppConfig>,
    pub admin_github_ids: Vec<i64>,
    pub anthropic_api_key: Option<String>,
    pub ai_model: String,
    pub ai_timeout_secs: u64,
    pub ai_max_per_pr_per_day: u32,
    pub ai_max_per_repo_per_day: u32,
    /// `basic` lets the reviewer read a few repository files beyond the diff
    pub ai_repo_context: bool,
    /// Price in USD per million input tokens
    pub ai_price_input_per_mtok: f64,
    /// Price in USD per million output tokens
    pub ai_price_output_per_mtok: f64,
    /// Daily spend limit in USD
    pub ai_daily_budget_usd: Option<f64>,
    /// Monthly spend limit in USD
    pub ai_monthly_budget_usd: Option<f64>,
    pub explorer_tx_template: String,
    pub relayer_secret: Option<String>,
    /// extra channel accounts that source relayer releases (empty = the relayer is its own source)
    pub relayer_channel_secrets: Vec<String>,
    pub relayer_min_xlm_alert: f64,
    pub alert_webhook_url: Option<String>,
    pub token_usdc: String,
    pub token_xlm: String,
    /// per-bounty limits in whole tokens (the contract enforces its own, authoritative ones)
    pub token_min: i128,
    pub token_max: i128,
    pub min_days: u32,
    pub max_days: u32,
    /// How long a single Soroban RPC call is allowed to take, in seconds.
    /// Self-hosted and paid providers vary; operators tune this per deployment (#112).
    pub stellar_rpc_timeout_secs: u64,
    /// How long `Relayer::wait_for_tx` polls for a submitted transaction to reach a
    /// terminal state before giving up with `TxOutcome::NotFound` (#113). Also used by
    /// the restore flow when archived contract state has to be re-established first.
    pub relayer_confirm_wait_secs: u64,
    /// How long a transaction we prepare for a person's wallet stays valid (seconds).
    /// Tunable so operators can shorten the window on mainnet (#367).
    pub user_tx_valid_secs: u64,
    pub indexer_interval_secs: u64,
    pub indexer_lookback_ledgers: u32,
    /// How often refund reminders are sent (seconds, default 3600).
    pub reminder_interval_secs: u64,
    /// How often the alert checks run (seconds, default 60).
    pub alert_interval_secs: u64,
    /// How often open linked PRs are re-checked for a missed merge webhook (seconds, default 600).
    pub merge_recovery_interval_secs: u64,
    /// How often expired sessions, old jobs and stale rate-limit windows are purged (seconds, default 21600).
    pub housekeeping_interval_secs: u64,
    /// Data retention windows and batch size (#18).
    pub retention: Retention,
    pub review_debounce_secs: u64,
    /// believe `X-Forwarded-For` (only when behind a reverse proxy you control)
    pub trust_proxy: bool,
    /// number of trusted proxy hops to skip from the right of `X-Forwarded-For` (default 1)
    pub trust_proxy_hops: usize,
    /// when set, `/metrics` requires `Authorization: Bearer <token>`
    pub metrics_token: Option<String>,
    pub indexer_start_ledger: Option<u32>,
    pub db_max_connections: u32,
    pub worker_concurrency: usize,
    /// `RATE_LIMIT_STORE=postgres`: request budgets are counted in Postgres and shared by every API instance
    pub shared_rate_limits: bool,
    /// `local` (default) or `vault`: where the relayer's Ed25519 signatures come from
    pub relayer_signer: String,
    pub vault_addr: Option<String>,
    pub vault_transit_key: Option<String>,
    /// Vault token (never printed; `Debug` omits it)
    pub vault_token: Option<String>,
    /// Configuration warnings (non-fatal but should be addressed)
    pub warnings: Vec<String>,
    /// Optional AppRole credentials; used to mint a token when `vault_token` is absent
    pub vault_role_id: Option<String>,
    pub vault_secret_id: Option<String>,
    /// Cap on the transaction inclusion fee in stroops
    pub tx_inclusion_fee_cap: u32,
    /// AI prompt size limits (chars), each validated against fixed min/max bounds
    pub ai_max_diff_chars: usize,
    pub ai_max_pr_body_chars: usize,
    pub ai_max_issue_chars: usize,
    pub ai_max_context_chars: usize,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("network", &self.network)
            .field("rpc_url", &self.rpc_url)
            .field("contract_id", &self.contract_id)
            .field("port", &self.port)
            .field("github", &self.github)
            .field("relayer", &self.relayer_secret.as_ref().map(|_| "<set>"))
            .field("ai", &self.anthropic_api_key.as_ref().map(|_| "<set>"))
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct ConfigError(pub Vec<String>);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Invalid environment:")?;
        for l in &self.0 {
            writeln!(f, "  {l}")?;
        }
        Ok(())
    }
}
impl std::error::Error for ConfigError {}

struct Reader<'a> {
    env: &'a HashMap<String, String>,
    errors: Vec<String>,
    warnings: Vec<String>,
}

impl<'a> Reader<'a> {
    fn raw(&self, k: &str) -> Option<&'a str> {
        debug_assert!(ENV_VARS.contains(&k), "{k} is missing from ENV_VARS");
        self.env.get(k).map(String::as_str).map(str::trim).filter(|v| !v.is_empty())
    }
    fn required(&mut self, k: &str) -> String {
        match self.raw(k) {
            Some(v) => v.to_string(),
            None => {
                self.errors.push(format!("{k}: required"));
                String::new()
            }
        }
    }
    fn string(&self, k: &str, default: &str) -> String {
        self.raw(k).unwrap_or(default).to_string()
    }
    fn optional(&self, k: &str) -> Option<String> {
        self.raw(k).map(str::to_string)
    }
    fn number<T: FromStr>(&mut self, k: &str, default: T) -> T {
        match self.raw(k) {
            None => default,
            Some(v) => v.parse().unwrap_or_else(|_| {
                self.errors.push(format!("{k}: `{v}` is not a valid number"));
                default
            }),
        }
    }
    /// Like [`Self::number`], but the value must fall inside `range`.
    fn number_in<T: FromStr + PartialOrd + fmt::Display + Copy>(&mut self, k: &str, default: T, range: RangeInclusive<T>) -> T {
        let v = self.number(k, default);
        if range.contains(&v) {
            return v;
        }
        self.errors.push(format!("{k}: must be between {} and {}", range.start(), range.end()));
        default
    }
    /// Like [`Self::number`], but an unset variable stays `None` instead of taking a default.
    fn optional_number<T: FromStr>(&mut self, k: &str) -> Option<T> {
        let v = self.raw(k)?;
        match v.parse() {
            Ok(n) => Some(n),
            Err(_) => {
                self.errors.push(format!("{k}: `{v}` is not a valid number"));
                None
            }
        }
    }
    /// An optional spending limit. A typo must not read as "no limit", so anything that is not a
    /// finite, non-negative number is an error.
    fn optional_budget(&mut self, k: &str) -> Option<f64> {
        let v: f64 = self.optional_number(k)?;
        // `f64::from_str` accepts `nan` and `inf`, and overflows such as `1e999` become infinite
        if v.is_finite() && v >= 0.0 {
            return Some(v);
        }
        self.errors.push(format!("{k}: must be a finite number, 0 or more"));
        None
    }
    /// Two secrets with different jobs must not share a value: whoever learns one would hold both.
    /// The values are never put in the message.
    fn distinct(&mut self, (a, a_value): (&str, &str), (b, b_value): (&str, &str)) {
        if !a_value.is_empty() && a_value == b_value {
            self.errors.push(format!("{b}: must differ from {a}"));
        }
    }
    fn bounded_usize(&mut self, k: &str, default: usize, min: usize, max: usize) -> usize {
        let v: usize = self.number(k, default);
        if v < min || v > max {
            self.errors.push(format!("{k}: must be between {min} and {max}"));
            default
        } else {
            v
        }
    }
    fn url(&mut self, k: &str, default: Option<&str>) -> String {
        let v = match (self.raw(k), default) {
            (Some(v), _) => v.to_string(),
            (None, Some(d)) => d.to_string(),
            (None, None) => {
                self.errors.push(format!("{k}: required"));
                return String::new();
            }
        };
        if !(v.starts_with("http://") || v.starts_with("https://")) {
            self.errors.push(format!("{k}: must be an http(s) URL"));
        }
        v.trim_end_matches('/').to_string()
    }
    fn url_https_on_mainnet(&mut self, k: &str, default: Option<&str>, network: Network) -> String {
        let v = self.url(k, default);
        if !v.is_empty() && network == Network::Mainnet && !v.starts_with("https://") {
            self.errors.push(format!("{k}: must be https:// on mainnet"));
        }
        v
    }
    fn optional_url(&mut self, k: &str, network: Network) -> Option<String> {
        let v = self.optional(k)?;
        if !(v.starts_with("http://") || v.starts_with("https://")) {
            self.errors.push(format!("{k}: must be a valid http(s) URL"));
            return None;
        }
        if network != Network::Local && !v.starts_with("https://") {
            self.errors.push(format!("{k}: must be https:// (unless STELLAR_NETWORK=local)"));
            return None;
        }
        Some(v.trim_end_matches('/').to_string())
    }
    fn secret_min(&mut self, k: &str, min: usize) -> String {
        let v = self.required(k);
        if !v.is_empty() && v.len() < min {
            self.errors.push(format!("{k}: must be at least {min} characters"));
        }
        v
    }
    fn matches(&mut self, k: &str, re: &Regex, what: &str) -> Option<String> {
        let v = self.raw(k)?;
        if re.is_match(v) {
            Some(v.to_string())
        } else {
            self.errors.push(format!("{k}: {what}"));
            None
        }
    }
    fn warn(&mut self, msg: String) {
        self.warnings.push(msg);
    }
}

fn mask(secret: &str) -> String {
    format!("*** ({} chars)", secret.chars().count())
}

/// Shows a bare `scheme://host[:port]`. Providers put API keys in the userinfo, path or query, so a URL
/// with any of those is masked whole.
fn mask_url(url: &str) -> String {
    match url.split_once("://") {
        Some((_, rest)) if !rest.contains(['@', '/', '?', '#']) => url.to_string(),
        _ => mask(url),
    }
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_map(&std::env::vars().collect())
    }

    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let mut r = Reader { env, errors: vec![], warnings: vec![] };
        let strkey_c = Regex::new(r"^C[A-Z2-7]{55}$").unwrap();
        let strkey_s = Regex::new(r"^S[A-Z2-7]{55}$").unwrap();
        let digits_list = Regex::new(r"^\d+(,\d+)*$").unwrap();
        let digits = Regex::new(r"^\d+$").unwrap();

        let network = match r.string("STELLAR_NETWORK", "testnet").parse::<Network>() {
            Ok(n) => n,
            Err(()) => {
                r.errors.push("STELLAR_NETWORK: must be testnet, mainnet or local".into());
                Network::Testnet
            }
        };
        let contract_id = r.required("BOUNTY_CONTRACT_ID");
        if !contract_id.is_empty() && !strkey_c.is_match(&contract_id) {
            r.errors.push("BOUNTY_CONTRACT_ID: must be a Soroban contract id (C…, 56 characters)".into());
        }

        let token_usdc = r.string("TOKEN_USDC_CONTRACT_ID", "");
        let token_xlm = r.string("TOKEN_XLM_CONTRACT_ID", "");
        for (name, id) in [("TOKEN_USDC_CONTRACT_ID", &token_usdc), ("TOKEN_XLM_CONTRACT_ID", &token_xlm)] {
            if !id.is_empty() && !strkey_c.is_match(id) {
                r.errors.push(format!("{name}: must be a Soroban contract id (C…, 56 characters)"));
            }
        }

        let app_id = r.matches("GITHUB_APP_ID", &digits, "must be numeric");
        let slug = r.optional("GITHUB_APP_SLUG");
        let key = r.optional("GITHUB_APP_PRIVATE_KEY");
        if let Some(k) = &key
            && !k.contains("PRIVATE KEY")
        {
            r.errors.push("GITHUB_APP_PRIVATE_KEY: must be a PEM private key".into());
        }
        let client_id = r.optional("GITHUB_CLIENT_ID");
        let client_secret = r.optional("GITHUB_CLIENT_SECRET");
        let set = [app_id.is_some(), slug.is_some(), key.is_some(), client_id.is_some(), client_secret.is_some()];
        let github = match set.iter().filter(|x| **x).count() {
            0 => None,
            5 => Some(GithubAppConfig {
                app_id: app_id.unwrap(),
                slug: slug.unwrap(),
                private_key: key.unwrap(),
                client_id: client_id.unwrap(),
                client_secret: client_secret.unwrap(),
            }),
            _ => {
                r.errors.push("GITHUB_APP_ID: set all five GitHub App variables (APP_ID, APP_SLUG, APP_PRIVATE_KEY, CLIENT_ID, CLIENT_SECRET) or none".into());
                None
            }
        };

        let relayer_secret = r.matches("RELAYER_SECRET", &strkey_s, "must be a Stellar secret key (S…, 56 characters)");
        if network == Network::Mainnet && relayer_secret.is_some() {
            r.errors.push("RELAYER_SECRET: must not be used on mainnet; use a KMS-backed signer".into());
        }

        let relayer_channel_secrets: Vec<String> = r
            .optional("RELAYER_CHANNEL_SECRETS")
            .map(|v| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        if relayer_channel_secrets.iter().any(|s| !strkey_s.is_match(s)) {
            r.errors.push("RELAYER_CHANNEL_SECRETS: every entry must be a Stellar secret key (S…, 56 characters)".into());
        }
        if !relayer_channel_secrets.is_empty() && (relayer_secret.is_none() || network == Network::Mainnet) {
            r.errors.push("RELAYER_CHANNEL_SECRETS: needs RELAYER_SECRET, and is not supported on mainnet yet".into());
        }

        let shared_rate_limits = match r.string("RATE_LIMIT_STORE", "memory").as_str() {
            "postgres" => true,
            "memory" => false,
            _ => {
                r.errors.push("RATE_LIMIT_STORE: must be `memory` or `postgres`".into());
                false
            }
        };

        let relayer_signer = r.string("RELAYER_SIGNER", "local");
        let vault_addr = r.optional("VAULT_ADDR");
        let vault_transit_key = r.optional("VAULT_TRANSIT_KEY");
        let vault_token = r.optional("VAULT_TOKEN");
        let vault_role_id = r.optional("VAULT_ROLE_ID");
        let vault_secret_id = r.optional("VAULT_SECRET_ID");
        match relayer_signer.as_str() {
            "local" => {}
            "vault" => {
                let has_token = vault_token.is_some();
                let has_approle = vault_role_id.is_some() && vault_secret_id.is_some();
                if vault_addr.is_none() || vault_transit_key.is_none() || (!has_token && !has_approle) {
                    r.errors.push(
                        "RELAYER_SIGNER=vault: needs VAULT_ADDR, VAULT_TRANSIT_KEY and either VAULT_TOKEN or VAULT_ROLE_ID+VAULT_SECRET_ID"
                            .into(),
                    );
                }
                if vault_role_id.is_some() != vault_secret_id.is_some() {
                    r.errors.push("VAULT_ROLE_ID/VAULT_SECRET_ID: set both or neither".into());
                }
                if relayer_secret.is_some() {
                    r.errors.push("RELAYER_SIGNER=vault: remove RELAYER_SECRET, the key stays in Vault".into());
                }
            }
            _ => r.errors.push("RELAYER_SIGNER: must be `local` or `vault`".into()),
        }

        let ai_repo_context_mode = r.string("AI_REPO_CONTEXT", "off");
        let ai_repo_context = match ai_repo_context_mode.as_str() {
            "basic" => true,
            "off" => false,
            _ => {
                r.errors.push("AI_REPO_CONTEXT: must be `off` or `basic`".into());
                false
            }
        };

        let admin_github_ids = r
            .matches("ADMIN_GITHUB_IDS", &digits_list, "comma-separated numeric GitHub ids")
            .map(|v| {
                let ids: Result<Vec<i64>, _> =
                    v.split(',').map(|x| x.parse::<i64>().map_err(|_| format!("ADMIN_GITHUB_IDS: '{}' overflows i64", x))).collect();
                match ids {
                    Ok(parsed) => parsed,
                    Err(e) => {
                        r.errors.push(e);
                        vec![]
                    }
                }
            })
            .unwrap_or_default();
        let anthropic_api_key = r.optional("ANTHROPIC_API_KEY");
        if anthropic_api_key.as_deref().is_some_and(|k| k.len() < 10) {
            r.errors.push("ANTHROPIC_API_KEY: looks too short".into());
        }

        // Testnet has a well-known public RPC. Mainnet has none we would vouch for: choose a provider on purpose.
        let default_rpc = match network {
            Network::Mainnet => None,
            _ => Some("https://soroban-testnet.stellar.org"),
        };
        let default_pass = match network {
            Network::Mainnet => "Public Global Stellar Network ; September 2015",
            Network::Local => "Standalone Network ; February 2017",
            Network::Testnet => "Test SDF Network ; September 2015",
        };
        let default_explorer = match network {
            Network::Mainnet => "https://stellar.expert/explorer/public/tx/{hash}",
            _ => "https://stellar.expert/explorer/testnet/tx/{hash}",
        };

        let token_min = r.number("TOKEN_MIN_AMOUNT", 1i128);
        let token_max = r.number("TOKEN_MAX_AMOUNT", 500i128);
        if token_min < 1 || token_max < token_min {
            r.errors.push("TOKEN_MIN_AMOUNT/TOKEN_MAX_AMOUNT: need 1 <= min <= max".into());
        }
        let (min_days, max_days) = (r.number("MIN_DAYS", 1u32), r.number("MAX_DAYS", 90u32));
        if min_days < 1 || max_days < min_days {
            r.errors.push("MIN_DAYS/MAX_DAYS: need 1 <= min <= max".into());
        }
        let ai_timeout_secs = r.number("AI_TIMEOUT_SECS", 120u64);
        if ai_timeout_secs == 0 || ai_timeout_secs >= JOB_LEASE_SECS {
            r.errors.push(format!("AI_TIMEOUT_SECS: must be between 1 and {} (below the {JOB_LEASE_SECS}s job lease)", JOB_LEASE_SECS - 1));
        }

        // #112: the default (20 s) matches the old hard-coded value, so an existing deploy
        // that does not set the variable keeps its behaviour. A value of 0 is a configuration
        // mistake (reqwest treats 0 as "no timeout", which is the opposite of what people want).
        let stellar_rpc_timeout_secs = r.number("STELLAR_RPC_TIMEOUT_SECS", 20u64);
        if stellar_rpc_timeout_secs == 0 {
            r.errors.push("STELLAR_RPC_TIMEOUT_SECS: must be at least 1".into());
        }
        // #113: a submit's validity window is `RELAYER_TX_VALID_SECS` (120 s); the wait must not
        // outlast that or the relayer polls a transaction the network has already dropped.
        let relayer_confirm_wait_secs = r.number("RELAYER_CONFIRM_WAIT_SECS", 60u64);
        if relayer_confirm_wait_secs == 0 || relayer_confirm_wait_secs > 120 {
            r.errors.push("RELAYER_CONFIRM_WAIT_SECS: must be between 1 and 120 (the submitted-tx validity window)".into());
        }

        // #367: the wallet needs time to open and approve, but a very long window keeps a stale
        // transaction alive. Bound the operator's choice the same way other timings are bounded.
        let user_tx_valid_secs = r.number_in("USER_TX_VALID_SECS", 600u64, MIN_USER_TX_VALID_SECS..=MAX_USER_TX_VALID_SECS);

        let ai_price_input = r.number("AI_PRICE_INPUT_PER_MTOK", 3.0f64);
        let ai_price_output = r.number("AI_PRICE_OUTPUT_PER_MTOK", 15.0f64);
        if ai_price_input <= 0.0 || ai_price_output <= 0.0 {
            r.errors.push("AI_PRICE_INPUT_PER_MTOK and AI_PRICE_OUTPUT_PER_MTOK: must be positive".into());
        }

        // Issue #199: Warn for GITHUB_WEBHOOK_SECRET < 32 chars (deprecation path to hard error)
        let webhook_secret = r.secret_min("GITHUB_WEBHOOK_SECRET", 8);
        if !webhook_secret.is_empty() && webhook_secret.len() < 32 {
            r.warn(format!(
                "GITHUB_WEBHOOK_SECRET: {} characters is below the recommended 32. This will become a hard error in a future release. Generate a 32-byte secret.",
                webhook_secret.len()
            ));
        }

        // Issue #200: Validate ALERT_WEBHOOK_URL as proper URL, require https outside local
        let alert_webhook_url = r.optional_url("ALERT_WEBHOOK_URL", network);

        // Issue #205: Require https URLs on mainnet for public URLs
        let api_public_url = r.url_https_on_mainnet("API_PUBLIC_URL", Some("http://localhost:3001"), network);
        let web_public_url = r.url_https_on_mainnet("WEB_PUBLIC_URL", Some("http://localhost:3000"), network);

        // Issue #204: Warn about DB_MAX_CONNECTIONS too small for worker concurrency
        let db_max_connections = r.number("DB_MAX_CONNECTIONS", 10u32);
        let worker_concurrency = r.number_in("WORKER_CONCURRENCY", 4usize, 1..=MAX_WORKER_CONCURRENCY);

        // Calculate recommended minimum: API (2) + indexer (1) + relayer (1) + periodic (1) + workers (concurrency * 2 for transaction + GitHub calls)
        let recommended_min_connections = 5 + (worker_concurrency * 2);
        if (db_max_connections as usize) < recommended_min_connections {
            r.warn(format!(
                "DB_MAX_CONNECTIONS: {} is below the recommended minimum of {} for WORKER_CONCURRENCY={}. The pool may starve under load. Formula: 5 (API + indexer + relayer + periodic) + (workers × 2).",
                db_max_connections, recommended_min_connections, worker_concurrency
            ));
        }

        let log_level = r.string("LOG_LEVEL", "info");
        // Validate LOG_LEVEL against common directives. Full validation happens at runtime in init_logging.
        let is_valid_level = |s: &str| {
            const LEVELS: &[&str] = &["error", "warn", "info", "debug", "trace", "off"];
            // Simple level, e.g. "info", "debug"
            if LEVELS.contains(&s) {
                return true;
            }
            // Module-level directive, e.g. "escrow_engine=debug,info"
            s.split(',').all(|part| {
                let part = part.trim();
                if LEVELS.contains(&part) {
                    return true;
                }
                // module=level format
                if let Some((_module, level)) = part.split_once('=') { LEVELS.contains(&level.trim()) } else { false }
            })
        };
        if !log_level.is_empty() && !is_valid_level(&log_level) {
            r.errors.push(format!(
                "LOG_LEVEL: '{}' is not a valid log level (use error, warn, info, debug, trace, or module=level)",
                log_level
            ));
        }

        let log_format = r.string("LOG_FORMAT", LogFormat::Text.as_str()).parse().unwrap_or_else(|()| {
            r.errors.push("LOG_FORMAT: must be `text` or `json`".into());
            LogFormat::default()
        });

        let metrics_token = r.optional("METRICS_TOKEN");
        if network == Network::Mainnet && metrics_token.is_none() {
            r.errors.push("METRICS_TOKEN: required on mainnet (/metrics would be public)".into());
        }

        let session_secret = r.secret_min("SESSION_SECRET", 32);
        let csrf_secret = r.secret_min("CSRF_SECRET", 32);
        r.distinct(("SESSION_SECRET", &session_secret), ("CSRF_SECRET", &csrf_secret));
        r.distinct(("GITHUB_WEBHOOK_SECRET", &webhook_secret), ("METRICS_TOKEN", metrics_token.as_deref().unwrap_or_default()));

        let ai_daily_budget_usd = r.optional_budget("AI_DAILY_BUDGET_USD");
        let ai_monthly_budget_usd = r.optional_budget("AI_MONTHLY_BUDGET_USD");
        if let (Some(daily), Some(monthly)) = (ai_daily_budget_usd, ai_monthly_budget_usd)
            && monthly < daily
        {
            r.errors.push("AI_MONTHLY_BUDGET_USD: must not be smaller than AI_DAILY_BUDGET_USD".into());
        }
        let ai_max_diff_chars = r.bounded_usize("AI_MAX_DIFF_CHARS", 240_000, 10_000, 2_000_000);
        let ai_max_pr_body_chars = r.bounded_usize("AI_MAX_PR_BODY_CHARS", 4_000, 500, 50_000);
        let ai_max_issue_chars = r.bounded_usize("AI_MAX_ISSUE_CHARS", 8_000, 1_000, 100_000);
        let ai_max_context_chars = r.bounded_usize("AI_MAX_CONTEXT_CHARS", 24_000, 1_000, 200_000);

        let tx_inclusion_fee_cap = r.number("TX_INCLUSION_FEE_CAP", 10_000u32);
        if tx_inclusion_fee_cap < 100 {
            r.errors.push("TX_INCLUSION_FEE_CAP: must be at least 100 stroops".into());
        }

        let cfg = Config {
            log_level,
            log_format,
            port: r.number("PORT", 3001u16),
            database_url: r.required("DATABASE_URL"),
            network,
            rpc_url: r.url("STELLAR_RPC_URL", default_rpc),
            network_passphrase: r.string("STELLAR_NETWORK_PASSPHRASE", default_pass),
            contract_id,
            api_public_url,
            web_public_url,
            session_secret,
            csrf_secret,
            webhook_secret,
            github,
            admin_github_ids,
            anthropic_api_key,
            ai_model: r.string("AI_MODEL", "claude-sonnet-5-5"),
            ai_timeout_secs,
            ai_max_per_pr_per_day: r.number("AI_MAX_REVIEWS_PER_PR_PER_DAY", 5u32),
            ai_max_per_repo_per_day: r.number("AI_MAX_REVIEWS_PER_REPO_PER_DAY", 50u32),
            ai_repo_context,
            ai_price_input_per_mtok: ai_price_input,
            ai_price_output_per_mtok: ai_price_output,
            ai_daily_budget_usd,
            ai_monthly_budget_usd,
            explorer_tx_template: r.string("EXPLORER_TX_URL_TEMPLATE", default_explorer),
            relayer_secret,
            relayer_channel_secrets,
            relayer_min_xlm_alert: r.number("RELAYER_MIN_XLM_ALERT", 50.0f64),
            alert_webhook_url,
            token_usdc,
            token_xlm,
            token_min,
            token_max,
            min_days,
            max_days,
            stellar_rpc_timeout_secs,
            relayer_confirm_wait_secs,
            user_tx_valid_secs,
            indexer_interval_secs: r.number_in("INDEXER_INTERVAL_SECS", 5u64, 1..=MAX_INDEXER_INTERVAL_SECS),
            indexer_lookback_ledgers: r.number_in("INDEXER_LOOKBACK_LEDGERS", 1000u32, 0..=MAX_INDEXER_LOOKBACK_LEDGERS),
            reminder_interval_secs: r.number_in("REMINDER_INTERVAL_SECS", 3600u64, MIN_REMINDER_INTERVAL_SECS..=MAX_REMINDER_INTERVAL_SECS),
            alert_interval_secs: r.number_in("ALERT_INTERVAL_SECS", 60u64, MIN_ALERT_INTERVAL_SECS..=MAX_ALERT_INTERVAL_SECS),
            merge_recovery_interval_secs: r.number_in(
                "MERGE_RECOVERY_INTERVAL_SECS",
                600u64,
                MIN_MERGE_RECOVERY_INTERVAL_SECS..=MAX_MERGE_RECOVERY_INTERVAL_SECS,
            ),
            housekeeping_interval_secs: r.number_in(
                "HOUSEKEEPING_INTERVAL_SECS",
                21_600u64,
                MIN_HOUSEKEEPING_INTERVAL_SECS..=MAX_HOUSEKEEPING_INTERVAL_SECS,
            ),
            retention: {
                let d = Retention::default();
                Retention {
                    webhook_deliveries_days: r.number_in(
                        "RETENTION_WEBHOOK_DELIVERIES_DAYS",
                        d.webhook_deliveries_days,
                        1..=MAX_RETENTION_DAYS,
                    ),
                    done_jobs_days: r.number_in("RETENTION_DONE_JOBS_DAYS", d.done_jobs_days, 1..=MAX_RETENTION_DAYS),
                    dead_jobs_days: r.number_in("RETENTION_DEAD_JOBS_DAYS", d.dead_jobs_days, 1..=MAX_RETENTION_DAYS),
                    expired_sessions_days: r.number_in("RETENTION_EXPIRED_SESSIONS_DAYS", d.expired_sessions_days, 1..=MAX_RETENTION_DAYS),
                    ai_reviews_days: r.number_in("RETENTION_AI_REVIEWS_DAYS", d.ai_reviews_days, 1..=MAX_RETENTION_DAYS),
                    batch_size: r.number_in("RETENTION_BATCH_SIZE", d.batch_size, 1..=MAX_RETENTION_BATCH_SIZE),
                    interval_secs: r.number_in(
                        "RETENTION_INTERVAL_SECS",
                        d.interval_secs,
                        MIN_RETENTION_INTERVAL_SECS..=MAX_RETENTION_INTERVAL_SECS,
                    ),
                }
            },
            review_debounce_secs: r.number_in("REVIEW_DEBOUNCE_SECS", 300u64, 0..=MAX_REVIEW_DEBOUNCE_SECS),
            trust_proxy: matches!(r.raw("TRUST_PROXY"), Some("1" | "true")),
            trust_proxy_hops: {
                let hops = r.number("TRUST_PROXY_HOPS", 1usize);
                if hops == 0 {
                    r.errors.push("TRUST_PROXY_HOPS: must be at least 1".into());
                }
                hops
            },
            metrics_token,
            indexer_start_ledger: r.optional_number("INDEXER_START_LEDGER"),
            db_max_connections,
            worker_concurrency,
            shared_rate_limits,
            relayer_signer,
            vault_addr,
            vault_transit_key,
            vault_token,
            warnings: r.warnings,
            vault_role_id,
            vault_secret_id,
            tx_inclusion_fee_cap,
            ai_max_diff_chars,
            ai_max_pr_body_chars,
            ai_max_issue_chars,
            ai_max_context_chars,
        };
        if r.errors.is_empty() { Ok(cfg) } else { Err(ConfigError(r.errors)) }
    }

    /// Every field, safe to print: a secret is replaced by `***` and its length. The destructuring is
    /// exhaustive on purpose, so a new field does not compile until someone decides how to show it.
    pub fn redacted(&self) -> Map<String, Value> {
        let Self {
            log_level,
            log_format,
            port,
            database_url,
            network,
            rpc_url,
            network_passphrase,
            contract_id,
            api_public_url,
            web_public_url,
            session_secret,
            csrf_secret,
            webhook_secret,
            github,
            admin_github_ids,
            anthropic_api_key,
            ai_model,
            ai_timeout_secs,
            ai_max_per_pr_per_day,
            ai_max_per_repo_per_day,
            ai_repo_context,
            ai_price_input_per_mtok,
            ai_price_output_per_mtok,
            ai_daily_budget_usd,
            ai_monthly_budget_usd,
            explorer_tx_template,
            relayer_secret,
            relayer_channel_secrets,
            relayer_min_xlm_alert,
            alert_webhook_url,
            token_usdc,
            token_xlm,
            token_min,
            token_max,
            min_days,
            max_days,
            stellar_rpc_timeout_secs,
            relayer_confirm_wait_secs,
            user_tx_valid_secs,
            indexer_interval_secs,
            indexer_lookback_ledgers,
            reminder_interval_secs,
            alert_interval_secs,
            merge_recovery_interval_secs,
            housekeeping_interval_secs,
            retention,
            review_debounce_secs,
            trust_proxy,
            trust_proxy_hops,
            metrics_token,
            indexer_start_ledger,
            db_max_connections,
            worker_concurrency,
            shared_rate_limits,
            relayer_signer,
            vault_addr,
            vault_transit_key,
            vault_token,
            vault_role_id,
            vault_secret_id,
            tx_inclusion_fee_cap,
            ai_max_diff_chars,
            ai_max_pr_body_chars,
            ai_max_issue_chars,
            ai_max_context_chars,
            warnings,
        } = self;
        let github = github.as_ref().map(|GithubAppConfig { app_id, slug, private_key, client_id, client_secret }| {
            json!({
                "app_id": app_id,
                "slug": slug,
                "private_key": mask(private_key),
                "client_id": client_id,
                "client_secret": mask(client_secret),
            })
        });
        let secret = |v: &Option<String>| v.as_deref().map(mask);
        [
            ("log_level", json!(log_level)),
            ("log_format", json!(log_format.as_str())),
            ("port", json!(port)),
            ("database_url", json!(mask(database_url))),
            ("network", json!(format!("{network:?}").to_lowercase())),
            ("rpc_url", json!(mask_url(rpc_url))),
            ("network_passphrase", json!(network_passphrase)),
            ("contract_id", json!(contract_id)),
            ("api_public_url", json!(api_public_url)),
            ("web_public_url", json!(web_public_url)),
            ("session_secret", json!(mask(session_secret))),
            ("csrf_secret", json!(mask(csrf_secret))),
            ("webhook_secret", json!(mask(webhook_secret))),
            ("github", json!(github)),
            ("admin_github_ids", json!(admin_github_ids)),
            ("anthropic_api_key", json!(secret(anthropic_api_key))),
            ("ai_model", json!(ai_model)),
            ("ai_timeout_secs", json!(ai_timeout_secs)),
            ("ai_max_per_pr_per_day", json!(ai_max_per_pr_per_day)),
            ("ai_max_per_repo_per_day", json!(ai_max_per_repo_per_day)),
            ("ai_repo_context", json!(ai_repo_context)),
            ("ai_price_input_per_mtok", json!(ai_price_input_per_mtok)),
            ("ai_price_output_per_mtok", json!(ai_price_output_per_mtok)),
            ("ai_daily_budget_usd", json!(ai_daily_budget_usd)),
            ("ai_monthly_budget_usd", json!(ai_monthly_budget_usd)),
            ("explorer_tx_template", json!(explorer_tx_template)),
            ("relayer_secret", json!(secret(relayer_secret))),
            ("relayer_channel_secrets", json!(relayer_channel_secrets.iter().map(|s| mask(s)).collect::<Vec<_>>())),
            ("relayer_min_xlm_alert", json!(relayer_min_xlm_alert)),
            ("alert_webhook_url", json!(secret(alert_webhook_url))),
            ("token_usdc", json!(token_usdc)),
            ("token_xlm", json!(token_xlm)),
            ("token_min", json!(token_min.to_string())),
            ("token_max", json!(token_max.to_string())),
            ("min_days", json!(min_days)),
            ("max_days", json!(max_days)),
            ("stellar_rpc_timeout_secs", json!(stellar_rpc_timeout_secs)),
            ("relayer_confirm_wait_secs", json!(relayer_confirm_wait_secs)),
            ("user_tx_valid_secs", json!(user_tx_valid_secs)),
            ("indexer_interval_secs", json!(indexer_interval_secs)),
            ("indexer_lookback_ledgers", json!(indexer_lookback_ledgers)),
            ("reminder_interval_secs", json!(reminder_interval_secs)),
            ("alert_interval_secs", json!(alert_interval_secs)),
            ("merge_recovery_interval_secs", json!(merge_recovery_interval_secs)),
            ("housekeeping_interval_secs", json!(housekeeping_interval_secs)),
            (
                "retention",
                json!({
                    "webhook_deliveries_days": retention.webhook_deliveries_days,
                    "done_jobs_days": retention.done_jobs_days,
                    "dead_jobs_days": retention.dead_jobs_days,
                    "expired_sessions_days": retention.expired_sessions_days,
                    "ai_reviews_days": retention.ai_reviews_days,
                    "batch_size": retention.batch_size,
                    "interval_secs": retention.interval_secs,
                }),
            ),
            ("review_debounce_secs", json!(review_debounce_secs)),
            ("trust_proxy", json!(trust_proxy)),
            ("trust_proxy_hops", json!(trust_proxy_hops)),
            ("metrics_token", json!(secret(metrics_token))),
            ("indexer_start_ledger", json!(indexer_start_ledger)),
            ("db_max_connections", json!(db_max_connections)),
            ("worker_concurrency", json!(worker_concurrency)),
            ("shared_rate_limits", json!(shared_rate_limits)),
            ("relayer_signer", json!(relayer_signer)),
            ("vault_addr", json!(vault_addr.as_deref().map(mask_url))),
            ("vault_transit_key", json!(vault_transit_key)),
            ("vault_token", json!(secret(vault_token))),
            ("vault_role_id", json!(secret(vault_role_id))),
            ("vault_secret_id", json!(secret(vault_secret_id))),
            ("tx_inclusion_fee_cap", json!(tx_inclusion_fee_cap)),
            ("ai_max_diff_chars", json!(ai_max_diff_chars)),
            ("ai_max_pr_body_chars", json!(ai_max_pr_body_chars)),
            ("ai_max_issue_chars", json!(ai_max_issue_chars)),
            ("ai_max_context_chars", json!(ai_max_context_chars)),
            ("warnings", json!(warnings)),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
    }

    /// Whether cookies should carry the `Secure` flag (true when the public API URL is https).
    pub fn secure_cookies(&self) -> bool {
        self.api_public_url.starts_with("https://")
    }

    pub fn tokens(&self) -> crate::tokens::TokenRegistry {
        crate::tokens::TokenRegistry::from_config(self)
    }

    pub fn symbol_for(&self, token: &str) -> String {
        self.tokens().symbol_for(token)
    }

    pub fn explorer_tx(&self, hash: &str) -> String {
        self.explorer_tx_template.replace("{hash}", hash)
    }

    pub fn is_admin(&self, github_id: i64) -> bool {
        self.admin_github_ids.contains(&github_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTRACT: &str = "CCEKBPYCWKNTXIQLXJHVAF7RYGUZZ6MITA7VVJBOK5BHXUO44ELZ4F4V";

    fn base() -> HashMap<String, String> {
        [
            ("DATABASE_URL", "postgres://u:p@localhost/db"),
            ("BOUNTY_CONTRACT_ID", CONTRACT),
            ("SESSION_SECRET", "s".repeat(32).leak()),
            ("CSRF_SECRET", "c".repeat(32).leak()),
            ("GITHUB_WEBHOOK_SECRET", "whsec-1234"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
    }

    fn with(extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut m = base();
        m.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        m
    }

    fn errors(extra: &[(&str, &str)]) -> Vec<String> {
        Config::from_map(&with(extra)).map_or_else(|e| e.0, |_| vec![])
    }

    #[test]
    fn session_and_csrf_secrets_must_differ() {
        let same = "x".repeat(32);
        let found = errors(&[("SESSION_SECRET", &same), ("CSRF_SECRET", &same)]);
        assert_eq!(found, ["CSRF_SECRET: must differ from SESSION_SECRET"]);
        // surrounding whitespace is trimmed, so it cannot be used to slip past the check
        let padded = format!(" {same} ");
        assert_eq!(errors(&[("SESSION_SECRET", &same), ("CSRF_SECRET", &padded)]), found);
    }

    #[test]
    fn metrics_token_and_webhook_secret_must_differ() {
        let found = errors(&[("METRICS_TOKEN", "whsec-1234")]);
        assert_eq!(found, ["METRICS_TOKEN: must differ from GITHUB_WEBHOOK_SECRET"]);
    }

    #[test]
    fn ai_budgets_reject_unparseable_negative_and_non_finite_values() {
        for key in ["AI_DAILY_BUDGET_USD", "AI_MONTHLY_BUDGET_USD"] {
            for bad in ["5O", "$5", "-1", "-0.01", "nan", "NaN", "inf", "-infinity", "1e999"] {
                let found = errors(&[(key, bad)]);
                assert!(found.len() == 1 && found[0].starts_with(key), "{key}={bad}: {found:?}");
            }
            assert!(errors(&[(key, "0")]).is_empty(), "{key}=0 is a valid limit");
        }
    }

    #[test]
    fn ai_monthly_budget_must_not_be_below_the_daily_budget() {
        let budgets = |daily, monthly| errors(&[("AI_DAILY_BUDGET_USD", daily), ("AI_MONTHLY_BUDGET_USD", monthly)]);
        assert_eq!(budgets("10", "9.99"), ["AI_MONTHLY_BUDGET_USD: must not be smaller than AI_DAILY_BUDGET_USD"]);
        assert!(budgets("10", "10").is_empty());
    }

    #[test]
    fn log_format_is_text_or_json() {
        assert_eq!(Config::from_map(&base()).unwrap().log_format, LogFormat::Text);
        for (value, format) in [("text", LogFormat::Text), ("json", LogFormat::Json)] {
            assert_eq!(Config::from_map(&with(&[("LOG_FORMAT", value)])).unwrap().log_format, format);
        }
        for bad in ["jsno", "JSON", "pretty"] {
            assert_eq!(errors(&[("LOG_FORMAT", bad)]), ["LOG_FORMAT: must be `text` or `json`"], "{bad}");
        }
    }

    #[test]
    fn minimal_environment_gets_sane_defaults() {
        let c = Config::from_map(&base()).unwrap();
        assert_eq!(c.port, 3001);
        assert_eq!(c.network, Network::Testnet);
        assert_eq!(c.rpc_url, "https://soroban-testnet.stellar.org");
        assert_eq!(c.network_passphrase, "Test SDF Network ; September 2015");
        assert!(c.github.is_none() && c.relayer_secret.is_none());
        assert_eq!((c.min_days, c.max_days), (1, 90));
        assert!(!c.secure_cookies());
    }

    #[test]
    fn redacted_output_contains_no_secret_value() {
        let pem = format!("-----BEGIN {0} KEY-----\nLEAKpem\n-----END {0} KEY-----", "PRIVATE");
        let relayer = format!("S{}", "Q".repeat(55));
        let channel = format!("S{}", "W".repeat(55));
        let secrets = [
            ("DATABASE_URL", "postgres://u:LEAKdb@localhost/db"),
            ("STELLAR_RPC_URL", "https://rpc.example/v1/LEAKrpc"),
            ("SESSION_SECRET", "LEAKsession-0123456789012345678901"),
            ("CSRF_SECRET", "LEAKcsrf-0123456789012345678901234"),
            ("GITHUB_WEBHOOK_SECRET", "LEAKwebhook"),
            ("GITHUB_APP_PRIVATE_KEY", pem.as_str()),
            ("GITHUB_CLIENT_SECRET", "LEAKclient"),
            ("ANTHROPIC_API_KEY", "LEAKanthropic"),
            ("RELAYER_SECRET", relayer.as_str()),
            ("RELAYER_CHANNEL_SECRETS", channel.as_str()),
            ("ALERT_WEBHOOK_URL", "https://hooks.example/LEAKalert"),
            ("METRICS_TOKEN", "LEAKmetrics"),
            ("VAULT_ADDR", "https://user:LEAKvaultaddr@vault.example"),
            ("VAULT_TOKEN", "LEAKvault"),
        ];
        let mut env = with(&[("GITHUB_APP_ID", "1"), ("GITHUB_APP_SLUG", "app"), ("GITHUB_CLIENT_ID", "Iv1.abc")]);
        env.extend(secrets.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let out = Value::Object(Config::from_map(&env).unwrap().redacted()).to_string();

        for (name, value) in secrets {
            // JSON escapes newlines, so compare the escaped form
            let escaped = json!(value).to_string();
            assert!(!out.contains(escaped.trim_matches('"')), "{name} leaked: {out}");
        }
        assert!(!out.contains("LEAK"), "{out}");
        assert!(out.contains(r#""webhook_secret":"*** (11 chars)""#), "{out}");
    }

    #[test]
    fn a_bare_rpc_origin_is_shown_and_unset_secrets_are_null() {
        let out = Config::from_map(&base()).unwrap().redacted();
        assert_eq!(out["rpc_url"], "https://soroban-testnet.stellar.org");
        assert_eq!((&out["relayer_secret"], &out["github"]), (&Value::Null, &Value::Null));
    }

    fn assert_documented(file: &str, documented: impl Fn(&str) -> bool) {
        let missing: Vec<_> = ENV_VARS.iter().filter(|name| !documented(name)).collect();
        assert!(missing.is_empty(), "variables missing from {file}: {missing:?}");
    }

    #[test]
    fn every_variable_is_in_configuration_md() {
        let doc = include_str!("../../../docs/CONFIGURATION.md");
        assert_documented("docs/CONFIGURATION.md", |name| doc.contains(&format!("`{name}`")));
    }

    #[test]
    fn every_variable_is_in_env_example() {
        // an assignment line, commented out or not; a mention inside prose does not count
        let names: std::collections::HashSet<&str> = include_str!("../../../.env.example")
            .lines()
            .filter_map(|l| l.trim_start_matches(['#', ' ']).split_once('='))
            .map(|(name, _)| name)
            .collect();
        assert_documented(".env.example", |name| names.contains(name));
    }

    #[test]
    fn reports_every_problem_at_once() {
        let e = Config::from_map(&HashMap::new()).unwrap_err().to_string();
        for needle in ["DATABASE_URL", "BOUNTY_CONTRACT_ID", "SESSION_SECRET", "CSRF_SECRET", "GITHUB_WEBHOOK_SECRET"] {
            assert!(e.contains(needle), "missing {needle} in:\n{e}");
        }
    }

    #[test]
    fn github_variables_are_all_or_none() {
        let e = Config::from_map(&with(&[("GITHUB_APP_ID", "123")])).unwrap_err().to_string();
        assert!(e.contains("all five GitHub App variables"));
        let full = with(&[
            ("GITHUB_APP_ID", "123"),
            ("GITHUB_APP_SLUG", "skillescrow"),
            ("GITHUB_APP_PRIVATE_KEY", &format!("-----BEGIN RSA {0} KEY-----\nabc\n-----END RSA {0} KEY-----", "PRIVATE")),
            ("GITHUB_CLIENT_ID", "Iv1.abc"),
            ("GITHUB_CLIENT_SECRET", "secret"),
        ]);
        let c = Config::from_map(&full).unwrap();
        assert_eq!(c.github.as_ref().unwrap().slug, "skillescrow");
        // secrets stay out of Debug output
        assert!(!format!("{c:?}").contains("abc") && !format!("{c:?}").contains("secret"));
    }

    #[test]
    fn mainnet_makes_you_choose_an_rpc_provider_and_protect_metrics() {
        let e = Config::from_map(&with(&[("STELLAR_NETWORK", "mainnet")])).unwrap_err().to_string();
        assert!(e.contains("STELLAR_RPC_URL: required"), "{e}");
        assert!(e.contains("METRICS_TOKEN: required"), "{e}");
        let c = Config::from_map(&with(&[
            ("STELLAR_NETWORK", "mainnet"),
            ("STELLAR_RPC_URL", "https://rpc.example/"),
            ("API_PUBLIC_URL", "https://api.example/"),
            ("WEB_PUBLIC_URL", "https://web.example/"),
            ("METRICS_TOKEN", "metrics-secret"),
        ]))
        .unwrap();
        assert_eq!(c.rpc_url, "https://rpc.example");
        assert_eq!(c.metrics_token.as_deref(), Some("metrics-secret"));
        assert_eq!(c.network_passphrase, "Public Global Stellar Network ; September 2015");
        assert!(c.explorer_tx_template.contains("/explorer/public/"));
    }

    #[test]
    fn token_contract_ids_are_validated_when_set() {
        let defaults = Config::from_map(&base()).unwrap();
        assert!(defaults.token_usdc.is_empty() && defaults.token_xlm.is_empty());

        let ok = Config::from_map(&with(&[("TOKEN_USDC_CONTRACT_ID", CONTRACT), ("TOKEN_XLM_CONTRACT_ID", CONTRACT)])).unwrap();
        assert_eq!((ok.token_usdc.as_str(), ok.token_xlm.as_str()), (CONTRACT, CONTRACT));

        let e = Config::from_map(&with(&[("TOKEN_USDC_CONTRACT_ID", "CXLMXLMX")])).unwrap_err().to_string();
        assert!(e.contains("TOKEN_USDC_CONTRACT_ID") && !e.contains("TOKEN_XLM_CONTRACT_ID"));
    }

    #[test]
    fn token_id_errors_are_reported_with_the_others() {
        let e =
            Config::from_map(&with(&[("TOKEN_USDC_CONTRACT_ID", "bad"), ("TOKEN_XLM_CONTRACT_ID", "G123"), ("STELLAR_NETWORK", "nope")]))
                .unwrap_err()
                .to_string();
        for key in ["TOKEN_USDC_CONTRACT_ID", "TOKEN_XLM_CONTRACT_ID", "STELLAR_NETWORK"] {
            assert!(e.contains(key), "{key} missing from: {e}");
        }
    }

    #[test]
    fn relayer_secret_is_refused_on_mainnet() {
        let sk = format!("S{}", "A".repeat(55));
        assert!(Config::from_map(&with(&[("RELAYER_SECRET", &sk)])).is_ok());
        let e = Config::from_map(&with(&[("RELAYER_SECRET", &sk), ("STELLAR_NETWORK", "mainnet"), ("METRICS_TOKEN", "metrics-secret")]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("must not be used on mainnet"));
    }

    #[test]
    fn metrics_token_is_optional_off_mainnet() {
        let c = Config::from_map(&base()).unwrap();
        assert_eq!(c.metrics_token, None);
        assert!(Config::from_map(&with(&[("METRICS_TOKEN", "metrics-secret")])).unwrap().metrics_token.is_some());
        let e = Config::from_map(&with(&[("STELLAR_NETWORK", "mainnet"), ("STELLAR_RPC_URL", "https://rpc.example/")]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("METRICS_TOKEN"), "{e}");
    }

    #[test]
    fn rate_limit_store_defaults_to_memory_and_accepts_postgres() {
        assert!(!Config::from_map(&with(&[])).unwrap().shared_rate_limits);
        assert!(Config::from_map(&with(&[("RATE_LIMIT_STORE", "postgres")])).unwrap().shared_rate_limits);
        assert!(Config::from_map(&with(&[("RATE_LIMIT_STORE", "redis")])).unwrap_err().to_string().contains("RATE_LIMIT_STORE"));
    }

    #[test]
    fn vault_relayer_signer_needs_its_settings_and_no_local_key() {
        let vault = [("VAULT_ADDR", "https://vault.internal:8200"), ("VAULT_TRANSIT_KEY", "relayer"), ("VAULT_TOKEN", "s.testtoken")];
        let mut ok = vault.to_vec();
        ok.push(("RELAYER_SIGNER", "vault"));
        assert_eq!(Config::from_map(&with(&ok)).unwrap().relayer_signer, "vault");
        let e = Config::from_map(&with(&[("RELAYER_SIGNER", "vault")])).unwrap_err().to_string();
        assert!(e.contains("VAULT_ADDR"));
        assert!(Config::from_map(&with(&[("RELAYER_SIGNER", "hsm")])).unwrap_err().to_string().contains("RELAYER_SIGNER"));
    }

    #[test]
    fn vault_accepts_a_token_or_approle_credentials() {
        let base_vault = [("RELAYER_SIGNER", "vault"), ("VAULT_ADDR", "https://vault.internal:8200"), ("VAULT_TRANSIT_KEY", "relayer")];
        let with_token = [("VAULT_TOKEN", "s.testtoken")];
        assert!(Config::from_map(&with(&[base_vault.as_slice(), with_token.as_slice()].concat())).is_ok());
        let with_approle = [("VAULT_ROLE_ID", "role"), ("VAULT_SECRET_ID", "secret")];
        assert!(Config::from_map(&with(&[base_vault.as_slice(), with_approle.as_slice()].concat())).is_ok());
        let half = [("VAULT_ROLE_ID", "role")];
        let e = Config::from_map(&with(&[base_vault.as_slice(), half.as_slice()].concat())).unwrap_err().to_string();
        assert!(e.contains("VAULT_ROLE_ID") || e.contains("VAULT_TOKEN"));
        let only_role = [("VAULT_ROLE_ID", "role")];
        assert!(Config::from_map(&with(&[base_vault.as_slice(), only_role.as_slice()].concat())).is_err());
    }

    #[test]
    fn ai_size_limits_are_bounded_and_tunable() {
        let c = Config::from_map(&base()).unwrap();
        assert_eq!(c.ai_max_diff_chars, 240_000);
        assert_eq!(c.ai_max_pr_body_chars, 4_000);
        assert_eq!(c.ai_max_issue_chars, 8_000);
        assert_eq!(c.ai_max_context_chars, 24_000);
        let c = Config::from_map(&with(&[("AI_MAX_DIFF_CHARS", "20000"), ("AI_MAX_ISSUE_CHARS", "1500")])).unwrap();
        assert_eq!(c.ai_max_diff_chars, 20_000);
        assert_eq!(c.ai_max_issue_chars, 1_500);
        assert!(Config::from_map(&with(&[("AI_MAX_DIFF_CHARS", "10")])).is_err());
        assert!(Config::from_map(&with(&[("AI_MAX_DIFF_CHARS", "99999999")])).is_err());
        assert!(Config::from_map(&with(&[("AI_MAX_ISSUE_CHARS", "0")])).is_err());
    }

    #[test]
    fn tx_inclusion_fee_cap_is_bounded() {
        assert_eq!(Config::from_map(&base()).unwrap().tx_inclusion_fee_cap, 10_000);
        assert_eq!(Config::from_map(&with(&[("TX_INCLUSION_FEE_CAP", "500")])).unwrap().tx_inclusion_fee_cap, 500);
        assert!(Config::from_map(&with(&[("TX_INCLUSION_FEE_CAP", "10")])).is_err());
    }

    #[test]
    fn rejects_malformed_values() {
        assert!(Config::from_map(&with(&[("BOUNTY_CONTRACT_ID", "GABC")])).is_err());
        assert!(Config::from_map(&with(&[("SESSION_SECRET", "short")])).is_err());
        assert!(Config::from_map(&with(&[("PORT", "abc")])).is_err());
        assert!(Config::from_map(&with(&[("STELLAR_RPC_URL", "ftp://x")])).is_err());
        assert!(Config::from_map(&with(&[("STELLAR_NETWORK", "devnet")])).is_err());
        assert!(Config::from_map(&with(&[("ADMIN_GITHUB_IDS", "1,x")])).is_err());
        assert!(Config::from_map(&with(&[("TOKEN_MIN_AMOUNT", "10"), ("TOKEN_MAX_AMOUNT", "5")])).is_err());
        assert!(Config::from_map(&with(&[("AI_TIMEOUT_SECS", "0")])).is_err());
        assert!(Config::from_map(&with(&[("AI_TIMEOUT_SECS", "180")])).is_err());
        assert!(Config::from_map(&with(&[("AI_TIMEOUT_SECS", "240")])).is_err());
    }

    #[test]
    fn ai_timeout_defaults_to_120_and_accepts_values_below_lease() {
        assert_eq!(Config::from_map(&base()).unwrap().ai_timeout_secs, 120);
        assert_eq!(Config::from_map(&with(&[("AI_TIMEOUT_SECS", "45")])).unwrap().ai_timeout_secs, 45);
        assert_eq!(Config::from_map(&with(&[("AI_TIMEOUT_SECS", "179")])).unwrap().ai_timeout_secs, 179);
    }

    #[test]
    fn user_tx_valid_secs_defaults_to_600_and_bounds_the_window() {
        assert_eq!(Config::from_map(&base()).unwrap().user_tx_valid_secs, 600);
        assert_eq!(Config::from_map(&with(&[("USER_TX_VALID_SECS", "30")])).unwrap().user_tx_valid_secs, 30);
        assert_eq!(Config::from_map(&with(&[("USER_TX_VALID_SECS", "3600")])).unwrap().user_tx_valid_secs, 3600);
        for bad in ["0", "29", "3601", "abc"] {
            let e = Config::from_map(&with(&[("USER_TX_VALID_SECS", bad)])).unwrap_err().to_string();
            assert!(e.contains("USER_TX_VALID_SECS"), "USER_TX_VALID_SECS={bad}: {e}");
        }
    }

    #[test]
    fn bounded_settings_accept_their_limits_and_reject_beyond() {
        for (key, min, max) in [
            ("WORKER_CONCURRENCY", 1, MAX_WORKER_CONCURRENCY as u64),
            ("INDEXER_INTERVAL_SECS", 1, MAX_INDEXER_INTERVAL_SECS),
            ("INDEXER_LOOKBACK_LEDGERS", 0, u64::from(MAX_INDEXER_LOOKBACK_LEDGERS)),
            ("REVIEW_DEBOUNCE_SECS", 0, MAX_REVIEW_DEBOUNCE_SECS),
            ("REMINDER_INTERVAL_SECS", MIN_REMINDER_INTERVAL_SECS, MAX_REMINDER_INTERVAL_SECS),
            ("ALERT_INTERVAL_SECS", MIN_ALERT_INTERVAL_SECS, MAX_ALERT_INTERVAL_SECS),
            ("MERGE_RECOVERY_INTERVAL_SECS", MIN_MERGE_RECOVERY_INTERVAL_SECS, MAX_MERGE_RECOVERY_INTERVAL_SECS),
            ("HOUSEKEEPING_INTERVAL_SECS", MIN_HOUSEKEEPING_INTERVAL_SECS, MAX_HOUSEKEEPING_INTERVAL_SECS),
            ("RETENTION_WEBHOOK_DELIVERIES_DAYS", 1, u64::from(MAX_RETENTION_DAYS)),
            ("RETENTION_DONE_JOBS_DAYS", 1, u64::from(MAX_RETENTION_DAYS)),
            ("RETENTION_DEAD_JOBS_DAYS", 1, u64::from(MAX_RETENTION_DAYS)),
            ("RETENTION_EXPIRED_SESSIONS_DAYS", 1, u64::from(MAX_RETENTION_DAYS)),
            ("RETENTION_AI_REVIEWS_DAYS", 1, u64::from(MAX_RETENTION_DAYS)),
            ("RETENTION_BATCH_SIZE", 1, u64::from(MAX_RETENTION_BATCH_SIZE)),
            ("RETENTION_INTERVAL_SECS", MIN_RETENTION_INTERVAL_SECS, MAX_RETENTION_INTERVAL_SECS),
            ("USER_TX_VALID_SECS", MIN_USER_TX_VALID_SECS, MAX_USER_TX_VALID_SECS),
        ] {
            for ok in [min, max] {
                assert!(Config::from_map(&with(&[(key, &ok.to_string())])).is_ok(), "{key}={ok}");
            }
            let too_low = min.checked_sub(1).map(|v| v.to_string());
            for bad in too_low.into_iter().chain([(max + 1).to_string(), u64::MAX.to_string()]) {
                let e = Config::from_map(&with(&[(key, &bad)])).unwrap_err().to_string();
                assert!(e.contains(key), "{key}={bad}: {e}");
            }
        }
    }

    #[test]
    fn periodic_intervals_default_and_reject_zero() {
        let c = Config::from_map(&with(&[])).unwrap();
        assert_eq!(
            (c.reminder_interval_secs, c.alert_interval_secs, c.merge_recovery_interval_secs, c.housekeeping_interval_secs),
            (3600, 60, 600, 21_600)
        );
        for key in ["REMINDER_INTERVAL_SECS", "ALERT_INTERVAL_SECS", "MERGE_RECOVERY_INTERVAL_SECS", "HOUSEKEEPING_INTERVAL_SECS"] {
            let e = Config::from_map(&with(&[(key, "0")])).unwrap_err().to_string();
            assert!(e.contains(key), "{key}=0: {e}");
        }
    }

    #[test]
    fn retention_defaults_match_the_policy() {
        let c = Config::from_map(&with(&[])).unwrap();
        assert_eq!(c.retention, Retention::default());
        assert_eq!(
            (
                c.retention.webhook_deliveries_days,
                c.retention.done_jobs_days,
                c.retention.dead_jobs_days,
                c.retention.expired_sessions_days,
                c.retention.ai_reviews_days,
            ),
            (30, 14, 90, 7, 180)
        );
        let c = Config::from_map(&with(&[("RETENTION_DONE_JOBS_DAYS", "3"), ("RETENTION_BATCH_SIZE", "50")])).unwrap();
        assert_eq!((c.retention.done_jobs_days, c.retention.batch_size), (3, 50));
    }

    #[test]
    fn concurrency_above_the_pool_warns() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "4"), ("WORKER_CONCURRENCY", "8")])).unwrap();
        assert!(c.warnings.iter().any(|w| w.contains("DB_MAX_CONNECTIONS: 4")), "{:?}", c.warnings);
    }

    #[test]
    fn helpers() {
        let c = Config::from_map(&with(&[
            ("TOKEN_XLM_CONTRACT_ID", CONTRACT),
            ("ADMIN_GITHUB_IDS", "7,9"),
            ("API_PUBLIC_URL", "https://api.example/"),
        ]))
        .unwrap();
        assert_eq!(c.symbol_for(CONTRACT), "XLM");
        assert_eq!(c.symbol_for("CABCDEF"), "CABC…");
        assert!(c.is_admin(9) && !c.is_admin(8));
        assert!(c.secure_cookies());
        assert_eq!(c.api_public_url, "https://api.example");
        assert_eq!(c.explorer_tx("abc"), "https://stellar.expert/explorer/testnet/tx/abc");
    }

    #[test]
    fn ai_pricing_and_budget_defaults() {
        let c = Config::from_map(&base()).unwrap();
        assert_eq!(c.ai_price_input_per_mtok, 3.0);
        assert_eq!(c.ai_price_output_per_mtok, 15.0);
        assert_eq!(c.ai_daily_budget_usd, None);
        assert_eq!(c.ai_monthly_budget_usd, None);
    }

    #[test]
    fn ai_pricing_and_budget_custom() {
        let c = Config::from_map(&with(&[
            ("AI_PRICE_INPUT_PER_MTOK", "2.5"),
            ("AI_PRICE_OUTPUT_PER_MTOK", "12.5"),
            ("AI_DAILY_BUDGET_USD", "50"),
            ("AI_MONTHLY_BUDGET_USD", "1000"),
        ]))
        .unwrap();
        assert_eq!(c.ai_price_input_per_mtok, 2.5);
        assert_eq!(c.ai_price_output_per_mtok, 12.5);
        assert_eq!(c.ai_daily_budget_usd, Some(50.0));
        assert_eq!(c.ai_monthly_budget_usd, Some(1000.0));
    }

    #[test]
    fn ai_pricing_must_be_positive() {
        let e = Config::from_map(&with(&[("AI_PRICE_INPUT_PER_MTOK", "0")])).unwrap_err().to_string();
        assert!(e.contains("must be positive"));
    }

    // Issue #199: GITHUB_WEBHOOK_SECRET minimum length warning
    #[test]
    fn webhook_secret_below_32_chars_produces_warning() {
        let c = Config::from_map(&with(&[
            ("GITHUB_WEBHOOK_SECRET", "short123"),
            ("DB_MAX_CONNECTIONS", "20"), // Set high enough to avoid DB warning
        ]))
        .unwrap();
        assert_eq!(c.webhook_secret, "short123");
        assert_eq!(c.warnings.len(), 1);
        assert!(c.warnings[0].contains("GITHUB_WEBHOOK_SECRET"));
        assert!(c.warnings[0].contains("8 characters"));
        assert!(c.warnings[0].contains("recommended 32"));
        assert!(c.warnings[0].contains("future release"));
    }

    #[test]
    fn webhook_secret_at_32_chars_has_no_warning() {
        let c = Config::from_map(&with(&[("GITHUB_WEBHOOK_SECRET", &"x".repeat(32))])).unwrap();
        assert!(!c.warnings.iter().any(|w| w.contains("GITHUB_WEBHOOK_SECRET")));
    }

    #[test]
    fn webhook_secret_still_accepts_8_chars_minimum() {
        // During deprecation window, 8 chars is accepted but warned
        let c = Config::from_map(&with(&[("GITHUB_WEBHOOK_SECRET", "12345678")])).unwrap();
        assert_eq!(c.webhook_secret, "12345678");
        assert!(c.warnings.iter().any(|w| w.contains("GITHUB_WEBHOOK_SECRET")));
    }

    #[test]
    fn webhook_secret_below_8_chars_is_error() {
        let e = Config::from_map(&with(&[("GITHUB_WEBHOOK_SECRET", "short")])).unwrap_err().to_string();
        assert!(e.contains("GITHUB_WEBHOOK_SECRET"));
        assert!(e.contains("at least 8 characters"));
    }

    // Issue #200: ALERT_WEBHOOK_URL validation
    #[test]
    fn alert_webhook_url_accepts_valid_https() {
        let c = Config::from_map(&with(&[("ALERT_WEBHOOK_URL", "https://hooks.example.com/webhook")])).unwrap();
        assert_eq!(c.alert_webhook_url.as_deref(), Some("https://hooks.example.com/webhook"));
        assert!(!c.warnings.iter().any(|w| w.contains("ALERT_WEBHOOK_URL")));
    }

    #[test]
    fn alert_webhook_url_rejects_non_url() {
        let e = Config::from_map(&with(&[("ALERT_WEBHOOK_URL", "not-a-url")])).unwrap_err().to_string();
        assert!(e.contains("ALERT_WEBHOOK_URL"));
        assert!(e.contains("valid http(s) URL"));
    }

    #[test]
    fn alert_webhook_url_rejects_http_on_testnet() {
        let e = Config::from_map(&with(&[("ALERT_WEBHOOK_URL", "http://insecure.example.com/webhook"), ("STELLAR_NETWORK", "testnet")]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("ALERT_WEBHOOK_URL"));
        assert!(e.contains("must be https://"));
    }

    #[test]
    fn alert_webhook_url_accepts_http_on_local() {
        let c = Config::from_map(&with(&[("ALERT_WEBHOOK_URL", "http://localhost:8080/webhook"), ("STELLAR_NETWORK", "local")])).unwrap();
        assert_eq!(c.alert_webhook_url.as_deref(), Some("http://localhost:8080/webhook"));
    }

    #[test]
    fn alert_webhook_url_optional_when_not_set() {
        let c = Config::from_map(&base()).unwrap();
        assert_eq!(c.alert_webhook_url, None);
    }

    // Issue #205: HTTPS URLs required on mainnet
    #[test]
    fn mainnet_requires_https_api_public_url() {
        let e = Config::from_map(&with(&[
            ("STELLAR_NETWORK", "mainnet"),
            ("STELLAR_RPC_URL", "https://rpc.example/"),
            ("API_PUBLIC_URL", "http://api.example.com/"),
        ]))
        .unwrap_err()
        .to_string();
        assert!(e.contains("API_PUBLIC_URL"));
        assert!(e.contains("must be https://"));
        assert!(e.contains("mainnet"));
    }

    #[test]
    fn mainnet_requires_https_web_public_url() {
        let e = Config::from_map(&with(&[
            ("STELLAR_NETWORK", "mainnet"),
            ("STELLAR_RPC_URL", "https://rpc.example/"),
            ("API_PUBLIC_URL", "https://api.example.com/"),
            ("WEB_PUBLIC_URL", "http://web.example.com/"),
        ]))
        .unwrap_err()
        .to_string();
        assert!(e.contains("WEB_PUBLIC_URL"));
        assert!(e.contains("must be https://"));
        assert!(e.contains("mainnet"));
    }

    #[test]
    fn mainnet_accepts_https_urls() {
        let c = Config::from_map(&with(&[
            ("STELLAR_NETWORK", "mainnet"),
            ("STELLAR_RPC_URL", "https://rpc.example/"),
            ("API_PUBLIC_URL", "https://api.example.com/"),
            ("WEB_PUBLIC_URL", "https://web.example.com/"),
            ("METRICS_TOKEN", "metrics-secret"),
        ]))
        .unwrap();
        assert_eq!(c.api_public_url, "https://api.example.com");
        assert_eq!(c.web_public_url, "https://web.example.com");
        assert!(c.secure_cookies());
    }

    #[test]
    fn testnet_accepts_http_urls() {
        let c = Config::from_map(&with(&[("API_PUBLIC_URL", "http://api.test.example/"), ("WEB_PUBLIC_URL", "http://web.test.example/")]))
            .unwrap();
        assert_eq!(c.network, Network::Testnet);
        assert_eq!(c.api_public_url, "http://api.test.example");
        assert_eq!(c.web_public_url, "http://web.test.example");
    }

    #[test]
    fn local_accepts_http_urls() {
        let c = Config::from_map(&with(&[
            ("STELLAR_NETWORK", "local"),
            ("API_PUBLIC_URL", "http://localhost:3001/"),
            ("WEB_PUBLIC_URL", "http://localhost:3000/"),
        ]))
        .unwrap();
        assert_eq!(c.network, Network::Local);
        assert_eq!(c.api_public_url, "http://localhost:3001");
        assert_eq!(c.web_public_url, "http://localhost:3000");
    }

    // Issue #204: DB_MAX_CONNECTIONS warning for worker concurrency
    #[test]
    fn db_max_connections_below_recommended_produces_warning() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "10"), ("WORKER_CONCURRENCY", "4")])).unwrap();
        // Recommended = 5 + (4 * 2) = 13
        assert!(
            c.warnings.iter().any(|w| { w.contains("DB_MAX_CONNECTIONS") && w.contains("10") && w.contains("recommended minimum of 13") })
        );
    }

    #[test]
    fn db_max_connections_at_recommended_has_no_warning() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "13"), ("WORKER_CONCURRENCY", "4")])).unwrap();
        assert!(!c.warnings.iter().any(|w| w.contains("DB_MAX_CONNECTIONS")));
    }

    #[test]
    fn db_max_connections_above_recommended_has_no_warning() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "20"), ("WORKER_CONCURRENCY", "4")])).unwrap();
        assert!(!c.warnings.iter().any(|w| w.contains("DB_MAX_CONNECTIONS")));
    }

    #[test]
    fn db_max_connections_warning_scales_with_concurrency() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "10"), ("WORKER_CONCURRENCY", "8")])).unwrap();
        // Recommended = 5 + (8 * 2) = 21
        assert!(c.warnings.iter().any(|w| {
            w.contains("DB_MAX_CONNECTIONS") && w.contains("recommended minimum of 21") && w.contains("WORKER_CONCURRENCY=8")
        }));
    }

    #[test]
    fn db_max_connections_warning_includes_formula() {
        let c = Config::from_map(&with(&[("DB_MAX_CONNECTIONS", "5"), ("WORKER_CONCURRENCY", "2")])).unwrap();
        let warning = c.warnings.iter().find(|w| w.contains("DB_MAX_CONNECTIONS")).expect("should have warning");
        assert!(warning.contains("Formula"));
        assert!(warning.contains("× 2"));
    }

    #[test]
    fn multiple_warnings_accumulate() {
        let c = Config::from_map(&with(&[
            ("GITHUB_WEBHOOK_SECRET", "shortish"), // 8 chars - below 32, produces warning
            ("DB_MAX_CONNECTIONS", "5"),           // too small for default concurrency
        ]))
        .unwrap();
        assert_eq!(c.warnings.len(), 2);
        assert!(c.warnings.iter().any(|w| w.contains("GITHUB_WEBHOOK_SECRET")));
        assert!(c.warnings.iter().any(|w| w.contains("DB_MAX_CONNECTIONS")));
    }

    #[test]
    fn admin_github_ids_above_i64_max_are_rejected() {
        let overflow = format!("{}", (i64::MAX as u128) + 1);
        let e = Config::from_map(&with(&[("ADMIN_GITHUB_IDS", &overflow)])).unwrap_err().to_string();
        assert!(e.contains("ADMIN_GITHUB_IDS") && e.contains("overflows i64"), "error was: {e}");
    }

    #[test]
    fn log_level_is_validated() {
        assert!(Config::from_map(&with(&[("LOG_LEVEL", "info")])).is_ok());
        assert!(Config::from_map(&with(&[("LOG_LEVEL", "debug")])).is_ok());
        assert!(Config::from_map(&with(&[("LOG_LEVEL", "escrow_engine=debug")])).is_ok());
        let e = Config::from_map(&with(&[("LOG_LEVEL", "verbose")])).unwrap_err().to_string();
        assert!(e.contains("LOG_LEVEL") && e.contains("not a valid log level"), "error was: {e}");
    }

    #[test]
    fn indexer_start_ledger_is_optional_and_numeric() {
        assert_eq!(Config::from_map(&base()).unwrap().indexer_start_ledger, None);
        assert_eq!(Config::from_map(&with(&[("INDEXER_START_LEDGER", " 123456 ")])).unwrap().indexer_start_ledger, Some(123_456));
        // blank counts as unset, like every other variable
        assert_eq!(Config::from_map(&with(&[("INDEXER_START_LEDGER", "  ")])).unwrap().indexer_start_ledger, None);
    }

    #[test]
    fn a_non_numeric_indexer_start_ledger_is_a_config_error() {
        for bad in ["12o45", "-5", "1.5", "latest", "4294967296"] {
            let e = Config::from_map(&with(&[("INDEXER_START_LEDGER", bad)])).unwrap_err().to_string();
            assert!(e.contains(&format!("INDEXER_START_LEDGER: `{bad}` is not a valid number")), "{bad}: {e}");
        }
    }
}
