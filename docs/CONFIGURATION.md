# Configuration

All configuration is environment variables, validated **at start-up**: a bad deploy fails immediately with every problem listed at once (try it: run `escrowd doctor` with an empty environment). A `.env` file in the working directory is loaded automatically (`ENV_FILE=/path` to use another); real environment variables always win over the file. The names match the TypeScript API, so an existing `.env` works unchanged (`REDIS_URL` is simply ignored).

Secrets never appear in logs or `Debug` output.

## Required

| Variable | Notes |
|---|---|
| `DATABASE_URL` | PostgreSQL URL. Prisma-style `?schema=public` suffixes are fine. |
| `BOUNTY_CONTRACT_ID` | The deployed escrow contract, `C…` (56 chars). |
| `SESSION_SECRET` | ≥ 32 chars. Signs the OAuth state cookie. `openssl rand -hex 32`. Must differ from `CSRF_SECRET` (see below). |
| `CSRF_SECRET` | ≥ 32 chars. Binds CSRF tokens to sessions. Must differ from `SESSION_SECRET` (see below). |
| `GITHUB_WEBHOOK_SECRET` | ≥ 8 chars (≥ 32 recommended). Must equal the secret set on the GitHub App. **Deprecation:** Secrets shorter than 32 characters produce a warning and will become a hard error in a future release. Generate with `openssl rand -hex 32`. |

**Use a different value for every secret.** Start-up fails if `CSRF_SECRET` equals `SESSION_SECRET`, or if `METRICS_TOKEN` equals `GITHUB_WEBHOOK_SECRET`. Each protects something different, so sharing a value means one leak breaks both. The CSRF token is derived from a secret that is meant to be independent of session handling, and the metrics token is sent with every scrape and stored in the monitoring system, which must not thereby be able to forge GitHub webhooks.

## Server and database

| Variable | Default | Notes |
|---|---|---|
| `PORT` | `3001` | |
| `LOG_LEVEL` | `info` | Any `tracing` filter, e.g. `info,escrow_engine=debug`. `RUST_LOG` takes precedence. |
| `LOG_FORMAT` | `text` | `text` or `json` (for log shippers); any other value is a start-up error. `doctor` prints the effective value. The container image defaults to `json`. |
| `DB_MAX_CONNECTIONS` | `10` | Maximum number of connections in the pool. **Recommendation:** Set to at least `5 + (WORKER_CONCURRENCY × 2)` to avoid starvation under load. `doctor` warns when below the recommended minimum. |
| `AUTO_MIGRATE` | `true` | Apply migrations when `serve`/`worker`/`all` start. Set `false` to run `escrowd migrate` yourself. |
| `API_PUBLIC_URL` | `http://localhost:3001` | Where browsers and GitHub reach the API. **Must be `https://` on mainnet** (enforced at start-up): it decides whether cookies are `Secure`, and is the OAuth callback base (`{API_PUBLIC_URL}/auth/callback`). Testnet and local accept `http://`. |
| `WEB_PUBLIC_URL` | `http://localhost:3000` | The web app. The only CORS origin; where sign-in returns to; used in links the bot posts. **Must be `https://` on mainnet** (enforced at start-up). Testnet and local accept `http://`. |
| `TRUST_PROXY` | off | `1`/`true` only behind a reverse proxy you control: then `X-Forwarded-For` identifies callers for rate limiting. Left off, the header is ignored, so it cannot be used to dodge limits. |
| `TRUST_PROXY_HOPS` | `1` | Number of trusted proxy hops to skip from the right of `X-Forwarded-For` when `TRUST_PROXY` is enabled (`1` when a single proxy like Caddy sits in front, `2` behind CDN + Caddy, etc.), preventing clients from spoofing the left-most entry. |
| `METRICS_TOKEN` | none (public) | When set, `/metrics` needs `Authorization: Bearer <token>`. Left unset, `/metrics` is public to anyone who can reach the API and exposes bounty, payout and job counts; `doctor` warns. **Required on mainnet** (start-up error). Must differ from `GITHUB_WEBHOOK_SECRET`. |
| `RATE_LIMIT_STORE` | `memory` | `memory` keeps request budgets per process; `postgres` shares them between API instances. |

## Stellar

| Variable | Default | Notes |
|---|---|---|
| `STELLAR_NETWORK` | `testnet` | `testnet`, `mainnet` or `local`. Sets the passphrase and explorer defaults. |
| `STELLAR_RPC_URL` | testnet: `https://soroban-testnet.stellar.org` | **Required on mainnet**: choose a provider on purpose. |
| `STELLAR_NETWORK_PASSPHRASE` | by network | Override only for `local`/custom networks. |
| `STELLAR_RPC_TIMEOUT_SECS` | `20` | How long a single Soroban RPC call may take. Raise for slower self-hosted or paid providers; lower to fail fast in dev. Must be `>= 1`. |
| `TOKEN_XLM_CONTRACT_ID`, `TOKEN_USDC_CONTRACT_ID` | empty | The token contracts bounties can be paid in. **Leave one empty to disable that token** (a non-empty value must be a `C…` 56-character contract id, or startup fails) (`/bounty … USDC` is then refused with a clear message). On testnet, the native XLM token's contract id is the Stellar Asset Contract for native; USDC needs a verified issuer's contract. |
| `TOKEN_MIN_AMOUNT`, `TOKEN_MAX_AMOUNT` | `1`, `500` | Per-bounty limits **in whole tokens**, enforced when parsing `/bounty`. The contract enforces its own (authoritative) limits too. |
| `MIN_DAYS`, `MAX_DAYS` | `1`, `90` | Allowed bounty duration. |
| `INDEXER_START_LEDGER` | none | Where a brand-new database starts reading events. Best: the contract's deployment ledger. Must be a whole number (a ledger sequence, `0`–`4294967295`); anything else, such as `12o45`, is a start-up error rather than being ignored. |
| `INDEXER_LOOKBACK_LEDGERS` | `1000` | If no start ledger: begin this many ledgers behind the tip. `0`–`120000`: just under the Stellar RPC default retention of 120,960 ledgers (about 7 days). Your provider may keep less. |
| `INDEXER_INTERVAL_SECS` | `5` | Poll interval, `1`–`3600` seconds. |
| `REMINDER_INTERVAL_SECS` | `3600` | How often refund reminders are sent, `60`–`86400` seconds. `0` is a start-up error. |
| `ALERT_INTERVAL_SECS` | `60` | How often the worker's alert checks run, `5`–`3600` seconds. `0` is a start-up error. |
| `MERGE_RECOVERY_INTERVAL_SECS` | `600` | How often open linked PRs are re-checked on GitHub for a merge whose webhook was missed, `30`–`86400` seconds. `0` is a start-up error. |
| `HOUSEKEEPING_INTERVAL_SECS` | `21600` | How often old rate-limit windows are purged, `60`–`604800` seconds. `0` is a start-up error. |
| `RETENTION_INTERVAL_SECS` | `86400` | How often the worker runs the data retention pass (#18), `3600`–`604800` seconds. `escrowd prune` runs the same pass on demand. |
| `RETENTION_WEBHOOK_DELIVERIES_DAYS` | `30` | Webhook deliveries processed without an error are deleted this many days after they arrived, `1`–`3650`. Failed and queued deliveries are kept. |
| `RETENTION_DONE_JOBS_DAYS` | `14` | Finished jobs are deleted this many days after they finished, `1`–`3650`. |
| `RETENTION_DEAD_JOBS_DAYS` | `90` | Jobs that gave up are deleted this many days after they died, `1`–`3650`. |
| `RETENTION_EXPIRED_SESSIONS_DAYS` | `7` | Sessions and wallet challenges are deleted this many days after they expired, `1`–`3650`. |
| `RETENTION_AI_REVIEWS_DAYS` | `180` | AI reviews are deleted this many days after they were made, once every bounty their PR is linked to is closed and paid and none was disputed, `1`–`3650`. |
| `RETENTION_BATCH_SIZE` | `1000` | Most rows one retention `DELETE` removes; each step repeats until a batch comes back short, `1`–`100000`. |

Job execution is also bounded: a job that runs longer than its per-kind limit (150 s for webhooks, 170 s for AI reviews, 60 s for everything else, all below the 180 s lease) is cancelled and retried with backoff as a transient failure (`job kind … timed out after …s`) instead of holding its lease until a second worker runs it again.
| `EXPLORER_TX_URL_TEMPLATE` | by network | Must contain `{hash}`. Used in "Paid …" comments. |

## GitHub App (all five, or none)

`GITHUB_APP_ID`, `GITHUB_APP_SLUG`, `GITHUB_APP_PRIVATE_KEY` (the PEM; literal `\n` accepted), `GITHUB_CLIENT_ID`, `GITHUB_CLIENT_SECRET`. Setting some but not all is a start-up error. Registration steps are in the app repo's `docs/GITHUB_APP.md`. Without these the API, indexer and read endpoints run; sign-in answers `501`, and GitHub-dependent jobs wait (retrying with backoff) until the App is configured.

| Variable | Notes |
|---|---|
| `ADMIN_GITHUB_IDS` | Comma-separated numeric GitHub user ids allowed to use the dispute/admin routes. Re-applied at every login, so removing an id revokes access at that person's next sign-in. |

## Relayer (automatic payouts)

| Variable | Default | Notes |
|---|---|---|
| `RELAYER_SECRET` | none | A funded `S…` secret key whose address is registered in the contract as the relayer. **Refused on mainnet** (start-up error): use a KMS-backed signer there. At worker start the address is compared with the contract's registered relayer; a mismatch disables automatic payouts and logs an error rather than burning attempts. |
| `RELAYER_MIN_XLM_ALERT` | `50` | Alert when the relayer's balance drops below this. |
| `RELAYER_CHANNEL_SECRETS` | none | Comma-separated `S…` keys of channel accounts that source releases, so several can be in flight. Needs `RELAYER_SECRET`; not supported on mainnet. |
| `RELAYER_SIGNER` | `local` | `local` or `vault`. `vault` requires the three `VAULT_*` variables and no `RELAYER_SECRET`. It is validated at start-up, but the worker does not use the Vault signer yet. |
| `VAULT_ADDR` | none | Vault server address, for `RELAYER_SIGNER=vault`. |
| `VAULT_TRANSIT_KEY` | none | Name of the Vault Transit key. |
| `VAULT_TOKEN` | none | Vault token. Secret. |
| `VAULT_ROLE_ID` | none | AppRole role id, used instead of `VAULT_TOKEN` to log in (`auth/approle/login`). Set together with `VAULT_SECRET_ID`. Secret. |
| `VAULT_SECRET_ID` | none | AppRole secret id. Set together with `VAULT_ROLE_ID`. Secret. |
| `TX_INCLUSION_FEE_CAP` | `10000` | Highest inclusion fee the relayer bids, in stroops. The bid follows the network's recent fee percentiles up to this cap. At least `100`. |
| `RELAYER_CONFIRM_WAIT_SECS` | `60` | How long the relayer waits for a submitted release to confirm, in seconds. Must be `1`..=`120` (the submit-validity window). Raise on congested networks; tests use a few milliseconds. |
| `USER_TX_VALID_SECS` | `600` | How long a wallet-signed transaction (fund, release, refund, …) stays valid, in seconds. Must be `30`..=`3600`. Shorten on mainnet if wallets should not leave unsigned transactions open. |
| `ALERT_WEBHOOK_URL` | none | Receives `{ "text": "SkillEscrow: …" }` for each alert (Slack-compatible), each distinct message at most once an hour. **Must be a valid `https://` URL** (except on `STELLAR_NETWORK=local` where `http://` is accepted). Validated at start-up; malformed URLs cause a configuration error. |

## AI review (optional, advisory)

Needs the GitHub App **and** a key; otherwise reviews are off. It never affects payouts.

| Variable | Default | Notes |
|---|---|---|
| `ANTHROPIC_API_KEY` | none | |
| `AI_MODEL` | `claude-sonnet-5-5` | |
| `AI_REPO_CONTEXT` | `off` | `basic` lets the reviewer read a few repository files beyond the diff. |
| `AI_TIMEOUT_SECS` | `120` | HTTP timeout for Anthropic requests in seconds. Must be between `1` and `179` (strictly below the 180 s worker job lease). |
| `AI_MAX_REVIEWS_PER_PR_PER_DAY` | `5` | Cost control. |
| `AI_MAX_REVIEWS_PER_REPO_PER_DAY` | `50` | Cost control. |
| `AI_PRICE_INPUT_PER_MTOK` | `3.0` | Cost in USD per million input tokens. Used to compute spend per review and enforce budgets. |
| `AI_PRICE_OUTPUT_PER_MTOK` | `15.0` | Cost in USD per million output tokens. Used to compute spend per review and enforce budgets. |
| `AI_DAILY_BUDGET_USD` | none | Optional daily spend limit in USD. When reached, reviews are skipped for the rest of the day and a comment is posted once per PR. A finite number, `0` or more; anything else is a start-up error. |
| `AI_MONTHLY_BUDGET_USD` | none | Optional monthly spend limit in USD. Tracked alongside daily limit. Same format, and not smaller than `AI_DAILY_BUDGET_USD` when both are set. |
| `AI_MAX_DIFF_CHARS` | `240000` | Longest PR diff sent for review, in characters; the rest is cut. `10000`–`2000000`. |
| `AI_MAX_PR_BODY_CHARS` | `4000` | Longest PR description sent for review. `500`–`50000`. |
| `AI_MAX_ISSUE_CHARS` | `8000` | Longest issue body sent for review. `1000`–`100000`. |
| `AI_MAX_CONTEXT_CHARS` | `24000` | Longest repository context sent for review. `1000`–`200000`. |
| `REVIEW_DEBOUNCE_SECS` | `300` | Quiet period after a push before reviewing, so a burst costs one review. `0`–`3600` seconds. |

## Worker

| Variable | Default | Notes |
|---|---|---|
| `WORKER_CONCURRENCY` | `4` | Jobs processed in parallel, `1`–`32`. Idle workers wake on a Postgres notification (one extra connection per worker process, outside the pool; a transaction-mode pooler does not deliver it, so jobs then wait for the 500 ms poll). **Important:** Ensure `DB_MAX_CONNECTIONS` is set to at least `5 + (WORKER_CONCURRENCY × 2)` to prevent connection pool starvation. Each worker may hold database connections during long-running operations (e.g., GitHub API calls). |

## Mainnet differences, in one place

`STELLAR_NETWORK=mainnet` makes:
- `STELLAR_RPC_URL` mandatory (choose a provider deliberately)
- `METRICS_TOKEN` mandatory (protects `/metrics` endpoint)
- `API_PUBLIC_URL` and `WEB_PUBLIC_URL` must be `https://` (enforced at start-up)
- Passphrase and explorer defaults switch to mainnet
- `RELAYER_SECRET` is refused (use KMS-backed signer)
- `doctor` fails (not warns) if security requirements aren't met
