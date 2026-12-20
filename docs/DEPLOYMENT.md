# Deploying

The backend has to **stay awake**: the worker runs the indexer, the relayer loop and the job queue. Hosts that put free services to sleep when idle (Render's free web services, for example) will miss events and delay payouts, so the free options below are the ones that don't sleep. Free-tier terms change often; check each provider's current terms before you rely on one.

- [What you need](#what-you-need)
- [Free and always on: an Oracle Cloud VM + Vercel](#free-and-always-on-an-oracle-cloud-vm--vercel)
- [Any other server](#any-other-server)
- [Resource limits and log rotation](#resource-limits-and-log-rotation)
- [Without Docker](#without-docker)
- [Pointing the pieces at each other](#pointing-the-pieces-at-each-other)
- [Updating](#updating)

## What you need

| Piece | Where it runs | Notes |
|---|---|---|
| This backend (`escrowd all`) | an always-on host | ~12 MB binary; modest CPU and RAM |
| PostgreSQL | same host (compose) or managed | the only stateful piece |
| The web app | Vercel (free Hobby tier works) | it only calls this API; it can sleep freely |
| A public HTTPS hostname for the API | DNS + Caddy | GitHub must reach `POST /github/webhooks`; browsers need https for `Secure` cookies |

Redis is **not** needed.

## Free and always on: an Oracle Cloud VM + Vercel

Oracle's "Always Free" tier includes ARM virtual machines that never sleep. It requires a card for identity verification and is not charged while you stay within the free resources.

**1. Create the VM.** Ubuntu 22.04/24.04, Ampere A1 (ARM), 1–2 OCPU and 6–12 GB RAM is plenty. Open ports **80 and 443** in the VCN security list (and `ufw allow 80,443/tcp` if the host firewall is on). Keep SSH restricted to your address.

**2. Get a hostname.** Any domain you own, or a free one (for example DuckDNS: `yourname.duckdns.org`). Point an **A record at the VM's public IP**.

**3. Install Docker.**
```bash
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER && newgrp docker
```

**4. Get the code and configure it.**
```bash
git clone https://github.com/Soroban-escrow/escrow-backend.git && cd escrow-backend
git checkout rust-backend
cp .env.example .env
```
Edit `.env`:
```bash
POSTGRES_PASSWORD=$(openssl rand -hex 24)     # compose uses this for the database
API_DOMAIN=api.yourname.duckdns.org
API_PUBLIC_URL=https://api.yourname.duckdns.org
WEB_PUBLIC_URL=https://your-app.vercel.app
SESSION_SECRET=…   CSRF_SECRET=…   GITHUB_WEBHOOK_SECRET=…       # openssl rand -hex 32 each
BOUNTY_CONTRACT_ID=C…                                           # from escrow-contracts/deployments/
TOKEN_XLM_CONTRACT_ID=…                                         # and TOKEN_USDC_CONTRACT_ID if you have one
INDEXER_START_LEDGER=…                                          # the contract's deployment ledger
GITHUB_APP_ID=… GITHUB_APP_SLUG=… GITHUB_APP_PRIVATE_KEY=… GITHUB_CLIENT_ID=… GITHUB_CLIENT_SECRET=…
ADMIN_GITHUB_IDS=…
RELAYER_SECRET=…                                                # testnet only
```
`DATABASE_URL` is set by compose for the `app` service; you don't need it in `.env`.

### Vault-backed relayer signatures

On mainnet (or whenever you prefer the key to stay in HashiCorp Vault), set `RELAYER_SIGNER=vault` and:

```bash
VAULT_ADDR=https://vault.internal:8200
VAULT_TRANSIT_KEY=relayer
VAULT_TOKEN=s.…            # or AppRole instead:
VAULT_ROLE_ID=…
VAULT_SECRET_ID=…
TX_INCLUSION_FEE_CAP=10000 # stroops; cap on the inclusion fee bid
```

The Vault token is renewed automatically before it expires via `auth/token/renew-self`. A failed renewal is logged as an alert (`vault token renewal failed`); fix the token or AppRole credentials and restart the worker if signatures start failing. When `VAULT_ROLE_ID`/`VAULT_SECRET_ID` are set, the signer can also mint a fresh token with `auth/approle/login`.

**5. Start it.**
```bash
docker compose up -d --build
docker compose logs -f app            # "API listening", "worker running", "relayer on"
docker compose exec app escrowd doctor
```
Caddy obtains the TLS certificate automatically on first request to `https://$API_DOMAIN` (ports 80/443 must be reachable and the DNS record must resolve to the VM).

**6. Tell GitHub where the API is.** In the GitHub App's settings: webhook URL `https://$API_DOMAIN/github/webhooks`, the same webhook secret, and the callback URL `https://$API_DOMAIN/auth/callback`. Use GitHub's "Recent deliveries" page to redeliver and watch the worker pick them up.

> **Which webhook events to subscribe to.** The backend only handles the events listed below. Subscribing to more is harmless — the receiver drops them with a 202 before writing to the queue (#127) — but subscribing to fewer means commands and bounty cards stop working. Pick exactly these:
>
> * **Installation** — the App's install/uninstall and `installation_repositories` events.
> * **Repository** — renames and transfers of repos the App is installed on.
> * **Issue comments** — the `/bounty …` commands live here.
> * **Pull requests** — opened/closed/merged events link PRs to bounties.
> * **Issues** — edits, closes/reopens, transfers and deletions refresh or alert on bounty cards.
>
> (Internally this is the `HANDLED_WEBHOOK_EVENTS` list in `escrow-engine::dispatch`. The receiver cross-checks it on every delivery, so adding a handler also updates the queue filter.)

**7. Deploy the web app to Vercel** (from the `escrow-app` repo, root `apps/web`). Set `API_INTERNAL_URL=https://$API_DOMAIN` **at build time** (Next bakes its rewrites at build), plus the `NEXT_PUBLIC_*` variables from that repo's README.

**8. Keep it healthy for free.** Point a free uptime monitor (UptimeRobot, Better Stack) at `https://$API_DOMAIN/health`: it returns `503` when the database or RPC is down or the indexer is behind. Set `ALERT_WEBHOOK_URL` to a Slack/Discord webhook for the worker's own alerts. Schedule database backups (see the runbook).

## Any other server

The same `docker compose` flow works on any Linux host with Docker (a small VPS from any provider). Hosted platforms that run a container and a managed Postgres also work (Fly.io, Railway, a managed Kubernetes): run **one** instance of `escrowd all`, or one `escrowd serve` plus exactly one `escrowd worker`; give it `DATABASE_URL`; expose `PORT`; put it behind HTTPS and set `TRUST_PROXY=1`. They are cheap but not free, and are the right choice when you outgrow one VM.

If you scale the API (`escrowd serve` ×N) that is fine: sessions, deliveries and jobs live in Postgres. Run **one** worker that holds `RELAYER_SECRET` (the relayer assumes a single signing account); additional workers without the secret can still process the job queue.

## PostgreSQL requirements and sizing

**Version.** PostgreSQL **15 or newer**. CI and `docker-compose.yml` run 18, and the test suite also passes on 16. The schema needs nothing newer than 11, but 14 and older are past community end of life. Managed Postgres (RDS, Cloud SQL, Neon, Supabase and similar) works.

**Extensions.** None. The migrations in `crates/escrow-db/migrations` use only built-in features: B-tree indexes, `CHECK` constraints, `jsonb`, `ON CONFLICT`, `LISTEN/NOTIFY` and advisory locks. There are no trigram (`pg_trgm`), `uuid-ossp`, `pgcrypto` or other `CREATE EXTENSION` statements. `SELECT extname FROM pg_extension` on a migrated database lists only `plpgsql`.

**Privileges.** `escrowd` runs migrations on startup, so the role in `DATABASE_URL` must own the database, or hold `CREATE` on it and on the `public` schema. It does not need `CREATE EXTENSION`, superuser or `CREATEDB`. Only the test suite needs `CREATEDB`, because `#[sqlx::test]` creates a throwaway database per test.

**Connection pooling.** The indexer and the relayer elect a leader with *session* advisory locks, and idle workers wake on `LISTEN`. Connect directly, or through a pooler in **session** mode. With PgBouncer in transaction mode, leader election is unreliable and jobs wait for the 500 ms poll.

**Pool size (`DB_MAX_CONNECTIONS`, per process).** `doctor` warns below `5 + 2 × WORKER_CONCURRENCY`. Starting points:

| Process | Holds | Start with |
|---|---|---|
| `escrowd serve` (each replica) | request handlers only | `10` (default) |
| `escrowd worker`, `WORKER_CONCURRENCY=4` | 2 per job worker, indexer and relayer leader locks (1 each, held), periodic tasks | `13`, plus 1 `LISTEN` connection outside the pool |
| `escrowd all`, `WORKER_CONCURRENCY=4` | both of the above | `16`, plus 1 `LISTEN` connection |

The server's `max_connections` (default 100) must cover the sum across processes, plus room for migrations and your own `psql`. For example, 3 × `serve` at 10 plus one `worker` at 13+1 needs 44.

**Size.** Data grows slowly. Rows are written per bounty, PR, webhook delivery and job, and finished jobs are purged by the worker's housekeeping. A 1 vCPU / 1 GB instance with 10 GB of storage is plenty to start. The compose file caps Postgres at 512 MB of RAM.

## Resource limits and log rotation

`docker-compose.yml` sets both log rotation and memory limits on every service so a small single-host VM cannot fill its disk or let a runaway container OOM-kill Postgres:

| Service | Default `mem_limit` | Log rotation (`json-file`) |
|---|---|---|
| `db` | `512m` | `max-size: 10m`, `max-file: 3` (≤ 30 MB) |
| `app` | `256m` | `max-size: 10m`, `max-file: 3` (≤ 30 MB) |
| `caddy` | `128m` | `max-size: 10m`, `max-file: 3` (≤ 30 MB) |

To adjust these on a larger host without creating merge conflicts on `git pull`, create a `docker-compose.override.yml` alongside `docker-compose.yml` (Docker Compose merges it automatically):

```yaml
services:
  db:
    mem_limit: 2g
  app:
    mem_limit: 512m
    logging:
      driver: json-file
      options:
        max-size: "50m"
        max-file: "5"
```

Apply changes with `docker compose up -d`.

## Load testing

`scripts/loadtest/` measures how many requests per second the public read endpoints sustain:
`GET /bounties` (list, with a mix of sorts and filters) and `GET /bounties/{id}` (detail), split
60/40 the way the web app browses and then polls a bounty.

**Target:** p95 under **200 ms** for list and under **100 ms** for detail, with under 1% errors and no
dropped requests. The script's k6 thresholds enforce it, so a run that misses it exits non-zero.

```bash
# 1. A throwaway database, migrated and seeded (the seed refuses a database that already has bounties)
DATABASE_URL=postgres://.../loadtest escrowd migrate
psql postgres://.../loadtest -v ON_ERROR_STOP=1 -f scripts/loadtest/seed.sql

# 2. The API on that database. TRUST_PROXY=1 lets the script's random X-Forwarded-For spread requests
#    over many addresses; without it the per-address limit (300/min) answers 429 almost at once.
DATABASE_URL=postgres://.../loadtest TRUST_PROXY=1 PORT=3901 LOG_LEVEL=warn escrowd serve

# 3. The load (RATE in requests per second, DURATION, BASE_URL)
k6 run -e BASE_URL=http://localhost:3901 -e RATE=100 -e DURATION=60s scripts/loadtest/public-read.js
```

The seed is 20 repositories, 10 000 bounties (70% open), 20 000 linked PRs each with an AI review, and
1 000 confirmed payouts.

### Reference results

Machine: a 2016 laptop, Intel Core i5-6300U (2 cores / 4 threads, 2.4 GHz), 8 GB RAM. The release
build of `escrowd serve`, PostgreSQL 18 (Docker, default settings) and k6 all ran on that one machine,
alongside a desktop session, so they competed for the same CPU. Default `DB_MAX_CONNECTIONS=10` unless
noted. 30 s runs (60 s for the 200 rps row), commit `b629db5`, December 2026.

| Offered rate | Served | List p95 | Detail p95 | Errors | Dropped | Meets target |
|---|---|---|---|---|---|---|
| 50 rps | 50 rps | 105 ms | 74 ms | 0% | 0 | yes |
| 100 rps | 100 rps | 80 ms | 84 ms | 0% | 0 | **yes** |
| 125 rps | 120 rps | 355 ms | 913 ms | 0% | 63 | no |
| 150 rps, `DB_MAX_CONNECTIONS=20` | 148 rps | 316 ms | 778 ms | 0% | 63 | no |
| 200 rps | 172 rps | 1.22 s | 4.85 s | 0% | 1 403 | no |

With no load, a single detail request takes about 25 ms and a list request about 45 ms. **About 100 rps
is the baseline** for a small instance. Past that, requests queue: a detail is about six sequential
queries, so the connection pool and the CPU saturate first, and latency climbs while the error rate
stays at zero. A larger pool alone helps little when Postgres shares the CPU. Give Postgres its own
cores, or add `escrowd serve` replicas (see "Any other server"), before raising `DB_MAX_CONNECTIONS`.
Rerun the script on your own hardware before trusting these numbers for capacity planning.

## Without Docker

```bash
cargo build --release --locked -p escrowd           # ~12 MB binary at target/release/escrowd
sudo install target/release/escrowd /usr/local/bin/
```
A minimal systemd unit:
```ini
# /etc/systemd/system/escrowd.service
[Unit]
Description=SkillEscrow backend
After=network-online.target postgresql.service
Wants=network-online.target

[Service]
User=escrow
EnvironmentFile=/etc/escrowd/env       # chmod 600; the same variables as .env
ExecStart=/usr/local/bin/escrowd all
Restart=always
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```
Put Caddy or nginx in front for HTTPS and set `TRUST_PROXY=1`.

## Pointing the pieces at each other

```
GitHub App  ── webhook ──▶  https://API/github/webhooks
GitHub App  ── OAuth cb ─▶  https://API/auth/callback        (= API_PUBLIC_URL + /auth/callback)
Web app     ── API_INTERNAL_URL ─▶ https://API               (build time)
API         ── CORS allows ──▶ WEB_PUBLIC_URL only
Bot comments link to ─────▶ WEB_PUBLIC_URL/fund/<id>, /me, /b/<id>
```

## Published image

Pushing a tag that starts with `v` runs `.github/workflows/release.yml`, which builds the `Dockerfile` and publishes it to GitHub Container Registry:

| | |
|---|---|
| Image | `ghcr.io/soroban-escrow/escrow-backend` |
| Tags | `X.Y.Z`, `X.Y`, `X` and `latest` for a release tag `vX.Y.Z`. A pre-release tag such as `v1.2.3-rc.1` publishes only `1.2.3-rc.1`. |
| SBOM and provenance | Attached to the image as OCI attestations (`docker buildx imagetools inspect ghcr.io/soroban-escrow/escrow-backend:X.Y.Z --format '{{ json .SBOM }}'`). |
| Signature | Keyless [cosign](https://github.com/sigstore/cosign) signature by the release workflow. Verify with `cosign verify ghcr.io/soroban-escrow/escrow-backend:X.Y.Z --certificate-identity-regexp 'https://github.com/Soroban-escrow/escrow-backend/.github/workflows/release.yml@.*' --certificate-oidc-issuer https://token.actions.githubusercontent.com`. |

Deploy by tag instead of building on the host, and roll back by pointing at the previous tag:

```bash
docker pull ghcr.io/soroban-escrow/escrow-backend:1.2.3
```

## Updating

```bash
git pull && docker compose up -d --build        # migrations apply on start (AUTO_MIGRATE)
docker compose exec app escrowd doctor
```
Migrations are forward-only and additive. Take a backup first when a release adds one (the changelog in `docs/PROGRESS.md` says so).
