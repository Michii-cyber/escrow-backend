//! Prometheus text metrics: in-process counters for what this API handled, plus gauges read from the database.

use escrow_chain::rpc::{LATENCY_BUCKETS_MS, SERIES_ERROR, SERIES_SUCCESS, SERIES_SUM_MICROS, bucket_series};
use escrow_db::{
    Db, housekeeping_metrics,
    job_metrics::{self, Outcome},
    rpc_metrics,
};
use escrow_engine::ops::flush_rpc_metrics;
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

#[derive(Default)]
pub struct Metrics {
    pub http_requests: AtomicU64,
    pub http_server_errors: AtomicU64,
    pub http_rate_limited: AtomicU64,
    pub webhooks_accepted: AtomicU64,
    pub webhooks_duplicate: AtomicU64,
    pub webhooks_rejected: AtomicU64,
    /// #127 — Deliveries dropped because `dispatch_webhook` has no handler for
    /// the event. These get a 202 and are never written to the queue.
    pub webhooks_ignored: AtomicU64,
    pub logins: AtomicU64,
    pub wallets_linked: AtomicU64,
}

impl Metrics {
    pub fn inc(c: &AtomicU64) {
        c.fetch_add(1, Relaxed);
    }

    pub async fn render(&self, db: &Db) -> String {
        let mut out = String::new();
        {
            use crate::build_info::{COMMIT, VERSION};
            let _ = writeln!(
                out,
                "# HELP skillescrow_build_info Running build; the value is always 1\n# TYPE skillescrow_build_info gauge\nskillescrow_build_info{{version=\"{VERSION}\",commit=\"{COMMIT}\"}} 1"
            );
        }
        let mut counter = |name: &str, help: &str, v: u64| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter\n{name} {v}");
        };
        counter("skillescrow_http_requests_total", "HTTP requests handled", self.http_requests.load(Relaxed));
        counter("skillescrow_http_server_errors_total", "HTTP 5xx responses", self.http_server_errors.load(Relaxed));
        counter("skillescrow_http_rate_limited_total", "Requests rejected by the rate limiter", self.http_rate_limited.load(Relaxed));
        counter("skillescrow_webhooks_accepted_total", "GitHub webhooks accepted and queued", self.webhooks_accepted.load(Relaxed));
        counter("skillescrow_webhooks_duplicate_total", "GitHub webhook redeliveries ignored", self.webhooks_duplicate.load(Relaxed));
        counter("skillescrow_webhooks_rejected_total", "Webhooks with a bad signature or body", self.webhooks_rejected.load(Relaxed));
        counter(
            "skillescrow_webhooks_ignored_total",
            "GitHub webhooks for events this backend has no handler for",
            self.webhooks_ignored.load(Relaxed),
        );
        counter("skillescrow_logins_total", "Completed GitHub sign-ins", self.logins.load(Relaxed));
        counter("skillescrow_wallets_linked_total", "Wallets linked", self.wallets_linked.load(Relaxed));

        let by = |sql: &'static str, key: &'static str| async move {
            let rows: Vec<(String, i64)> = sqlx::query_as(sql).fetch_all(&db.pool).await?;
            Ok::<_, sqlx::Error>(rows.into_iter().map(|(s, n)| (format!("{key}=\"{s}\""), n)).collect::<Vec<_>>())
        };
        let mut db_ok = true;
        let bounties = match by("SELECT status, count(*) FROM bounties GROUP BY status", "status").await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, query = "bounties", "metrics database query failed");
                db_ok = false;
                Vec::new()
            }
        };
        let payouts = match by("SELECT status, count(*) FROM payouts GROUP BY status", "status").await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, query = "payouts", "metrics database query failed");
                db_ok = false;
                Vec::new()
            }
        };
        let jobs = match by("SELECT status, count(*) FROM jobs GROUP BY status", "status").await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, query = "jobs", "metrics database query failed");
                db_ok = false;
                Vec::new()
            }
        };
        let dead_jobs = match by("SELECT kind, count(*) FROM jobs WHERE status = 'dead' GROUP BY kind", "kind").await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, query = "dead_jobs", "metrics database query failed");
                db_ok = false;
                Vec::new()
            }
        };
        let job_runs = job_metrics::all(&db.pool).await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, query = "job_metrics", "metrics database query failed");
            db_ok = false;
            Vec::new()
        });
        let housekeeping = housekeeping_metrics::all(&db.pool).await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, query = "housekeeping_metrics", "metrics database query failed");
            db_ok = false;
            Vec::new()
        });
        let lag = match sqlx::query_scalar("SELECT ledger FROM indexer_cursors WHERE id = 'bounty_escrow'").fetch_optional(&db.pool).await {
            Ok(lag) => lag,
            Err(e) => {
                tracing::warn!(error = %e, query = "indexer_ledger", "metrics database query failed");
                db_ok = false;
                None
            }
        };
        let audit_ok =
            match sqlx::query_scalar::<_, String>("SELECT status FROM audit_verification_results ORDER BY verified_at DESC LIMIT 1")
                .fetch_optional(&db.pool)
                .await
            {
                Ok(Some(status)) => i64::from(status == "ok"),
                Ok(None) => -1,
                Err(e) => {
                    tracing::warn!(error = %e, query = "audit_verification", "metrics database query failed");
                    db_ok = false;
                    -1
                }
            };

        let mut gauge = |name: &str, help: &str, rows: Vec<(String, i64)>| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
            for (label, v) in rows {
                let _ = if label.is_empty() { writeln!(out, "{name} {v}") } else { writeln!(out, "{name}{{{label}}} {v}") };
            }
        };
        gauge("skillescrow_bounties", "Bounties by status", bounties);
        gauge("skillescrow_payouts", "Payouts by status", payouts);
        gauge("skillescrow_jobs", "Background jobs by status", jobs);
        gauge("skillescrow_dead_jobs", "Dead background jobs by kind", dead_jobs);
        gauge(
            "skillescrow_indexer_ledger",
            "Last ledger the indexer has reached",
            lag.map(|l: i64| vec![(String::new(), l)]).unwrap_or_default(),
        );
        if audit_ok >= 0 {
            gauge(
                "skillescrow_audit_chain_ok",
                "Whether the audit chain verification passed (1=ok, 0=failed, -1=never_run)",
                vec![(String::new(), audit_ok)],
            );
        }
        // save this process's own counts first, so the totals read below include them
        let rpc = match flush_rpc_metrics(db).await {
            Ok(()) => rpc_metrics::all(&db.pool).await,
            Err(e) => Err(e),
        };
        let rpc = rpc.unwrap_or_else(|e| {
            tracing::warn!(error = %e, query = "rpc_metrics", "metrics database query failed");
            db_ok = false;
            Vec::new()
        });

        gauge("skillescrow_metrics_db_up", "Whether the metrics database queries succeeded", vec![(String::new(), i64::from(db_ok))]);
        render_rpc(&mut out, &rpc);
        render_jobs(&mut out, &job_runs);
        render_housekeeping(&mut out, &housekeeping);
        out
    }
}

/// Rows purged, runs and failures per housekeeping step (#341). A step appears after its first run.
fn render_housekeeping(out: &mut String, rows: &[housekeeping_metrics::Row]) {
    let mut steps: BTreeMap<&str, HashMap<&str, i64>> = BTreeMap::new();
    for (step, series, value) in rows {
        steps.entry(step).or_default().insert(series, *value);
    }
    for (name, help, series) in [
        ("skillescrow_housekeeping_rows_purged_total", "Rows removed by housekeeping, by step", housekeeping_metrics::SERIES_ROWS_PURGED),
        ("skillescrow_housekeeping_runs_total", "Completed housekeeping runs, by step", housekeeping_metrics::SERIES_RUNS),
        ("skillescrow_housekeeping_failures_total", "Housekeeping runs whose query failed, by step", housekeeping_metrics::SERIES_FAILURES),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter");
        for (step, m) in &steps {
            let _ = writeln!(out, "{name}{{step=\"{step}\"}} {}", m.get(series).copied().unwrap_or(0));
        }
    }
}

/// The call counter and latency histogram, in Prometheus text format. Linear in the number of rows.
fn render_rpc(out: &mut String, rows: &[rpc_metrics::Row]) {
    const CALLS: &str = "skillescrow_rpc_calls_total";
    const DURATION: &str = "skillescrow_rpc_call_duration_seconds";
    let mut methods: BTreeMap<&str, HashMap<&str, i64>> = BTreeMap::new();
    for (method, series, value) in rows {
        methods.entry(method).or_default().insert(series, *value);
    }
    let get = |m: &HashMap<&str, i64>, series: &str| m.get(series).copied().unwrap_or(0);

    let _ = writeln!(out, "# HELP {CALLS} Soroban RPC attempts by method and outcome\n# TYPE {CALLS} counter");
    for (method, m) in &methods {
        for outcome in [SERIES_SUCCESS, SERIES_ERROR] {
            let _ = writeln!(out, "{CALLS}{{method=\"{method}\",outcome=\"{outcome}\"}} {}", get(m, outcome));
        }
    }
    let _ = writeln!(out, "# HELP {DURATION} Soroban RPC attempt latency\n# TYPE {DURATION} histogram");
    for (method, m) in &methods {
        let count = get(m, SERIES_SUCCESS) + get(m, SERIES_ERROR);
        let mut cumulative = 0;
        for upper_ms in LATENCY_BUCKETS_MS {
            cumulative += get(m, &bucket_series(upper_ms));
            let _ = writeln!(out, "{DURATION}_bucket{{method=\"{method}\",le=\"{}\"}} {cumulative}", upper_ms as f64 / 1000.0);
        }
        let _ = writeln!(out, "{DURATION}_bucket{{method=\"{method}\",le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "{DURATION}_sum{{method=\"{method}\"}} {}", get(m, SERIES_SUM_MICROS) as f64 / 1e6);
        let _ = writeln!(out, "{DURATION}_count{{method=\"{method}\"}} {count}");
    }
}

/// Job run time by kind and outcome, and retries by kind. `O(r log r)` in the number of rows.
fn render_jobs(out: &mut String, rows: &[job_metrics::Row]) {
    const RETRIES: &str = "skillescrow_job_retries_total";
    const DURATION: &str = "skillescrow_job_duration_seconds";
    let mut kinds: BTreeMap<&str, HashMap<(&str, &str), i64>> = BTreeMap::new();
    for (kind, outcome, series, value) in rows {
        kinds.entry(kind).or_default().insert((outcome, series), *value);
    }
    let buckets = job_metrics::BUCKETS_MS.map(|ms| (ms as f64 / 1000.0, job_metrics::bucket_series(ms)));
    let count_of = |m: &HashMap<(&str, &str), i64>, outcome: &str| -> i64 {
        let finite = buckets.iter().map(|(_, series)| series.as_str());
        finite.chain([job_metrics::SERIES_OVERFLOW]).filter_map(|series| m.get(&(outcome, series))).sum()
    };

    let _ = writeln!(out, "# HELP {RETRIES} Job runs that failed and were queued again, by kind\n# TYPE {RETRIES} counter");
    for (kind, m) in &kinds {
        let _ = writeln!(out, "{RETRIES}{{kind=\"{kind}\"}} {}", count_of(m, Outcome::Retry.as_str()));
    }
    let _ = writeln!(out, "# HELP {DURATION} Job run time by kind and outcome\n# TYPE {DURATION} histogram");
    for (kind, m) in &kinds {
        for outcome in Outcome::ALL.map(Outcome::as_str) {
            let count = count_of(m, outcome);
            if count == 0 {
                continue;
            }
            let labels = format!("kind=\"{kind}\",outcome=\"{outcome}\"");
            let mut cumulative = 0;
            for (le, series) in &buckets {
                cumulative += m.get(&(outcome, series.as_str())).copied().unwrap_or(0);
                let _ = writeln!(out, "{DURATION}_bucket{{{labels},le=\"{le}\"}} {cumulative}");
            }
            let sum = m.get(&(outcome, job_metrics::SERIES_SUM_MICROS)).copied().unwrap_or(0);
            let _ = writeln!(out, "{DURATION}_bucket{{{labels},le=\"+Inf\"}} {count}");
            let _ = writeln!(out, "{DURATION}_sum{{{labels}}} {}", sum as f64 / 1e6);
            let _ = writeln!(out, "{DURATION}_count{{{labels}}} {count}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_series_render_as_a_cumulative_histogram() {
        let row = |series: &str, v: i64| ("getEvents".to_string(), series.to_string(), v);
        let mut out = String::new();
        render_rpc(
            &mut out,
            &[row(SERIES_SUCCESS, 2), row(SERIES_ERROR, 1), row(SERIES_SUM_MICROS, 1_500_000), row("le_50", 1), row("le_250", 1)],
        );
        for line in [
            "skillescrow_rpc_calls_total{method=\"getEvents\",outcome=\"error\"} 1",
            "skillescrow_rpc_call_duration_seconds_bucket{method=\"getEvents\",le=\"0.05\"} 1",
            "skillescrow_rpc_call_duration_seconds_bucket{method=\"getEvents\",le=\"30\"} 2",
            "skillescrow_rpc_call_duration_seconds_bucket{method=\"getEvents\",le=\"+Inf\"} 3",
            "skillescrow_rpc_call_duration_seconds_sum{method=\"getEvents\"} 1.5",
        ] {
            assert!(out.contains(line), "missing {line} in:\n{out}");
        }
    }

    #[test]
    fn housekeeping_renders_a_counter_per_step_and_series() {
        let row = |step: &str, series: &str, v: i64| (step.to_string(), series.to_string(), v);
        let mut out = String::new();
        render_housekeeping(
            &mut out,
            &[row("sessions", "rows_purged", 12), row("sessions", "runs", 3), row("jobs", "failures", 1), row("jobs", "runs", 2)],
        );
        for line in [
            "skillescrow_housekeeping_rows_purged_total{step=\"sessions\"} 12",
            "skillescrow_housekeeping_runs_total{step=\"sessions\"} 3",
            "skillescrow_housekeeping_failures_total{step=\"jobs\"} 1",
            "skillescrow_housekeeping_rows_purged_total{step=\"jobs\"} 0",
        ] {
            assert!(out.contains(line), "missing {line} in:\n{out}");
        }
    }

    #[test]
    fn job_runs_render_as_a_histogram_per_kind_and_outcome() {
        let row = |outcome: &str, series: &str, v: i64| ("review".to_string(), outcome.to_string(), series.to_string(), v);
        let mut out = String::new();
        render_jobs(
            &mut out,
            &[
                row("success", "le_500", 2),
                row("success", job_metrics::SERIES_OVERFLOW, 1),
                row("success", job_metrics::SERIES_SUM_MICROS, 400_500_000),
                row("retry", "le_100", 4),
            ],
        );
        for line in [
            "skillescrow_job_retries_total{kind=\"review\"} 4",
            "skillescrow_job_duration_seconds_bucket{kind=\"review\",outcome=\"success\",le=\"0.1\"} 0",
            "skillescrow_job_duration_seconds_bucket{kind=\"review\",outcome=\"success\",le=\"300\"} 2",
            "skillescrow_job_duration_seconds_bucket{kind=\"review\",outcome=\"success\",le=\"+Inf\"} 3",
            "skillescrow_job_duration_seconds_sum{kind=\"review\",outcome=\"success\"} 400.5",
            "skillescrow_job_duration_seconds_count{kind=\"review\",outcome=\"retry\"} 4",
        ] {
            assert!(out.contains(line), "missing {line} in:\n{out}");
        }
        assert!(!out.contains("outcome=\"dead\""), "an outcome that never happened has no series");
    }

    #[tokio::test]
    async fn closed_pool_reports_the_database_as_down() {
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://u:p@localhost/db").unwrap();
        pool.close().await;
        let db = Db::from_pool(pool);
        let text = Metrics::default().render(&db).await;
        assert!(text.contains("skillescrow_metrics_db_up 0"), "{text}");
        assert!(text.contains("skillescrow_bounties"), "a failed gauge keeps its HELP/TYPE lines");
    }
}
