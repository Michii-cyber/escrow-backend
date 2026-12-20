use crate::runtime::Runtime;
use anyhow::{Context, Result};
use escrow_ai::{AnthropicModel, eval::run_eval};
use escrow_chain::ChainReader;
use escrow_core::config::Config;
use escrow_engine::{indexer, sync::sync_installations, worker};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Cancels `stop` on Ctrl-C or SIGTERM so every loop finishes its current unit of work and exits.
pub async fn shutdown_signal(stop: CancellationToken) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
    stop.cancel();
}

pub async fn serve(rt: &Runtime, stop: CancellationToken, check_indexer_lag: bool) -> Result<()> {
    let addr = format!("0.0.0.0:{}", rt.cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.with_context(|| format!("could not listen on {addr}"))?;
    tracing::info!(%addr, network = ?rt.cfg.network, github = rt.github_configured, "API listening");
    escrow_api::serve(listener, rt.api_state(check_indexer_lag), async move { stop.cancelled().await }).await.context("API server failed")
}

pub async fn worker(rt: &Runtime, stop: CancellationToken) -> Result<()> {
    let deps = rt.worker_deps();
    if !rt.github_configured {
        tracing::warn!("GitHub App is not configured: webhook jobs, cards and comments will wait for it (see docs/GITHUB_APP.md)");
    } else if let Err(e) = sync_installations(&rt.db, rt.gh.as_ref()).await {
        tracing::warn!(error = %e, "could not reconcile installations at start-up");
    }
    if rt.cfg.anthropic_api_key.is_some() && !rt.github_configured {
        tracing::warn!("ANTHROPIC_API_KEY is set but AI review needs the GitHub App too; reviews are off");
    }
    if !rt.ai_enabled {
        tracing::info!("AI review is off (needs the GitHub App and ANTHROPIC_API_KEY)");
    }

    let mut tasks = tokio::task::JoinSet::new();
    let interval = Duration::from_secs(rt.cfg.indexer_interval_secs);
    tasks.spawn(indexer::run(rt.indexer_deps(None), stop.clone(), interval));

    match &rt.relayer {
        Some(relayer) => {
            use escrow_chain::ReleaseSigner;
            // a relayer key the contract does not recognise can only fail; say so instead of burning attempts
            let registered = rt.chain.get_config().await.map(|c| c.relayer).ok();
            if registered.as_deref().is_some_and(|r| r != relayer.address()) {
                tracing::error!(configured = %relayer.address(), on_chain = ?registered, "RELAYER_SECRET is not the relayer registered in the contract; automatic payouts are OFF");
            } else {
                tracing::info!(relayer = %relayer.address(), "relayer on");
                let (d, r, s) = (rt.payout_deps(), relayer.clone(), stop.clone());
                tasks.spawn(async move { escrow_payouts::run_relayer(d, r.as_ref(), s, Duration::from_secs(5)).await });
            }
        }
        None => tracing::info!("relayer off: no RELAYER_SECRET (testnet/dev only; mainnet needs a KMS signer)"),
    }

    tasks.spawn(worker::run_queue(deps.clone(), stop.clone(), rt.cfg.worker_concurrency, Duration::from_millis(500)));
    let intervals = worker::PeriodicIntervals {
        reminders: Duration::from_secs(rt.cfg.reminder_interval_secs),
        alerts: Duration::from_secs(rt.cfg.alert_interval_secs),
        merge_recovery: Duration::from_secs(rt.cfg.merge_recovery_interval_secs),
        housekeeping: Duration::from_secs(rt.cfg.housekeeping_interval_secs),
        retention: rt.cfg.retention,
    };
    tasks.spawn(worker::run_periodic(deps, stop.clone(), intervals));
    tracing::info!("worker running");
    while tasks.join_next().await.is_some() {}
    Ok(())
}

pub async fn reindex(rt: Runtime, from_ledger: u32) -> Result<()> {
    escrow_db::webhooks::delete_cursor(&rt.db.pool, indexer::CURSOR_ID).await?;
    let deps = rt.indexer_deps(Some(from_ledger));
    let r = indexer::poll_once(&deps).await.context("reindex failed")?;
    println!(
        "read {} event(s) from ledger {from_ledger}: {} applied, {} anomalies{}",
        r.events_seen,
        r.applied,
        r.anomalies,
        if r.cursor_reset { " (cursor was outside the RPC's retention window)" } else { "" }
    );
    Ok(())
}

/// `escrowd prune` (#18): one retention pass now, with the configured windows. Prints the rows removed per step and
/// fails when any step failed, after running the others.
pub async fn prune(rt: Runtime, json_output: bool) -> Result<()> {
    let report = worker::run_retention(&rt.db, chrono::Utc::now(), &rt.cfg.retention).await;
    let failed: Vec<&str> = report.iter().filter(|(_, r)| r.is_err()).map(|(step, _)| *step).collect();
    if json_output {
        let steps: serde_json::Map<String, serde_json::Value> = report
            .iter()
            .map(|(step, r)| {
                let v = match r {
                    Ok(rows) => serde_json::json!({ "rowsPurged": rows }),
                    Err(e) => serde_json::json!({ "error": e.to_string() }),
                };
                ((*step).to_string(), v)
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&steps)?);
    } else {
        for (step, r) in &report {
            match r {
                Ok(rows) => println!("{step}: {rows} row(s) removed"),
                Err(e) => println!("{step}: failed: {e}"),
            }
        }
    }
    if failed.is_empty() { Ok(()) } else { Err(anyhow::anyhow!("retention step(s) failed: {}", failed.join(", "))) }
}

pub async fn reconcile(rt: Runtime, dry_run: bool, apply: bool, json_output: bool) -> Result<()> {
    if dry_run && apply {
        anyhow::bail!("--dry-run and --apply are mutually exclusive");
    }
    let changes =
        escrow_engine::reconcile::reconcile_bounties(&rt.db, &rt.chain, dry_run || !apply).await.map_err(|e| anyhow::anyhow!("{e:?}"))?;

    if json_output {
        println!("{}", serde_json::to_string_pretty(&changes)?);
    } else {
        println!("Reconciliation plan: {} bounty(ies)", changes.len());
        for change in &changes {
            println!("  bounty {}: {} → {}", change.bounty_id, change.before_status, change.after_status);
            for c in &change.changes {
                println!("    - {}", c);
            }
        }
    }

    if changes.is_empty() {
        println!("no changes required");
        return Ok(());
    }

    if apply {
        escrow_engine::reconcile::record_reconciliation_audit(&rt.db, &changes, "escrowd:reconcile")
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        println!("changes applied and recorded in audit log");
    } else if !dry_run {
        println!("dry-run only; use --apply to make changes");
        std::process::exit(1);
    }

    Ok(())
}

pub async fn eval(cfg: &Config, format: &str) -> Result<()> {
    let key = cfg.anthropic_api_key.as_deref().context("ANTHROPIC_API_KEY is not set")?;
    let model = AnthropicModel::with_timeout(key, &cfg.ai_model, Duration::from_secs(cfg.ai_timeout_secs));
    let fmt = escrow_ai::eval::EvalFormat::parse(format).ok_or_else(|| anyhow::anyhow!("--format must be text, json, or junit"))?;
    let results = run_eval(&model, None).await;
    print!("{}", escrow_ai::eval::render(&results, fmt, &cfg.ai_model));
    if fmt == escrow_ai::eval::EvalFormat::Text {
        println!();
    }
    let failed = results.iter().filter(|r| !r.passed()).count();
    if failed > 0 {
        anyhow::bail!("{failed} case(s) failed");
    }
    Ok(())
}
