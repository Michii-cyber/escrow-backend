#![forbid(unsafe_code)]
//! `escrowd`: the SkillEscrow backend as one binary.
//!
//!   escrowd serve    the HTTP API
//!   escrowd worker   indexer, relayer, job queue, reminders, alerts
//!   escrowd all      both in one process (the simple single-host deployment)
//!   escrowd doctor   check configuration and every dependency, with fixes
//!   escrowd config   print the effective configuration, secrets redacted
//!   escrowd migrate  apply database migrations
//!   escrowd reindex  rebuild state from the chain
//!   escrowd prune    delete data older than the retention windows (also run daily by the worker)
//!   escrowd eval     score the AI reviewer against known cases (needs ANTHROPIC_API_KEY)

mod doctor;
mod run;
mod runtime;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use escrow_core::config::{Config, LogFormat};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(name = "escrowd", version, about = "SkillEscrow Bounties backend")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the HTTP API
    Serve,
    /// Run the indexer, relayer and job queue
    Worker,
    /// Run the API and the worker in one process
    All,
    /// Apply database migrations and exit
    Migrate,
    /// Check configuration and dependencies; exits non-zero on a hard failure
    Doctor {
        /// Output check results as JSON
        #[arg(long)]
        json: bool,
    },
    /// Print the effective configuration with secrets redacted
    Config {
        /// Output as JSON
        #[arg(long)]
        json: bool,
    },
    /// Reconcile GitHub App installations and repositories now
    SyncInstallations,
    /// Re-read contract events from a ledger and apply them (safe to repeat)
    Reindex {
        /// first ledger to read (must still be within the RPC's retention window)
        #[arg(long)]
        from_ledger: u32,
    },
    /// Compare database with chain on demand; optionally apply changes
    Reconcile {
        /// Show planned changes without applying them
        #[arg(long)]
        dry_run: bool,
        /// Apply the changes to the database
        #[arg(long)]
        apply: bool,
        /// Output changes as JSON
        #[arg(long)]
        json: bool,
    },
    /// Score the AI reviewer against the built-in cases
    Eval {
        /// Output format: text, json, or junit
        #[arg(long, default_value = "text", value_parser = ["text", "json", "junit"])]
        format: String,
    },
    /// Delete data older than the retention windows now, in batches (the worker also does this daily)
    Prune {
        /// Output the rows removed per step as JSON
        #[arg(long)]
        json: bool,
    },
    /// Verify the audit log hash chain
    AuditVerify {
        /// first sequence number to verify (1 for the whole table)
        #[arg(long, default_value = "1")]
        from_seq: i64,
    },
    /// Probe the local API's /health endpoint; exit 0 when healthy (for container health checks)
    Healthcheck,
}

fn init_logging(format: LogFormat, to_stderr: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .or_else(|_| tracing_subscriber::EnvFilter::try_new(std::env::var("LOG_LEVEL").unwrap_or_else(|_| "info".into())))
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let json_logs = format == LogFormat::Json;
    if to_stderr {
        let b = tracing_subscriber::fmt().with_env_filter(filter).with_target(false).with_writer(std::io::stderr);
        if json_logs { b.json().init() } else { b.init() }
    } else {
        let b = tracing_subscriber::fmt().with_env_filter(filter).with_target(false);
        if json_logs { b.json().init() } else { b.init() }
    }
}

/// Loads `ENV_FILE` when it is set, failing if it cannot be read, so a typo in the path never starts the service
/// on the bare process environment. Without `ENV_FILE`, a `.env` in the working directory is optional.
fn load_env_file(explicit: Option<&str>) -> Result<()> {
    match explicit {
        Some(f) => {
            dotenvy::from_filename(f).with_context(|| format!("could not load ENV_FILE {f}"))?;
        }
        None => {
            let _ = dotenvy::dotenv();
        }
    }
    Ok(())
}

fn auto_migrate() -> bool {
    !matches!(std::env::var("AUTO_MIGRATE").as_deref(), Ok("false" | "0"))
}

#[tokio::main]
async fn main() -> Result<()> {
    load_env_file(std::env::var("ENV_FILE").ok().as_deref())?;
    let cli = Cli::parse();
    if matches!(cli.cmd, Cmd::Healthcheck) {
        return healthcheck();
    }
    // fail fast with every problem listed, before touching the network
    let cfg = Config::from_env().map_err(|e| anyhow::anyhow!("{e}"))?;
    init_logging(cfg.log_format, matches!(cli.cmd, Cmd::Doctor { json: true } | Cmd::Config { json: true } | Cmd::Prune { json: true }));

    // Log configuration warnings at startup
    for warning in &cfg.warnings {
        tracing::warn!("configuration: {}", warning);
    }

    match cli.cmd {
        Cmd::Healthcheck => unreachable!("handled before the configuration is loaded"),
        Cmd::Doctor { json } => doctor::run(cfg, json).await,
        Cmd::Config { json } => print_config(&cfg, json),
        Cmd::Migrate => {
            runtime::connect(cfg, true).await?;
            println!("migrations applied");
            Ok(())
        }
        Cmd::SyncInstallations => {
            let rt = runtime::connect(cfg, auto_migrate()).await?;
            let (i, r) = escrow_engine::sync::sync_installations(&rt.db, rt.gh.as_ref()).await.context("could not sync installations")?;
            println!("synced {i} installation(s) and {r} repositor{}", if r == 1 { "y" } else { "ies" });
            Ok(())
        }
        Cmd::Reindex { from_ledger } => run::reindex(runtime::connect(cfg, auto_migrate()).await?, from_ledger).await,
        Cmd::Reconcile { dry_run, apply, json } => run::reconcile(runtime::connect(cfg, auto_migrate()).await?, dry_run, apply, json).await,
        Cmd::Eval { format } => run::eval(&cfg, &format).await,
        Cmd::Prune { json } => run::prune(runtime::connect(cfg, auto_migrate()).await?, json).await,
        Cmd::AuditVerify { from_seq } => {
            let rt = runtime::connect(cfg, auto_migrate()).await?;
            match escrow_db::audit::verify(&rt.db.pool, from_seq).await {
                Ok(None) => {
                    println!("audit chain verified");
                    Ok(())
                }
                Ok(Some(broken)) => {
                    eprintln!("audit chain broken at seq {}: {} ({})", broken.seq, broken.id, broken.reason);
                    std::process::exit(1);
                }
                Err(e) => Err(anyhow::anyhow!("audit verification failed: {}", e)),
            }
        }
        Cmd::Serve | Cmd::Worker | Cmd::All => {
            let rt = runtime::connect(cfg, auto_migrate()).await?;
            let stop = CancellationToken::new();
            tokio::spawn(run::shutdown_signal(stop.clone()));
            match cli.cmd {
                Cmd::Serve => run::serve(&rt, stop, false).await,
                Cmd::Worker => run::worker(&rt, stop).await,
                _ => {
                    let (a, b) = tokio::join!(run::serve(&rt, stop.clone(), true), run::worker(&rt, stop.clone()));
                    stop.cancel();
                    a.and(b)
                }
            }
        }
    }
}

fn print_config(cfg: &Config, json: bool) -> Result<()> {
    let fields = cfg.redacted();
    if json {
        println!("{}", serde_json::to_string_pretty(&fields)?);
    } else {
        for (name, value) in &fields {
            println!("{name} = {value}");
        }
    }
    Ok(())
}

/// A dependency-free HTTP probe: the runtime image has no curl. Reads PORT from the environment like the server does.
fn healthcheck() -> Result<()> {
    use std::{net::SocketAddr, time::Duration};
    let port: u16 = std::env::var("PORT").unwrap_or_else(|_| "3001".into()).parse().context("invalid PORT")?;
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    healthcheck_with_timeouts(addr, Duration::from_secs(3), Duration::from_secs(3), Duration::from_secs(5))
}

fn healthcheck_with_timeouts(
    addr: std::net::SocketAddr,
    connect_timeout: std::time::Duration,
    write_timeout: std::time::Duration,
    read_timeout: std::time::Duration,
) -> Result<()> {
    use std::{
        io::{Read, Write},
        net::TcpStream,
    };
    let mut s =
        TcpStream::connect_timeout(&addr, connect_timeout).with_context(|| format!("connect failed: could not connect to {addr}"))?;
    s.set_write_timeout(Some(write_timeout)).context("set write timeout failed")?;
    s.set_read_timeout(Some(read_timeout)).context("set read timeout failed")?;
    s.write_all(b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n").context("write failed: could not send /health request")?;
    let mut out = String::new();
    s.read_to_string(&mut out).context("read failed: could not read /health response")?;
    if out.starts_with("HTTP/1.0 200") || out.starts_with("HTTP/1.1 200") {
        Ok(())
    } else {
        anyhow::bail!("unhealthy: {}", out.lines().next().unwrap_or("no response"))
    }
}

#[cfg(test)]
mod tests {
    use super::load_env_file;

    #[test]
    fn an_explicit_env_file_that_is_missing_aborts_with_its_path() {
        let err = load_env_file(Some("/nonexistent/escrow/prod.env")).unwrap_err();
        assert!(format!("{err:#}").contains("/nonexistent/escrow/prod.env"), "{err:#}");
    }

    #[test]
    fn an_explicit_env_file_that_exists_is_loaded() {
        let path = std::env::temp_dir().join(format!("escrowd-env-{}.env", std::process::id()));
        std::fs::write(&path, "ESCROWD_ENV_FILE_TEST=loaded\n").unwrap();
        load_env_file(Some(path.to_str().unwrap())).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(std::env::var("ESCROWD_ENV_FILE_TEST").as_deref(), Ok("loaded"));
    }

    #[test]
    fn the_default_env_file_stays_optional() {
        load_env_file(None).unwrap();
    }
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        time::Duration,
    };

    #[test]
    fn healthcheck_succeeds_on_200_and_reports_step_on_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 128];
            let _ = s.read(&mut buf);
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}");
        });
        healthcheck_with_timeouts(addr, Duration::from_secs(1), Duration::from_secs(1), Duration::from_secs(1)).unwrap();
        t.join().unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 128];
            let _ = s.read(&mut buf);
            let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\n\r\n{}");
        });
        let err = healthcheck_with_timeouts(addr, Duration::from_secs(1), Duration::from_secs(1), Duration::from_secs(1)).unwrap_err();
        assert!(format!("{err:#}").contains("unhealthy"), "{err:#}");
        t.join().unwrap();

        // Refused port reports connect failure
        let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let err =
            healthcheck_with_timeouts(closed, Duration::from_millis(200), Duration::from_secs(1), Duration::from_secs(1)).unwrap_err();
        assert!(format!("{err:#}").contains("connect failed"), "{err:#}");

        // Silent peer reports read failure
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = std::thread::spawn(move || {
            let (_s, _) = listener.accept().unwrap();
            std::thread::sleep(Duration::from_millis(250));
        });
        let err = healthcheck_with_timeouts(addr, Duration::from_secs(1), Duration::from_secs(1), Duration::from_millis(50)).unwrap_err();
        assert!(format!("{err:#}").contains("read failed"), "{err:#}");
        t.join().unwrap();
    }
}
