//! pg2ch_diff — PostgreSQL ↔ ClickHouse data validation tool.
//!
//! Progressive comparison levels per table: metadata count, exact count, PK comparison.
//!
//!   pg2ch_diff --config diffs/cstat.yaml

mod col_types;
mod config;
mod diff;

use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;

use config::DiffConfig;
use diff::{run_diff, DiffStatus};

#[derive(Parser)]
#[command(name = "pg2ch_diff", about = "PostgreSQL ↔ ClickHouse data validation")]
struct Cli {
    /// YAML diff config file
    #[arg(long)]
    config: PathBuf,

    /// Plain output (no timestamp/level prefix). Use when running under Airflow.
    #[arg(long)]
    plain: bool,

    /// Secrets file that `server:` + `role:` in the config are resolved from.
    /// Defaults to $PG2CH_SECRETS_FILE; there is no built-in path.
    #[arg(long)]
    secrets_file: Option<PathBuf>,

    /// Skip snapshot creation, reuse existing temp table from a previous run.
    #[arg(long)]
    skip_snapshot: bool,

    /// Keep snapshot table after comparison (don't drop it).
    #[arg(long)]
    keep_snapshot: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    if cli.plain {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "info".into()),
            )
            .without_time()
            .with_target(false)
            .with_level(false)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "info".into()),
            )
            .init();
    }

    let config = DiffConfig::load(&cli.config)?;
    let secrets_file = pg2ch_cdc::config::secrets_file_path(cli.secrets_file.as_deref());
    let (pg, ch) = pg2ch_cdc::config::resolve_endpoints(&config.source, &config.destination, secrets_file.as_deref())
        .with_context(|| format!("In diff config: {}", cli.config.display()))?;
    let results = run_diff(&config, &pg, &ch, cli.skip_snapshot, cli.keep_snapshot)?;

    // ── Summary ─────────────────────────────────────────────────────────
    println!();
    tracing::info!("═══ Summary ═══════════════════════════════════════════════════");
    tracing::info!("{:<30} {:>15}  {}", "TABLE", "LEVEL", "RESULT");
    tracing::info!("{}", "─".repeat(70));

    let mut mismatches = 0;
    let mut errors = 0;
    for r in &results {
        let level_str = format!("{:?}", r.level);
        let (status_str, detail) = match &r.status {
            DiffStatus::Match { detail } => ("OK", detail.as_str()),
            DiffStatus::Mismatch { detail } => { mismatches += 1; ("MISMATCH", detail.as_str()) },
            DiffStatus::Error { detail } => { errors += 1; ("ERROR", detail.as_str()) },
        };
        tracing::info!("{:<30} {:>15}  {} — {}", r.table, level_str, status_str, detail);
    }
    tracing::info!("{}", "─".repeat(70));
    tracing::info!(
        "{} tables checked: {} ok, {} mismatches, {} errors",
        results.len(),
        results.len() - mismatches - errors,
        mismatches,
        errors
    );

    if mismatches > 0 || errors > 0 {
        std::process::exit(1);
    }
    Ok(())
}
