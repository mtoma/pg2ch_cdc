//! pg2ch_cdc — PostgreSQL → ClickHouse CDC mirror.
//!
//! Runs like rsync: inspect source and destination, do what's needed, exit.
//!
//!   pg2ch_cdc --config mirrors/cstat.yaml

mod cdc;
mod orchestrator;

use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;

use pg2ch_cdc::config::{self, MirrorConfig};
use orchestrator::run_mirror;

#[derive(Parser)]
#[command(name = "pg2ch_cdc", about = "PostgreSQL → ClickHouse CDC mirror (rsync-like)")]
struct Cli {
    /// YAML config file (e.g. mirrors/cstat.yaml)
    #[arg(long)]
    config: PathBuf,

    /// Plain output (no timestamp/level prefix). Use when running under Airflow.
    #[arg(long)]
    plain: bool,

    /// Secrets file that `server:` + `role:` in the config are resolved from.
    /// Defaults to $PG2CH_SECRETS_FILE; there is no built-in path.
    #[arg(long)]
    secrets_file: Option<PathBuf>,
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

    let config = MirrorConfig::load(&cli.config)?;
    let secrets_file = config::secrets_file_path(cli.secrets_file.as_deref());
    let (pg, ch) = config.endpoints(secrets_file.as_deref())
        .with_context(|| format!("In config file: {}", cli.config.display()))?;
    run_mirror(&config, &pg, &ch)
}
