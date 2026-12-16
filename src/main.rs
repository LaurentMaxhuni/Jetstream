use anyhow::Result;
use clap::Parser;
use std::{path::PathBuf, sync::{Arc, atomic::{AtomicBool, Ordering}}};

#[derive(Parser)]
#[command(version, about = "Jetstream HTTP download engine")]
struct Args {
    url: String,
    #[arg(short, long)]
    output: PathBuf,
    /// Maximum concurrent range requests
    #[arg(short, long, default_value_t = 8, value_parser = clap::value_parser!(u8).range(1..=32))]
    connections: u8,
    /// Retries after the initial attempt
    #[arg(short, long, default_value_t = 4, value_parser = clap::value_parser!(u8).range(0..=10))]
    retries: u8,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let cancel = Arc::new(AtomicBool::new(false));
    let signal = cancel.clone();
    let listener = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal.store(true, Ordering::Relaxed);
            eprintln!("Stopping safely; completed range blocks will be retained.");
        }
    });
    let result = jetstream::download_with_options(
        &args.url, &args.output,
        jetstream::Options { connections: args.connections, retries: args.retries, cancel },
    ).await;
    listener.abort();
    result?;
    println!("Saved {}", args.output.display());
    Ok(())
}
