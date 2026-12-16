use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about = "Jetstream HTTP download engine")]
struct Args {
    url: String,
    #[arg(short, long)]
    output: PathBuf,
    #[arg(short, long, default_value_t = 8, value_parser = clap::value_parser!(u8).range(1..=32))]
    connections: u8,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    jetstream::download(&args.url, &args.output, args.connections).await?;
    println!("Saved {}", args.output.display());
    Ok(())
}
