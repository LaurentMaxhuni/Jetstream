use anyhow::{ensure, Result};
use clap::{Args, Parser, Subcommand};
use jetstream::{Options, queue::{Queue, now}, transfer::{Transfer, Snapshot}};
use std::{path::{Path,PathBuf}, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::{Duration, Instant}};

#[derive(Parser)]
#[command(version, about="Jetstream download manager", subcommand_precedence_over_arg=true)]
struct Cli {
    #[arg(long, global=true, default_value=".jetstream-queue.sqlite3")]
    db: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
    url: Option<String>,
    #[arg(short,long)]
    output: Option<PathBuf>,
    #[command(flatten)]
    settings: Settings,
}

#[derive(Args, Clone)]
struct Settings {
    #[arg(short,long,default_value_t=8,value_parser=clap::value_parser!(u8).range(1..=32))]
    connections: u8,
    #[arg(short,long,default_value_t=4,value_parser=clap::value_parser!(u8).range(0..=10))]
    retries: u8,
    /// Payload rate cap in KiB/s (0 = unlimited).
    #[arg(long,default_value_t=0,value_parser=clap::value_parser!(u32).range(0..=1_000_000))]
    limit: u32,
}
impl Settings {
    fn rate(&self) -> u64 { u64::from(self.limit)*1024 }
    fn options(&self, cancel: Arc<AtomicBool>) -> Options {
        Options { connections:self.connections,retries:self.retries,cancel,transfer:Arc::new(Transfer::new(self.rate())) }
    }
}

#[derive(Subcommand)]
enum Command {
    Add {
        url: String,
        #[arg(short,long)] output: PathBuf,
        #[command(flatten)] settings: Settings,
        #[arg(long,default_value_t=0)] priority: i64,
        /// Earliest start, Unix timestamp in seconds (UTC).
        #[arg(long,default_value_t=0)] at: i64,
        /// Schedule this many seconds from now.
        #[arg(long,conflicts_with="at")] delay: Option<u32>,
    },
    List,
    Run { #[arg(long)] watch: bool },
    Pause { id: i64 },
    Resume { id: i64 },
    Remove { id: i64 },
}

fn report(id: Option<i64>, s: Snapshot, previous: &mut (u64,Instant)) {
    let elapsed=previous.1.elapsed().as_secs_f64().max(0.001);
    let speed=s.received.saturating_sub(previous.0) as f64/elapsed/1024.0/1024.0;
    *previous=(s.received,Instant::now());
    let eta=if s.total>s.completed && speed>0.0 {
        format!("{:.0}s", (s.total-s.completed) as f64/(speed*1024.0*1024.0))
    } else {"--".into()};
    eprintln!("{} {:.2} MiB/s | received {:.2} MiB | committed {:.2}/{:.2} MiB | approx ETA {}",
        id.map(|i|format!("#{i}")).unwrap_or_else(||"Download".into()),speed,
        s.received as f64/1048576.0,s.completed as f64/1048576.0,s.total as f64/1048576.0,eta);
}

async fn direct(url:&str,output:&Path,options:Options)->Result<()> {
    let transfer=options.transfer.clone();
    let future=jetstream::download_with_options(url,output,options);
    tokio::pin!(future);
    let mut previous=(0,Instant::now());
    let mut tick=tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            result=&mut future => { result?; println!("Saved {}",output.display()); return Ok(()); }
            _=tick.tick()=>report(None,transfer.snapshot(),&mut previous),
        }
    }
}

async fn run_queue(mut queue:Queue,watch:bool,shutdown:Arc<AtomicBool>)->Result<()> {
    let _lock=queue.runner_lock()?;
    while !shutdown.load(Ordering::Relaxed) {
        let Some(job)=queue.claim(now())? else {
            if !watch { break; }
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        };
        let cancel=Arc::new(AtomicBool::new(false));
        let transfer=Arc::new(Transfer::new(job.rate));
        let options=Options {connections:job.connections,retries:job.retries,cancel:cancel.clone(),transfer:transfer.clone()};
        let future=jetstream::download_with_options(&job.url,Path::new(&job.output),options);
        tokio::pin!(future);
        let mut previous=(0,Instant::now());
        let mut tick=tokio::time::interval(Duration::from_millis(500));
        let result=loop {
            tokio::select! {
                result=&mut future => break result,
                _=tick.tick()=>{
                    if shutdown.load(Ordering::Relaxed) || queue.state(job.id)?=="pausing" {
                        cancel.store(true,Ordering::Relaxed);
                    }
                    let s=transfer.snapshot();
                    queue.progress(job.id,s.received,s.completed,s.total)?;
                    if previous.1.elapsed()>=Duration::from_secs(1) { report(Some(job.id),s,&mut previous); }
                }
            }
        };
        let s=transfer.snapshot();
        queue.progress(job.id,s.received,s.completed,s.total)?;
        let error=result.as_ref().err().map(|e|e.to_string());
        queue.finish(job.id,result.is_ok(),shutdown.load(Ordering::Relaxed),error.as_deref())?;
        println!("#{} {}",job.id,queue.state(job.id)?);
    }
    Ok(())
}

#[tokio::main]
async fn main()->Result<()> {
    let cli=Cli::parse();
    let shutdown=Arc::new(AtomicBool::new(false));
    let flag=shutdown.clone();
    let listener=tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() { flag.store(true,Ordering::Relaxed); }
    });
    match cli.command {
        None=>{
            ensure!(cli.url.is_some() && cli.output.is_some(),"Provide URL and --output, or a queue subcommand (see --help)");
            direct(cli.url.as_deref().unwrap(),cli.output.as_deref().unwrap(),cli.settings.options(shutdown)).await?;
        }
        Some(command)=>{
            let queue=Queue::open(&cli.db)?;
            match command {
                Command::Add{url,output,settings,priority,at,delay}=>{
                    let at=delay.map(|d|now()+i64::from(d)).unwrap_or(at);
                    println!("Queued #{}",queue.add(&url,&output,settings.connections,settings.retries,settings.rate(),priority,at)?);
                }
                Command::List=>for j in queue.list()? {
                    println!("#{} {:10} priority={} at={} committed={}/{} received={} {}",
                        j.id,j.state,j.priority,j.not_before,j.completed,j.total,j.received,j.output);
                    if let Some(error)=j.error { println!("  {}",error); }
                },
                Command::Run{watch}=>run_queue(queue,watch,shutdown).await?,
                Command::Pause{id}=>queue.pause(id)?,
                Command::Resume{id}=>queue.resume(id)?,
                Command::Remove{id}=>queue.remove(id)?,
            }
        }
    }
    listener.abort();
    Ok(())
}
