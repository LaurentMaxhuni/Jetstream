use anyhow::{anyhow, ensure, Context, Result};
use reqwest::{header, Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, atomic::{AtomicBool, Ordering}},
    time::Duration,
};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncSeekExt, AsyncWriteExt},
    task::JoinSet,
    time::{sleep_until, Instant},
};

pub mod queue;
pub mod transfer;
use transfer::Transfer;

const MIB: u64 = 1024 * 1024;
const MAX_BLOCKS: u64 = 16_384;

#[derive(Clone)]
pub struct Options {
    pub connections: u8,
    pub retries: u8,
    pub cancel: Arc<AtomicBool>,
    pub transfer: Arc<Transfer>,
}

impl Default for Options {
    fn default() -> Self {
        Self { connections: 8, retries: 4, cancel: Arc::new(AtomicBool::new(false)), transfer: Arc::new(Transfer::new(0)) }
    }
}

impl Options {
    fn cancelled(&self) -> bool { self.cancel.load(Ordering::Relaxed) }
    fn check(&self) -> Result<()> {
        ensure!(!self.cancelled(), "Download interrupted; rerun to resume");
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Manifest {
    version: u8,
    source: String,
    effective: String,
    etag: String,
    total: u64,
    block_size: u64,
}

fn fingerprint(url: &Url) -> String {
    format!("{:x}", Sha256::digest(url.as_str().as_bytes()))
}

fn block_size(total: u64, max_connections: u8) -> u64 {
    total.div_ceil(u64::from(max_connections.max(1)) * 4)
        .clamp(MIB, 16 * MIB).max(total.div_ceil(MAX_BLOCKS))
}

fn block_range(total: u64, size: u64, index: u64) -> (u64, u64) {
    let start = index * size;
    (start, start + (total - start).min(size) - 1)
}

fn content_range(response: &Response) -> Option<(u64, u64, u64)> {
    let value = response.headers().get(header::CONTENT_RANGE)?.to_str().ok()?;
    let (span, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

fn strong_etag(response: &Response) -> Option<String> {
    let s = response.headers().get(header::ETAG)?.to_str().ok()?;
    (s.len() >= 2 && s.starts_with('"') && s.ends_with('"')).then(|| s.to_owned())
}

fn transient(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

fn delay(attempt: u8, retry_after: Option<Duration>) -> Duration {
    Duration::from_millis(250 * (1u64 << attempt.min(7)))
        .max(retry_after.unwrap_or_default()).min(Duration::from_secs(120))
}

struct Failure {
    error: anyhow::Error,
    retry: bool,
    wait: Option<Duration>,
}

impl Failure {
    fn fatal(error: impl Into<anyhow::Error>) -> Self {
        Self { error: error.into(), retry: false, wait: None }
    }
    fn temporary(error: impl Into<anyhow::Error>) -> Self {
        Self { error: error.into(), retry: true, wait: None }
    }
    fn network(error: reqwest::Error) -> Self {
        if error.is_builder() || error.is_redirect() { Self::fatal(error) }
        else { Self::temporary(error) }
    }
    fn status(response: &Response) -> Self {
        Self {
            error: anyhow!("HTTP {}", response.status()),
            retry: transient(response.status()),
            wait: response.headers().get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok())
                .map(Duration::from_secs),
        }
    }
}

type Attempt<T> = std::result::Result<T, Failure>;

async fn get(client: &Client, url: &Url, range: bool) -> Attempt<Response> {
    let mut request = client.get(url.clone()).header(header::ACCEPT_ENCODING, "identity");
    if range { request = request.header(header::RANGE, "bytes=0-0"); }
    let response = request.send().await.map_err(Failure::network)?;
    if transient(response.status()) { return Err(Failure::status(&response)); }
    Ok(response)
}

async fn retry_get(client: &Client, url: &Url, range: bool, options: &Options) -> Result<Response> {
    for attempt in 0..=options.retries {
        options.check()?;
        match get(client, url, range).await {
            Ok(response) => return Ok(response),
            Err(e) if e.retry && attempt < options.retries => {
                wait_interruptible(delay(attempt, e.wait), options).await?;
            }
            Err(e) => return Err(e.error),
        }
    }
    unreachable!()
}

async fn wait_interruptible(duration: Duration, options: &Options) -> Result<()> {
    let deadline = Instant::now() + duration;
    loop {
        options.check()?;
        if Instant::now() >= deadline { return Ok(()); }
        sleep_until(deadline.min(Instant::now() + Duration::from_millis(200))).await;
    }
}

async fn write_body(mut response: Response, file: &mut File, expected: Option<u64>, options: &Options) -> Attempt<()> {
    let mut written = 0u64;
    loop {
        options.check().map_err(Failure::fatal)?;
        let Some(chunk) = response.chunk().await.map_err(Failure::network)? else { break };
        written = written.checked_add(chunk.len() as u64)
            .ok_or_else(|| Failure::fatal(anyhow!("Size overflow")))?;
        if expected.is_some_and(|n| written > n) {
            return Err(Failure::fatal(anyhow!("Response exceeded expected size")));
        }
        options.transfer.record_received(chunk.len() as u64);
        options.transfer.pace(chunk.len() as u64, &options.cancel).await.map_err(Failure::fatal)?;
        file.write_all(&chunk).await.map_err(Failure::fatal)?;
    }
    if expected.is_some_and(|n| written != n) {
        return Err(Failure::temporary(anyhow!("Incomplete response")));
    }
    file.flush().await.map_err(Failure::fatal)?;
    Ok(())
}

fn workspace(output: &Path) -> PathBuf {
    let mut name = output.as_os_str().to_os_string();
    name.push(".jetstream");
    PathBuf::from(name)
}

fn marker(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("{index}.done"))
}

async fn initialize(dir: &Path, proposed: Manifest) -> Result<Manifest> {
    let path = dir.join("manifest.json");
    let payload = dir.join("payload.part");
    if fs::try_exists(&path).await? {
        let saved: Manifest = serde_json::from_slice(&fs::read(&path).await?)?;
        ensure!(saved.version == 1 && saved.block_size > 0 && saved.total > 0
            && saved.total.div_ceil(saved.block_size) <= MAX_BLOCKS, "Invalid resume manifest");
        ensure!(saved.source == proposed.source && saved.effective == proposed.effective
            && saved.etag == proposed.etag && saved.total == proposed.total,
            "Remote resource changed; move the .jetstream directory aside to restart");
        ensure!(fs::metadata(&payload).await?.len() == saved.total, "Resume payload size mismatch");
        return Ok(saved);
    }
    // Never adopt an orphaned payload; it may be a previously interrupted initialization.
    ensure!(!fs::try_exists(&payload).await?, "Orphaned payload; move the .jetstream directory aside to restart");
    let mut entries = fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        ensure!(!entry.file_name().to_string_lossy().ends_with(".done"), "Orphaned completion markers");
    }
    let file = OpenOptions::new().write(true).create_new(true).open(&payload).await?;
    file.set_len(proposed.total).await?;
    file.sync_all().await?;
    let temp = dir.join("manifest.tmp");
    let mut manifest_file = File::create(&temp).await?;
    manifest_file.write_all(&serde_json::to_vec(&proposed)?).await?;
    manifest_file.sync_all().await?;
    drop(manifest_file);
    fs::rename(temp, path).await?;
    Ok(proposed)
}

#[derive(Clone)]
struct RangeJob {
    client: Client,
    url: Url,
    dir: PathBuf,
    manifest: Arc<Manifest>,
    options: Options,
}

impl RangeJob {
    async fn run(&self, index: u64) -> Attempt<()> {
        self.options.check().map_err(Failure::fatal)?;
        let (start, end) = block_range(self.manifest.total, self.manifest.block_size, index);
        let response = self.client.get(self.url.clone())
            .header(header::RANGE, format!("bytes={start}-{end}"))
            .header(header::IF_MATCH, self.manifest.etag.as_str())
            .header(header::ACCEPT_ENCODING, "identity")
            .send().await.map_err(Failure::network)?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(Failure::status(&response));
        }
        if content_range(&response) != Some((start, end, self.manifest.total))
            || strong_etag(&response).as_deref() != Some(self.manifest.etag.as_str())
            || fingerprint(response.url()) != self.manifest.effective {
            return Err(Failure::fatal(anyhow!("Resource or byte range changed")));
        }
        let mut file = OpenOptions::new().write(true).open(self.dir.join("payload.part"))
            .await.map_err(Failure::fatal)?;
        file.seek(std::io::SeekFrom::Start(start)).await.map_err(Failure::fatal)?;
        write_body(response, &mut file, Some(end - start + 1), &self.options).await?;
        // Commit a completion marker only after the range is durable.
        file.sync_data().await.map_err(Failure::fatal)?;
        let done = OpenOptions::new().write(true).create_new(true).open(marker(&self.dir, index))
            .await.map_err(Failure::fatal)?;
        done.sync_all().await.map_err(Failure::fatal)?;
        self.options.transfer.add_completed(end - start + 1);
        Ok(())
    }
}

#[derive(Debug)]
struct Window { current: usize, maximum: usize, successes: usize }

impl Window {
    fn new(maximum: u8) -> Self {
        Self { current: usize::from(maximum.min(4)), maximum: usize::from(maximum), successes: 0 }
    }
    fn success(&mut self) {
        self.successes += 1;
        if self.successes >= self.current {
            self.current = (self.current + 1).min(self.maximum);
            self.successes = 0;
        }
    }
    fn failure(&mut self) {
        self.current = (self.current / 2).max(1);
        self.successes = 0;
    }
}

struct Pending { index: u64, attempt: u8, ready: Instant }

async fn run_ranges(job: RangeJob) -> Result<()> {
    let count = job.manifest.total.div_ceil(job.manifest.block_size);
    job.options.transfer.set_total(job.manifest.total);
    let mut pending = Vec::new();
    for index in 0..count {
        if !fs::try_exists(marker(&job.dir, index)).await? {
            pending.push(Pending { index, attempt: 0, ready: Instant::now() });
        } else {
            let (start, end) = block_range(job.manifest.total, job.manifest.block_size, index);
            job.options.transfer.add_completed(end - start + 1);
        }
    }
    let mut window = Window::new(job.options.connections);
    let mut tasks = JoinSet::new();
    let mut terminal = None;
    // Stop admitting work on cancellation or terminal failure, but drain active jobs
    // before dropping the destination lock.
    loop {
        if job.options.cancelled() && terminal.is_none() {
            terminal = Some(anyhow!("Download interrupted; rerun to resume"));
        }
        if terminal.is_none() {
            while tasks.len() < window.current {
                let Some(position) = pending.iter().position(|p| p.ready <= Instant::now()) else { break };
                let work = pending.swap_remove(position);
                let worker = job.clone();
                tasks.spawn(async move {
                    let result = worker.run(work.index).await;
                    (work, result)
                });
            }
        }
        if tasks.is_empty() && (pending.is_empty() || terminal.is_some()) { break; }
        let next_ready = if terminal.is_none() && tasks.len() < window.current {
            pending.iter().map(|p| p.ready).min()
        } else { None };
        let tick = (Instant::now() + Duration::from_millis(200))
            .min(next_ready.unwrap_or_else(|| Instant::now() + Duration::from_millis(200)));
        tokio::select! {
            result = tasks.join_next(), if !tasks.is_empty() => {
                match result {
                    Some(Ok((_work, Ok(())))) => window.success(),
                    Some(Ok((mut work, Err(e)))) => {
                        if terminal.is_none() {
                            if e.retry && work.attempt < job.options.retries {
                                window.failure();
                                work.ready = Instant::now() + delay(work.attempt, e.wait);
                                work.attempt += 1;
                                pending.push(work);
                            } else {
                                terminal = Some(e.error);
                            }
                        }
                    }
                    Some(Err(e)) => { if terminal.is_none() { terminal = Some(e.into()); } }
                    None => {}
                }
            }
            _ = sleep_until(tick) => {}
        }
    }
    if let Some(error) = terminal { return Err(error); }
    Ok(())
}

async fn stream(client: &Client, url: &Url, dir: &Path, options: &Options) -> Result<()> {
    ensure!(!fs::try_exists(dir.join("manifest.json")).await?, "Server no longer supports validated resume");
    let path = dir.join("stream.part");
    for attempt in 0..=options.retries {
        options.check()?;
        let response = get(client, url, false).await;
        let result = match response {
            Ok(response) if response.status() == StatusCode::OK => {
                let expected = response.content_length();
                options.transfer.set_total(expected.unwrap_or(0));
                options.transfer.reset_completed();
                let mut file = File::create(&path).await?;
                match write_body(response, &mut file, expected, options).await {
                    Ok(()) => { file.sync_all().await?; options.transfer.set_completed(file.metadata().await?.len()); return Ok(()); }
                    Err(e) => Err::<(), Failure>(e),
                }
            }
            Ok(response) => Err(Failure::status(&response)),
            Err(error) => Err(error),
        };
        if let Err(e) = result {
            if !e.retry || attempt == options.retries { return Err(e.error); }
            wait_interruptible(delay(attempt, e.wait), options).await?;
        }
    }
    unreachable!()
}

pub async fn download(url: &str, output: &Path, connections: u8) -> Result<()> {
    download_with_options(url, output, Options { connections, ..Options::default() }).await
}

pub async fn download_with_options(url: &str, output: &Path, options: Options) -> Result<()> {
    ensure!((1..=32).contains(&options.connections) && options.retries <= 10, "Invalid download options");
    let url = Url::parse(url)?;
    ensure!(matches!(url.scheme(), "http" | "https"), "Only HTTP(S) is supported");
    ensure!(!fs::try_exists(output).await?, "Output already exists");
    options.check()?;
    let dir = workspace(output);
    fs::create_dir_all(&dir).await?;
    let lock = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(dir.join("lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("Another process is using this destination")?;
    ensure!(!fs::try_exists(output).await?, "Output already exists");
    let client = Client::builder().connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30)).build()?;
    let probe = retry_get(&client, &url, true, &options).await?;
    let manifest = if probe.status() == StatusCode::PARTIAL_CONTENT {
        content_range(&probe).filter(|&(a,b,n)| a == 0 && b == 0 && n > 0)
            .and_then(|(_,_,total)| strong_etag(&probe).map(|etag| Manifest {
                version: 1, source: fingerprint(&url), effective: fingerprint(probe.url()),
                etag, total, block_size: block_size(total, options.connections),
            }))
    } else { None };
    drop(probe);
    let (payload, range_count) = if let Some(manifest) = manifest {
        let manifest = Arc::new(initialize(&dir, manifest).await?);
        let count = manifest.total.div_ceil(manifest.block_size);
        run_ranges(RangeJob {
            client, url, dir: dir.clone(), manifest, options: options.clone(),
        }).await?;
        (dir.join("payload.part"), count)
    } else {
        stream(&client, &url, &dir, &options).await?;
        (dir.join("stream.part"), 0)
    };
    options.check()?;
    fs::hard_link(&payload, output).await.context("Could not publish completed download; workspace retained")?;
    // Publishing is the commit point. Cleanup is best effort and cannot invalidate the result.
    let _ = fs::remove_file(&payload).await;
    let _ = fs::remove_file(dir.join("manifest.json")).await;
    for index in 0..range_count { let _ = fs::remove_file(marker(&dir, index)).await; }
    let _ = fs::remove_file(dir.join("stream.part")).await;
    // Keep the lock inode stable across concurrent processes.
    drop(lock);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_partition_covers_every_byte() {
        for total in [1, MIB + 13, 100 * MIB, u64::MAX] {
            let size = block_size(total, 8);
            let count = total.div_ceil(size);
            assert!(count <= MAX_BLOCKS);
            let mut next = 0;
            for index in 0..count {
                let (start, end) = block_range(total, size, index);
                assert_eq!(start, next);
                assert!(end >= start);
                next = end + 1;
            }
            assert_eq!(next, total);
        }
    }

    #[test]
    fn adaptive_window_recovers_and_respects_bounds() {
        let mut window = Window::new(8);
        assert_eq!(window.current, 4);
        window.failure();
        window.failure();
        window.failure();
        assert_eq!(window.current, 1);
        for _ in 0..100 { window.success(); }
        assert_eq!(window.current, 8);
        window.failure();
        assert_eq!(window.current, 4);
    }

    #[test]
    fn retry_policy_is_bounded() {
        assert!(transient(StatusCode::TOO_MANY_REQUESTS));
        assert!(transient(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!transient(StatusCode::NOT_FOUND));
        assert!(delay(2, None) > delay(1, None));
        assert_eq!(delay(0, Some(Duration::from_secs(3))), Duration::from_secs(3));
    }

    #[tokio::test]
    async fn resume_manifest_rejects_changed_resource() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = Manifest {
            version: 1, source: "source".into(), effective: "effective".into(),
            etag: "\"old\"".into(), total: 1024, block_size: 512,
        };
        initialize(dir.path(), manifest.clone()).await.unwrap();
        let changed = Manifest { etag: "\"new\"".into(), ..manifest.clone() };
        assert!(initialize(dir.path(), changed).await.is_err());
        let different_blocks = Manifest { block_size: 256, ..manifest.clone() };
        assert_eq!(initialize(dir.path(), different_blocks).await.unwrap(), manifest);
    }
}
