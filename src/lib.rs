use anyhow::{ensure, Context, Result};
use reqwest::{header, Client, Response, StatusCode};
use std::{path::Path, time::Duration};
use tokio::{fs::{self, File, OpenOptions}, io::{AsyncSeekExt, AsyncWriteExt}, task::JoinSet};

fn ranges(total: u64, connections: u8) -> Vec<(u64, u64)> {
    if total == 0 { return vec![]; }
    let count = total.min(u64::from(connections.max(1)));
    let width = total / count;
    let extra = total % count;
    let mut start = 0;
    (0..count).map(|i| {
        let len = width + u64::from(i < extra);
        let end = start + len - 1;
        let pair = (start, end);
        start += len;
        pair
    }).collect()
}

fn content_range(response: &Response) -> Option<(u64, u64, u64)> {
    let value = response.headers().get(header::CONTENT_RANGE)?.to_str().ok()?;
    let (span, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

async fn write_body(mut response: Response, file: &mut File, expected: Option<u64>) -> Result<()> {
    let mut written = 0u64;
    while let Some(chunk) = response.chunk().await? {
        written = written.checked_add(chunk.len() as u64).context("Size overflow")?;
        ensure!(expected.map_or(true, |n| written <= n), "Response exceeded expected size");
        file.write_all(&chunk).await?;
    }
    ensure!(expected.map_or(true, |n| written == n), "Incomplete response");
    file.flush().await?;
    Ok(())
}

pub async fn download(url: &str, output: &Path, connections: u8) -> Result<()> {
    ensure!((1..=32).contains(&connections), "Connections must be between 1 and 32");
    let parsed = reqwest::Url::parse(url)?;
    ensure!(matches!(parsed.scheme(), "http" | "https"), "Only HTTP(S) is supported");
    ensure!(!fs::try_exists(output).await?, "Output already exists");
    let client = Client::builder().connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30)).build()?;
    let mut probe = client.get(parsed.clone()).header(header::RANGE, "bytes=0-0")
        .header(header::ACCEPT_ENCODING, "identity").send().await?;
    let validator = probe.headers().get(header::ETAG).cloned()
        .filter(|v| v.to_str().map_or(false, |s| s.starts_with('"') && s.ends_with('"')));
    let parallel = if probe.status() == StatusCode::PARTIAL_CONTENT {
        content_range(&probe).filter(|&(a,b,n)| a == 0 && b == 0 && n > 0)
            .map(|(_,_,n)| n).zip(validator)
    } else { None };
    let mut name = output.as_os_str().to_os_string();
    name.push(".part");
    let temporary = std::path::PathBuf::from(name);
    let mut file = OpenOptions::new().write(true).create_new(true).open(&temporary).await?;
    let result: Result<()> = async {
        if let Some((total, etag)) = parallel {
            drop(probe);
            file.set_len(total).await?;
            let mut tasks = JoinSet::new();
            for (start, end) in ranges(total, connections) {
                let client = client.clone();
                let url = parsed.clone();
                let path = temporary.clone();
                let etag = etag.clone();
                tasks.spawn(async move {
                    let response = client.get(url)
                        .header(header::RANGE, format!("bytes={start}-{end}"))
                        .header(header::IF_MATCH, etag.clone())
                        .header(header::ACCEPT_ENCODING, "identity").send().await?;
                    ensure!(response.status() == StatusCode::PARTIAL_CONTENT, "Server rejected byte range");
                    ensure!(content_range(&response) == Some((start,end,total)), "Unexpected Content-Range");
                    ensure!(response.headers().get(header::ETAG) == Some(&etag), "Resource changed");
                    let mut part = OpenOptions::new().write(true).open(path).await?;
                    part.seek(std::io::SeekFrom::Start(start)).await?;
                    write_body(response, &mut part, Some(end-start+1)).await
                });
            }
            while let Some(result) = tasks.join_next().await {
                if let Err(error) = result.map_err(anyhow::Error::from).and_then(|r| r) {
                    tasks.shutdown().await;
                    return Err(error);
                }
            }
        } else {
            if probe.status() != StatusCode::OK {
                probe = client.get(parsed).header(header::ACCEPT_ENCODING, "identity").send().await?;
            }
            ensure!(probe.status() == StatusCode::OK, "Unexpected HTTP status: {}", probe.status());
            let expected = probe.content_length();
            write_body(probe, &mut file, expected).await?;
        }
        file.sync_all().await?;
        Ok(())
    }.await;
    drop(file);
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary).await;
        return Err(error);
    }
    // Hard-link publishes the completed file without overwriting an existing destination.
    fs::hard_link(&temporary, output).await.context("Could not publish completed download; .part retained")?;
    fs::remove_file(&temporary).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn splits_evenly() {
        assert_eq!(ranges(10, 3), vec![(0,3),(4,6),(7,9)]);
    }
    #[test]
    fn handles_small_and_empty_files() {
        assert_eq!(ranges(2,8), vec![(0,0),(1,1)]);
        assert!(ranges(0,8).is_empty());
    }
}
