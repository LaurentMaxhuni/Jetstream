use std::{io::{BufRead, BufReader, Write}, net::TcpListener, sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}}, thread};
use jetstream::{download_with_options, Options};

fn server(data: Arc<Vec<u8>>, fail_first: bool) -> (String, Arc<AtomicUsize>, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let failures = Arc::new(AtomicUsize::new(0));
    let count = failures.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = stop.clone();
    let handle = thread::spawn(move || {
        while !stop_thread.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    socket.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
                    socket.set_write_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
                    let data = data.clone();
                    let count = count.clone();
                    thread::spawn(move || {
                        let mut reader = BufReader::new(socket.try_clone().unwrap());
                        let mut range = None;
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" { break; }
                            if let Some(v) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                let (a,b) = v.trim().split_once('-').unwrap();
                                range = Some((a.parse::<usize>().unwrap(),b.parse::<usize>().unwrap()));
                            }
                        }
                        if let Some((a,b)) = range {
                            if fail_first && b > a && count.fetch_add(1, Ordering::SeqCst) == 0 {
                                let _ = write!(socket,"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                                return;
                            }
                            let _ = write!(socket,"HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",a,b,data.len(),b-a+1);
                            let _ = socket.write_all(&data[a..=b]);
                        } else {
                            let _ = write!(socket,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",data.len());
                            let _ = socket.write_all(&data);
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(std::time::Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });
    (format!("http://{addr}/file"), failures, stop, handle)
}

#[tokio::test]
async fn retries_and_reassembles_ranges() {
    let data = Arc::new((0..3*1024*1024+17).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (url, calls, stop, handle) = server(data.clone(), true);
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("result.bin");
    let result = download_with_options(&url, &output, Options { connections: 4, retries: 2, ..Options::default() }).await;
    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
    result.unwrap();
    assert_eq!(std::fs::read(output).unwrap().as_slice(), data.as_slice());
    assert!(calls.load(Ordering::SeqCst) >= 5);
}

#[tokio::test]
async fn resumes_only_unfinished_blocks() {
    let data = Arc::new((0..3*1024*1024+17).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (url, calls, stop, handle) = server(data.clone(), true);
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("result.bin");
    let first = download_with_options(&url, &output, Options {
        connections: 4, retries: 0, ..Options::default()
    }).await;
    assert!(first.is_err());
    assert!(!output.exists());
    let before = calls.load(Ordering::SeqCst);
    assert_eq!(before, 4);
    let second = download_with_options(&url, &output, Options {
        connections: 2, retries: 1, ..Options::default()
    }).await;
    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
    second.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst) - before, 1);
    assert_eq!(std::fs::read(output).unwrap().as_slice(), data.as_slice());
}

#[test]
fn cli_queue_download_lifecycle() {
    use std::process::Command;
    let data = Arc::new(vec![42u8; 1024 * 1024 + 17]);
    let (url, _, stop, handle) = server(data.clone(), false);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("queue.sqlite3");
    let output = dir.path().join("download.bin");
    let cli = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_jetstream"))
            .arg("--db").arg(&db).args(args).output().unwrap();
        assert!(result.status.success(), "{:?}: {}", args, String::from_utf8_lossy(&result.stderr));
        String::from_utf8(result.stdout).unwrap()
    };
    let result = cli(&["add", &url, "-o", output.to_str().unwrap(), "--connections", "2"]);
    assert!(result.contains("Queued #1"));
    cli(&["pause", "1"]);
    assert!(cli(&["list"]).contains("paused"));
    cli(&["run"]);
    assert!(!output.exists());
    cli(&["resume", "1"]);
    cli(&["run"]);
    assert!(cli(&["list"]).contains("completed"));
    assert_eq!(std::fs::read(&output).unwrap().as_slice(), data.as_slice());
    cli(&["remove", "1"]);
    assert!(cli(&["list"]).is_empty());
    assert!(output.exists());
    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
}
