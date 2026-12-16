#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
use anyhow::Result;
use jetstream::{queue::{now, Queue}, transfer::Transfer, Options};
use serde::{Deserialize, Serialize};
use std::{path::{Path, PathBuf}, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}, time::Duration};
use tauri::{Manager, State};

struct AppState { db: PathBuf, worker_error: Arc<Mutex<Option<String>>> }

#[derive(Serialize)]
struct Download {
    id: i64, output: String, state: String, priority: i64, not_before: i64,
    received: u64, completed: u64, total: u64, rate: u64, connections: u8,
    error: Option<String>,
}
#[derive(Serialize)]
struct Dashboard { jobs: Vec<Download>, worker_error: Option<String> }

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NewDownload {
    url: String, output: String, connections: u8, retries: u8,
    limit: u32, priority: i64, delay: u32,
}
fn error(e: impl std::fmt::Display) -> String { e.to_string() }

#[tauri::command]
async fn dashboard(state: State<'_, AppState>) -> std::result::Result<Dashboard, String> {
    let path = state.db.clone();
    let worker_error = state.worker_error.lock().map_err(error)?.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let jobs = Queue::open(&path).map_err(error)?.list().map_err(error)?
            .into_iter().map(|j| Download { id:j.id, output:j.output, state:j.state,
                priority:j.priority, not_before:j.not_before, received:j.received,
                completed:j.completed, total:j.total, rate:j.rate, connections:j.connections,
                error:j.error.map(|_| "Download failed. Retry or inspect the CLI database for details.".into()) }).collect();
        Ok(Dashboard { jobs, worker_error })
    }).await.map_err(error)?
}

#[tauri::command]
async fn add_download(state: State<'_, AppState>, request: NewDownload) -> std::result::Result<i64,String> {
    let path = state.db.clone();
    tauri::async_runtime::spawn_blocking(move || {
        if request.limit > 1_000_000 || request.delay > 31_536_000 { return Err("Invalid limit or delay".into()); }
        if !Path::new(&request.output).is_absolute() { return Err("Choose an absolute destination path".into()); }
        Queue::open(&path).map_err(error)?.add(&request.url,Path::new(&request.output),request.connections,
            request.retries,u64::from(request.limit)*1024,request.priority,now()+i64::from(request.delay)).map_err(error)
    }).await.map_err(error)?
}

#[tauri::command]
async fn control_download(state: State<'_, AppState>, id: i64, action: String) -> std::result::Result<(),String> {
    let path = state.db.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let q = Queue::open(&path).map_err(error)?;
        match action.as_str() {
            "pause" => q.pause(id), "resume" => q.resume(id), "remove" => q.remove(id),
            _ => return Err("Unknown download action".into()),
        }.map_err(error)
    }).await.map_err(error)?
}

async fn worker(mut queue: Queue) -> Result<()> {
    loop {
        let Some(job) = queue.claim(now())? else {
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let transfer = Arc::new(Transfer::new(job.rate));
        let options = Options { connections:job.connections,retries:job.retries,cancel:cancel.clone(),transfer:transfer.clone() };
        let future = jetstream::download_with_options(&job.url,Path::new(&job.output),options);
        tokio::pin!(future);
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        let mut db_error = None;
        let result = loop {
            tokio::select! {
                result = &mut future => break result,
                _ = tick.tick() => {
                    let snapshot = transfer.snapshot();
                    let update = (|| -> Result<()> {
                        if queue.state(job.id)? == "pausing" { cancel.store(true,Ordering::Relaxed); }
                        queue.progress(job.id,snapshot.received,snapshot.completed,snapshot.total)
                    })();
                    if let Err(e) = update {
                        cancel.store(true,Ordering::Relaxed);
                        db_error = Some(e);
                    }
                }
            }
        };
        if let Some(e) = db_error { return Err(e); }
        let s = transfer.snapshot();
        queue.progress(job.id,s.received,s.completed,s.total)?;
        // Do not persist potentially sensitive request URLs in error messages.
        let message = result.as_ref().err().map(|_| "Transfer interrupted or failed");
        queue.finish(job.id,result.is_ok(),false,message)?;
    }
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            let dir = app.path().app_data_dir()?;
            std::fs::create_dir_all(&dir)?;
            let db = dir.join("queue.sqlite3");
            let queue = Queue::open(&db)?;
            let lock = queue.runner_lock()?;
            let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
            let worker_error = Arc::new(Mutex::new(None));
            let status = worker_error.clone();
            std::thread::Builder::new().name("jetstream-queue".into()).spawn(move || {
                let _lock = lock;
                if runtime.block_on(worker(queue)).is_err() {
                    if let Ok(mut s) = status.lock() { *s = Some("Queue worker stopped. Restart Jetstream to recover.".into()); }
                }
            })?;
            app.manage(AppState { db, worker_error });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![dashboard,add_download,control_download])
        .run(tauri::generate_context!())
        .expect("Could not start Jetstream");
}
