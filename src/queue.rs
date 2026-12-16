//! Persistent queue. One runner per database; other processes may enqueue or pause.
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::{fs::File, path::{Path, PathBuf}, time::{Duration, SystemTime, UNIX_EPOCH}};

pub struct Queue { db: Connection, path: PathBuf }

#[derive(Debug, Clone)]
pub struct Job {
    pub id: i64,
    pub url: String,
    pub output: String,
    pub connections: u8,
    pub retries: u8,
    pub rate: u64,
    pub priority: i64,
    pub not_before: i64,
    pub state: String,
    pub received: u64,
    pub completed: u64,
    pub total: u64,
    pub error: Option<String>,
}

pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job { id:r.get(0)?, url:r.get(1)?, output:r.get(2)?, connections:r.get(3)?,
        retries:r.get(4)?, rate:r.get(5)?, priority:r.get(6)?, not_before:r.get(7)?,
        state:r.get(8)?, received:r.get(9)?, completed:r.get(10)?, total:r.get(11)?, error:r.get(12)? })
}
const COLUMNS: &str = "id,url,output,connections,retries,rate,priority,not_before,state,received,completed,total,error";

impl Queue {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT NOT NULL, output TEXT NOT NULL,
                connections INTEGER NOT NULL CHECK(connections BETWEEN 1 AND 32),
                retries INTEGER NOT NULL CHECK(retries BETWEEN 0 AND 10),
                rate INTEGER NOT NULL CHECK(rate>=0), priority INTEGER NOT NULL,
                not_before INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN
                    ('queued','running','pausing','paused','failed','completed')),
                received INTEGER NOT NULL DEFAULT 0, completed INTEGER NOT NULL DEFAULT 0,
                total INTEGER NOT NULL DEFAULT 0, error TEXT
            );
            CREATE INDEX IF NOT EXISTS jobs_due ON jobs(state,not_before,priority);
            CREATE UNIQUE INDEX IF NOT EXISTS active_destination ON jobs(output)
                WHERE state != 'completed';")?;
        Ok(Self { db, path: std::fs::canonicalize(path)? })
    }

    pub fn add(&self, url: &str, output: &Path, connections: u8, retries: u8,
        rate: u64, priority: i64, not_before: i64) -> Result<i64> {
        let parsed = reqwest::Url::parse(url)?;
        ensure!(matches!(parsed.scheme(), "http" | "https"), "Only HTTP(S) URLs are supported");
        let name = output.file_name().context("Missing output filename")?;
        let parent = output.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        let output = std::fs::canonicalize(parent)?.join(name);
        ensure!(!output.exists(), "Output already exists");
        let output = output.to_str().context("Output path must be UTF-8")?;
        self.db.execute("INSERT INTO jobs(url,output,connections,retries,rate,priority,not_before,state)
            VALUES (?1,?2,?3,?4,?5,?6,?7,'queued')",
            params![url,output,connections,retries,rate,priority,not_before])?;
        Ok(self.db.last_insert_rowid())
    }

    pub fn list(&self) -> Result<Vec<Job>> {
        let mut stmt = self.db.prepare(&format!("SELECT {COLUMNS} FROM jobs ORDER BY id"))?;
        let rows = stmt.query_map([], row)?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
    pub fn state(&self, id: i64) -> Result<String> {
        Ok(self.db.query_row("SELECT state FROM jobs WHERE id=?1", [id], |r| r.get(0))?)
    }
    pub fn pause(&self, id: i64) -> Result<()> {
        let n = self.db.execute("UPDATE jobs SET state=CASE WHEN state='running' THEN 'pausing' ELSE 'paused' END
            WHERE id=?1 AND state IN ('queued','running')", [id])?;
        ensure!(n == 1, "Job is not queued or running");
        Ok(())
    }
    pub fn resume(&self, id: i64) -> Result<()> {
        let n = self.db.execute("UPDATE jobs SET state='queued',error=NULL WHERE id=?1 AND state IN ('paused','failed')", [id])?;
        ensure!(n == 1, "Job is not paused or failed");
        Ok(())
    }
    pub fn remove(&self, id: i64) -> Result<()> {
        let n = self.db.execute("DELETE FROM jobs WHERE id=?1 AND state NOT IN ('running','pausing')", [id])?;
        ensure!(n == 1, "Job is active or does not exist");
        Ok(())
    }
    /// Hold the returned file for the entire runner lifetime.
    pub fn runner_lock(&self) -> Result<File> {
        let mut lock_path = self.path.as_os_str().to_os_string();
        lock_path.push(".runner.lock");
        let file = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(lock_path)?;
        fs2::FileExt::try_lock_exclusive(&file).context("A queue runner is already active")?;
        self.db.execute("UPDATE jobs SET state=CASE WHEN state='pausing' THEN 'paused' ELSE 'queued' END
            WHERE state IN ('running','pausing')", [])?;
        Ok(file)
    }
    /// Caller must hold runner_lock.
    pub fn claim(&mut self, at: i64) -> Result<Option<Job>> {
        let tx = self.db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let job = tx.query_row(&format!("SELECT {COLUMNS} FROM jobs WHERE state='queued' AND not_before<=?1
            ORDER BY priority DESC,not_before,id LIMIT 1"), [at], row).optional()?;
        if let Some(ref job) = job {
            tx.execute("UPDATE jobs SET state='running',received=0,completed=0,total=0,error=NULL WHERE id=?1", [job.id])?;
        }
        tx.commit()?;
        Ok(job)
    }
    pub fn progress(&self, id: i64, received: u64, completed: u64, total: u64) -> Result<()> {
        // SQLite INTEGER is signed; saturate display counters above its range.
        let cap = |n: u64| n.min(i64::MAX as u64) as i64;
        self.db.execute("UPDATE jobs SET received=?2,completed=?3,total=?4 WHERE id=?1",
            params![id,cap(received),cap(completed),cap(total)])?;
        Ok(())
    }
    pub fn finish(&self, id: i64, success: bool, interrupted: bool, error: Option<&str>) -> Result<()> {
        self.db.execute("UPDATE jobs SET state=CASE WHEN ?2 THEN 'completed'
            WHEN state='pausing' THEN 'paused' WHEN ?3 THEN 'queued' ELSE 'failed' END,
            error=?4 WHERE id=?1 AND state IN ('running','pausing')",
            params![id,success,interrupted,error])?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn priority_schedule_pause_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.db");
        let mut q = Queue::open(&path).unwrap();
        let low = q.add("https://example.com/a",&dir.path().join("a"),8,4,0,1,0).unwrap();
        let high = q.add("https://example.com/b",&dir.path().join("b"),8,4,0,9,0).unwrap();
        let future = q.add("https://example.com/c",&dir.path().join("c"),8,4,0,99,100).unwrap();
        let lock = q.runner_lock().unwrap();
        assert!(Queue::open(&path).unwrap().runner_lock().is_err());
        assert_eq!(q.claim(1).unwrap().unwrap().id, high);
        q.pause(high).unwrap();
        q.finish(high,false,false,None).unwrap();
        assert_eq!(q.state(high).unwrap(),"paused");
        assert_eq!(q.claim(1).unwrap().unwrap().id,low);
        drop(lock); drop(q);
        let mut q = Queue::open(&path).unwrap();
        let _lock = q.runner_lock().unwrap();
        assert_eq!(q.claim(1).unwrap().unwrap().id,low);
        q.finish(low,true,false,None).unwrap();
        assert!(q.claim(99).unwrap().is_none());
        assert_eq!(q.claim(100).unwrap().unwrap().id,future);
    }
}
