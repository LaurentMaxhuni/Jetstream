# Jetstream

Native Rust HTTP download engine (early development).

## Usage

```sh
cargo run --release -- https://example.com/file -o file.zip --connections 8 --retries 4
```

- Adaptive concurrency starts at up to four requests, grows on successful blocks and halves after retryable failures. The connection setting is an upper bound, not a fixed number.
- Range jobs retry transient network failures and HTTP 408, 429 and 5xx responses with bounded exponential backoff. Numeric Retry-After is honored up to two minutes.
- Ctrl+C stops admitting new blocks and retains completed blocks. Repeat the same URL and output path to resume. Active network reads may take up to the configured read timeout to stop.
- Validated resume requires HTTP byte ranges and a strong ETag. A changed resource is rejected; move the corresponding .jetstream directory aside before restarting. Without a strong ETag, streaming retries restart from byte zero.
- Workspace data is stored beside the destination in <output>.jetstream. URL fingerprints are stored instead of full URLs. The small lock file is retained even after successful publication; remove the directory only when no download is running.
- The completed file is published without replacing an existing destination using a hard link. Filesystems without hard-link support retain the completed workspace instead.
- No checksum against an external trusted digest is performed.

## Status

Phase 3: adaptive range scheduling, retries, persistent resume, SQLite queue, scheduling, payload pacing and live CLI statistics. Desktop UI and browser integration are planned.

Run tests with `cargo test`. Experimental; not production-ready.

## Phase 3: persistent download management (v0.3.0)

Existing direct CLI syntax remains available. Use `--limit 2048` to cap payload consumption to approximately 2 MiB/s across the range workers of one download.

```sh
cargo run --release -- add https://example.com/file -o file.zip --priority 10 --limit 2048
cargo run --release -- add https://example.com/other -o other.zip --delay 3600
cargo run --release -- list
cargo run --release -- run --watch
# In another terminal (same working directory):
cargo run --release -- pause 1
cargo run --release -- resume 1
```

The queue lives in .jetstream-queue.sqlite3 in the current directory; override with --db PATH. It stores full URLs (which may contain credentials); protect the DB and its WAL files. A single runner processes jobs sequentially by highest priority then earliest eligible time. It recovers interrupted running jobs on restart. Without --watch the runner exits when no jobs are due. Scheduling is not an OS background service: a runner must be active. Pause requests are cooperative; resume retains validated range blocks. Remove deletes only the queue record, not downloaded files or resume data. A crash between final file publication and recording completion may leave a job failed with an existing output; inspect the file manually.

Live stats show payload bytes received (including retried bytes), durable completed blocks, approximate speed and ETA. Streaming committed bytes only update at completion; ETA is an estimate. The limiter paces application reads/writes, not the underlying network socket, so buffering may temporarily exceed the configured rate. No aggregate cap across independent runner databases or direct downloads.

Tests: queue priority, delayed eligibility, pause/resume state, runner lock, crash recovery, shared pacing and HTTP reassembly. Desktop UI, browser integration and performance benchmarking remain planned.

## Phase 4: native desktop app (v0.4.0)

The Tauri 2 + React/TypeScript GUI directly uses the existing Rust engine and SQLite queue. Install the Tauri platform prerequisites (https://v2.tauri.app/start/prerequisites/), Node.js 22, and Rust stable, then:

```sh
cd desktop
npm install
npm run desktop
```

Use `npm run package` for a local native bundle or `npm run build:binary` for a binary-only build. These scripts generate native icons from the SVG source first. Desktop CI builds binaries on Windows, Linux, and macOS. The GUI has an automatic single-job queue runner, native save dialog, filters, search, light/dark appearance, live transfer statistics, scheduling and per-download settings. Its database is in the OS app-data directory, separate from the CLI default; use CLI `--db` with that path for inspection only while the GUI is running. Exiting the app interrupts downloads; restart recovers queued work. Resume still requires strong ETags. No tray service, installer distribution, or browser extension yet. Full URLs remain in the local database; protect it accordingly.
