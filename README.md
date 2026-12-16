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

Phase 2: adaptive range scheduling, retries and CLI interruption/resume. No desktop pause/resume controls or speed-based tuning yet. Planned: persistent queue, rate limiting, desktop UI and browser integration.

Run tests with `cargo test`. Experimental; not production-ready.
