# Jetstream

Early Rust HTTP download engine. Parallel byte ranges with strong ETag validation and streaming fallback.

Run: `cargo run -- https://example.com/file -o file --connections 8`

Planned: persistent queue, pause/resume, retries, speed limits, desktop UI and browser extension.

Experimental; not production-ready.
