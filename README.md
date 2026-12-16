# Jetstream

A native download manager focused on throughput, reliability, and a lightweight desktop experience.

## Development direction

- Rust download engine with asynchronous HTTP transfers.
- Parallel byte ranges when the server supports them; streaming fallback otherwise.
- CLI for engine development, followed by a Tauri desktop app and browser integration.
- Future work: persistent queue, pause/resume across restarts, retries, rate limiting, and bandwidth-aware scheduling.

This is an early development project, not a production-ready download manager.
