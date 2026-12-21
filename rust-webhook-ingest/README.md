# Rust Concurrent Webhook & Event Processor

Production-style webhook ingestion service built with **Rust**, **Axum**, **Tokio**, and **SQLite (WAL mode)**.

## Key Engineering Highlights
- **Constant-Time HMAC-SHA256 Auth (`X-Signature-256`)** — rejects tampered or unsigned requests (`401 Unauthorized`).
- **Idempotent Deduplication** — prevents double-processing duplicate webhook deliveries via `idempotency_key`.
- **Bounded Queue Backpressure (`429 Too Many Requests`)** — reserves a Tokio `mpsc` permit *before* persisting to SQLite so traffic spikes shed load cleanly with zero orphan DB rows.
- **Concurrent Worker Pool + Exponential Backoff + Dead-Letter Queue** — retries transient failures automatically and isolates permanent failures (`dead_letter`).
- **Live Telemetry Dashboard (`GET /`) & Metrics (`GET /metrics`)** — real-time visibility and 1-click burst testing.

## Quick Start
```bash
cargo test
cargo run --release
# Open http://127.0.0.1:8080
```
