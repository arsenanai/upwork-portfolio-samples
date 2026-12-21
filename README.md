# Backend & AI Systems Portfolio Samples

Production-style engineering demos showcasing **Rust high-throughput systems**, **PHP 8.4 async pipelines**, and **structured AI agent workflows**.

## Projects

### 1. [Rust Concurrent Webhook & Event Processor](./rust-webhook-ingest)
High-throughput webhook ingestion service built with **Rust**, **Axum**, **Tokio**, and **SQLite (WAL mode)**.
- Constant-time HMAC-SHA256 verification (`X-Signature-256`)
- Idempotent deduplication via `idempotency_key`
- Bounded `mpsc` queue backpressure (`429 Too Many Requests`) before DB persistence
- Async worker pool with exponential backoff and dead-letter isolation (`dead_letter`)
- Live telemetry dashboard & burst testing UI

![Rust Webhook Ingest Dashboard](./portfolio-screenshots/rust-webhook-dashboard.png)

### 2. [PHP 8.4 AI Lead & Support Triage Pipeline](./php-ai-triage)
Async webhook ingestion, queue worker, and structured AI classification service in modern **PHP 8.4** + **SQLite (WAL mode)**.
- Idempotent webhook ingest (`POST /api/webhooks/triage`)
- Atomic queue batch claiming with exponential backoff and dead-letter queue
- Strict JSON schema validation (`TriageResult`: `intent`, `urgency`, `sentiment`, `confidence`, `recommended_action`)
- OpenAI-compatible `/v1/chat/completions` integration with deterministic local demo fallback

![PHP AI Triage Dashboard](./portfolio-screenshots/php-ai-triage-dashboard.png)
