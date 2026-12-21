# PHP 8.4 AI Lead & Support Triage Pipeline

Production-style async webhook ingestion, queue worker, and structured AI classification service in modern **PHP 8.4** + **SQLite (WAL mode)**.

## Key Engineering Highlights
- **Idempotent Webhook Ingest (`POST /api/webhooks/triage`)** — deduplicates repeated webhook deliveries via `idempotency_key`.
- **Async Queue Worker + Retry / Dead-Letter Queue** — atomic batch claiming, exponential backoff, and dead-letter isolation (`dead_letter`).
- **Strict AI JSON Schema Validation (`TriageResult`)** — validates untrusted LLM outputs (`intent`, `urgency`, `sentiment`, `confidence` bounds) before persisting.
- **Zero-Key Demo Mode + Real OpenAI Support** — works out-of-the-box offline/locally, or calls any OpenAI-compatible `/v1/chat/completions` endpoint when `OPENAI_API_KEY` is set.
- **Live Operations Dashboard (`GET /`)** — enqueue presets, trigger worker batches, and inspect real-time metrics.

## Quick Start
```bash
php tests/run.php
php -S 127.0.0.1:8081 -t public
# Open http://127.0.0.1:8081
```
