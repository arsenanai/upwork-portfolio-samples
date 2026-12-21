use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

use crate::db::EventStore;
use crate::models::{EventStatus, IngestEventRequest, IngestResponse, WorkItem};
use crate::security::verify_signature;

/// Shared application state injected into Axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub store: EventStore,
    pub tx: mpsc::Sender<WorkItem>,
    pub queue_capacity: usize,
    pub hmac_secret: Vec<u8>,
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub status: Option<String>,
    pub limit: Option<usize>,
}

/// Builds the Axum router with all HTTP routes and middleware.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(dashboard_html))
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics))
        .route("/v1/events", post(ingest_event).get(list_events))
        .route("/v1/events/{id}", get(get_event))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok", "service": "rust-webhook-ingest" }))
}

async fn metrics(State(state): State<AppState>) -> Response {
    let store = state.store.clone();
    let cap = state.queue_capacity;
    let avail = state.tx.capacity();

    match tokio::task::spawn_blocking(move || store.metrics(cap, avail)).await {
        Ok(Ok(snapshot)) => (StatusCode::OK, Json(snapshot)).into_response(),
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("task error: {err}") })),
        )
            .into_response(),
    }
}

async fn ingest_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(sig_header) = headers
        .get("x-signature-256")
        .and_then(|v| v.to_str().ok())
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing X-Signature-256 header" })),
        )
            .into_response();
    };

    if !verify_signature(&state.hmac_secret, &body, sig_header) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid HMAC-SHA256 signature" })),
        )
            .into_response();
    }

    let req: IngestEventRequest = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid JSON payload: {err}") })),
            )
                .into_response();
        }
    };

    if req.source.trim().is_empty() || req.event_type.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "source and event_type must not be empty" })),
        )
            .into_response();
    }

    // 1) Deduplicate on idempotency key before acquiring a queue slot.
    if let Some(ref idem_key) = req.idempotency_key {
        let store = state.store.clone();
        let key_owned = idem_key.clone();
        match tokio::task::spawn_blocking(move || store.find_by_idempotency_key(&key_owned)).await {
            Ok(Ok(Some((existing_id, existing_status)))) => {
                return (
                    StatusCode::OK,
                    Json(IngestResponse {
                        accepted: true,
                        duplicate: true,
                        event_id: existing_id,
                        status: existing_status,
                    }),
                )
                    .into_response();
            }
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": err })),
                )
                    .into_response();
            }
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("db task error: {err}") })),
                )
                    .into_response();
            }
        }
    }

    // 2) Reserve bounded queue slot first so saturated bursts return 429 cleanly without orphan DB rows.
    let permit = match state.tx.try_reserve() {
        Ok(permit) => permit,
        Err(mpsc::error::TrySendError::Full(())) => {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [("Retry-After", "1")],
                Json(json!({ "error": "ingest queue saturated; retry later" })),
            )
                .into_response();
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "worker pool unavailable" })),
            )
                .into_response();
        }
    };

    let event_id = Uuid::new_v4().to_string();
    let store = state.store.clone();
    let id_clone = event_id.clone();
    let idem_clone = req.idempotency_key.clone();
    let source_clone = req.source.clone();
    let type_clone = req.event_type.clone();
    let payload_clone = req.payload.clone();

    let insert_res = tokio::task::spawn_blocking(move || {
        store.insert_queued(
            &id_clone,
            idem_clone.as_deref(),
            &source_clone,
            &type_clone,
            &payload_clone,
        )
    })
    .await;

    match insert_res {
        Ok(Ok(())) => {
            permit.send(WorkItem {
                event_id: event_id.clone(),
                source: req.source,
                event_type: req.event_type,
                payload: req.payload,
            });
            (
                StatusCode::ACCEPTED,
                Json(IngestResponse {
                    accepted: true,
                    duplicate: false,
                    event_id,
                    status: EventStatus::Queued,
                }),
            )
                .into_response()
        }
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db task error: {err}") })),
        )
            .into_response(),
    }
}

async fn list_events(State(state): State<AppState>, Query(q): Query<ListQuery>) -> Response {
    let status_filter = q.status.as_deref().map(EventStatus::parse);
    let limit = q.limit.unwrap_or(50);
    let store = state.store.clone();

    match tokio::task::spawn_blocking(move || store.list_events(status_filter, limit)).await {
        Ok(Ok(events)) => (StatusCode::OK, Json(json!({ "events": events }))).into_response(),
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db task error: {err}") })),
        )
            .into_response(),
    }
}

async fn get_event(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.get_event(&id)).await {
        Ok(Ok(Some(event))) => (StatusCode::OK, Json(event)).into_response(),
        Ok(Ok(None)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "event not found" })),
        )
            .into_response(),
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("db task error: {err}") })),
        )
            .into_response(),
    }
}

async fn dashboard_html() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

const DASHBOARD_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Rust Webhook Ingest — Live Telemetry</title>
  <style>
    :root { --bg:#0b1020; --card:#131b31; --border:#253154; --text:#e6ecf8; --muted:#8f9ec2; --accent:#f97316; --ok:#22c55e; --warn:#eab308; --bad:#ef4444; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background:var(--bg); color:var(--text); padding:24px; }
    .wrap { max-width:1120px; margin:0 auto; }
    .top { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:20px; }
    h1 { margin:0; font-size:22px; display:flex; align-items:center; gap:10px; }
    .pill { font-size:12px; background:#231814; color:#fdba74; border:1px solid #7c2d12; padding:3px 10px; border-radius:999px; }
    .actions { display:flex; flex-wrap:wrap; gap:8px; }
    button { background:#1e293b; color:var(--text); border:1px solid var(--border); padding:9px 14px; border-radius:8px; cursor:pointer; font-weight:600; font-size:13px; }
    button:hover { border-color:var(--accent); }
    button.primary { background:var(--accent); border-color:var(--accent); color:#0b1020; }
    .grid { display:grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap:12px; margin-bottom:20px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:14px 16px; }
    .label { color:var(--muted); font-size:12px; text-transform:uppercase; letter-spacing:0.05em; }
    .val { font-size:26px; font-weight:700; margin-top:6px; }
    table { width:100%; border-collapse:collapse; background:var(--card); border:1px solid var(--border); border-radius:12px; overflow:hidden; }
    th, td { text-align:left; padding:10px 12px; border-bottom:1px solid var(--border); font-size:13px; }
    th { color:var(--muted); font-weight:600; background:#10172a; }
    .badge { padding:2px 8px; border-radius:999px; font-size:11px; font-weight:700; text-transform:uppercase; }
    .processed { background:#052e16; color:#86efac; }
    .queued, .processing { background:#172554; color:#93c5fd; }
    .retrying { background:#422006; color:#fde047; }
    .dead_letter { background:#450a0a; color:#fca5a5; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size:12px; }
    #log { margin: 0 0 16px 0; color: var(--muted); font-size: 13px; min-height: 20px; }
  </style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <div>
      <h1>Rust Concurrent Webhook Ingest <span class="pill">Axum + Tokio + SQLite WAL</span></h1>
      <div style="color:var(--muted);font-size:13px;margin-top:4px;">HMAC-SHA256 verification · Idempotency deduplication · Bounded backpressure (429) · Exponential retry + DLQ</div>
    </div>
    <div class="actions">
      <button class="primary" onclick="sendSingle(false)">Send Signed Event</button>
      <button onclick="sendDuplicate()">Test Idempotency</button>
      <button onclick="sendRetry()">Simulate Retry → Success</button>
      <button onclick="sendDeadLetter()">Simulate Dead-Letter</button>
      <button onclick="sendBurst(200)">Run 200-Event Burst</button>
    </div>
  </div>
  <div id="log">Ready.</div>
  <div class="grid">
    <div class="card"><div class="label">Total Events</div><div class="val" id="m-total">0</div></div>
    <div class="card"><div class="label">Processed</div><div class="val" style="color:var(--ok)" id="m-ok">0</div></div>
    <div class="card"><div class="label">Retrying</div><div class="val" style="color:var(--warn)" id="m-retry">0</div></div>
    <div class="card"><div class="label">Dead Letter</div><div class="val" style="color:var(--bad)" id="m-dlq">0</div></div>
    <div class="card"><div class="label">Avg Latency</div><div class="val" id="m-lat">0 ms</div></div>
    <div class="card"><div class="label">Queue Free</div><div class="val" id="m-q">0</div></div>
  </div>
  <table>
    <thead><tr><th>Event ID</th><th>Source</th><th>Type</th><th>Status</th><th>Attempts</th><th>Latency</th><th>Idempotency Key</th></tr></thead>
    <tbody id="rows"></tbody>
  </table>
</div>
<script>
const DEMO_SECRET = "dev-webhook-secret";
let lastIdem = "idem-demo-1";

async function sign(body) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", enc.encode(DEMO_SECRET), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = await crypto.subtle.sign("HMAC", key, enc.encode(body));
  return "sha256=" + Array.from(new Uint8Array(sig)).map(b => b.toString(16).padStart(2, "0")).join("");
}

async function postEvent(obj) {
  const body = JSON.stringify(obj);
  const sig = await sign(body);
  const res = await fetch("/v1/events", { method: "POST", headers: { "Content-Type": "application/json", "X-Signature-256": sig }, body });
  return { status: res.status, data: await res.json() };
}

async function sendSingle() {
  lastIdem = "stripe-" + Date.now();
  const r = await postEvent({ source: "stripe", event_type: "invoice.paid", idempotency_key: lastIdem, payload: { amount_cents: 4900, currency: "USD" } });
  document.getElementById("log").textContent = `POST /v1/events -> HTTP ${r.status} (${JSON.stringify(r.data)})`;
  refresh();
}

async function sendDuplicate() {
  const r = await postEvent({ source: "stripe", event_type: "invoice.paid", idempotency_key: lastIdem, payload: { amount_cents: 4900 } });
  document.getElementById("log").textContent = `Duplicate check (${lastIdem}) -> HTTP ${r.status} duplicate=${r.data.duplicate}`;
  refresh();
}

async function sendRetry() {
  const r = await postEvent({ source: "github", event_type: "release.published", idempotency_key: "retry-" + Date.now(), payload: { simulate_transient_failures: 2 } });
  document.getElementById("log").textContent = `Retry test queued -> HTTP ${r.status} (will fail 2x then succeed on attempt 3)`;
  refresh();
}

async function sendDeadLetter() {
  const r = await postEvent({ source: "billing", event_type: "card.declined", idempotency_key: "dlq-" + Date.now(), payload: { simulate_permanent_failure: true } });
  document.getElementById("log").textContent = `Dead-letter test queued -> HTTP ${r.status}`;
  refresh();
}

async function sendBurst(n) {
  const t0 = performance.now();
  const reqs = Array.from({ length: n }, (_, i) => postEvent({
    source: "burst-bench",
    event_type: "order.created",
    idempotency_key: `burst-${Date.now()}-${i}`,
    payload: { index: i }
  }));
  const results = await Promise.all(reqs);
  const elapsed = Math.round(performance.now() - t0);
  const ok = results.filter(r => r.status === 202).length;
  const limited = results.filter(r => r.status === 429).length;
  document.getElementById("log").textContent = `Burst ${n} concurrent requests in ${elapsed} ms: 202 Accepted=${ok}, 429 Backpressure=${limited}`;
  refresh();
}

async function refresh() {
  const [mRes, eRes] = await Promise.all([fetch("/metrics"), fetch("/v1/events?limit=15")]);
  const m = await mRes.json();
  const e = await eRes.json();
  document.getElementById("m-total").textContent = m.total_events;
  document.getElementById("m-ok").textContent = m.processed;
  document.getElementById("m-retry").textContent = m.retrying + m.queued + m.processing;
  document.getElementById("m-dlq").textContent = m.dead_letter;
  document.getElementById("m-lat").textContent = m.avg_latency_ms.toFixed(1) + " ms";
  document.getElementById("m-q").textContent = `${m.queue_available}/${m.queue_capacity}`;
  document.getElementById("rows").innerHTML = e.events.map(ev => `
    <tr>
      <td class="mono">${ev.id.slice(0, 8)}…</td>
      <td>${ev.source}</td>
      <td class="mono">${ev.event_type}</td>
      <td><span class="badge ${ev.status}">${ev.status}</span></td>
      <td>${ev.attempts}</td>
      <td>${ev.latency_ms ?? "-"} ms</td>
      <td class="mono">${ev.idempotency_key ?? "-"}</td>
    </tr>`).join("");
}

refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>
"#;
