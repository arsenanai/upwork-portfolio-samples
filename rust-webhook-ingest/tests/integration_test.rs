use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tower::ServiceExt;

use rust_webhook_ingest::create_app_state;
use rust_webhook_ingest::db::EventStore;
use rust_webhook_ingest::models::WorkItem;
use rust_webhook_ingest::routes::{build_router, AppState};
use rust_webhook_ingest::security::sign_payload;
use rust_webhook_ingest::worker::WorkerConfig;

const TEST_SECRET: &[u8] = b"test-secret-key";

async fn send_signed(
    app: &axum::Router,
    body_val: Value,
    sig_override: Option<&str>,
) -> (StatusCode, Value) {
    let body_bytes = serde_json::to_vec(&body_val).unwrap();
    let sig = sig_override
        .map(str::to_string)
        .unwrap_or_else(|| sign_payload(TEST_SECRET, &body_bytes).unwrap());

    let req = Request::builder()
        .method("POST")
        .uri("/v1/events")
        .header("content-type", "application/json")
        .header("x-signature-256", sig)
        .body(Body::from(body_bytes))
        .unwrap();

    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json_body: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json_body)
}

#[tokio::test]
async fn rejects_invalid_or_missing_hmac_signature() {
    let store = EventStore::open_in_memory().unwrap();
    let state = create_app_state(store, 32, TEST_SECRET.to_vec(), WorkerConfig::default());
    let app = build_router(state);

    let (status, _) = send_signed(
        &app,
        json!({ "source": "stripe", "event_type": "charge.succeeded", "payload": {} }),
        Some("sha256=deadbeef"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ingests_deduplicates_and_processes_event() {
    let store = EventStore::open_in_memory().unwrap();
    let state = create_app_state(store.clone(), 32, TEST_SECRET.to_vec(), WorkerConfig::default());
    let app = build_router(state);

    let payload = json!({
        "source": "stripe",
        "event_type": "invoice.paid",
        "idempotency_key": "idem-123",
        "payload": { "amount": 4900 }
    });

    let (st1, res1) = send_signed(&app, payload.clone(), None).await;
    assert_eq!(st1, StatusCode::ACCEPTED);
    assert_eq!(res1["duplicate"], false);
    let event_id = res1["event_id"].as_str().unwrap().to_string();

    let (st2, res2) = send_signed(&app, payload, None).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(res2["duplicate"], true);
    assert_eq!(res2["event_id"], event_id);

    tokio::time::sleep(Duration::from_millis(80)).await;
    let stored = store.get_event(&event_id).unwrap().unwrap();
    assert_eq!(stored.status.as_str(), "processed");
    assert_eq!(stored.attempts, 1);
}

#[tokio::test]
async fn retries_transient_failures_and_moves_permanent_to_dead_letter() {
    let store = EventStore::open_in_memory().unwrap();
    let cfg = WorkerConfig {
        worker_count: 2,
        max_attempts: 3,
        base_backoff_ms: 10,
    };
    let state = create_app_state(store.clone(), 32, TEST_SECRET.to_vec(), cfg);
    let app = build_router(state);

    let (st_retry, res_retry) = send_signed(
        &app,
        json!({
            "source": "github",
            "event_type": "push",
            "idempotency_key": "retry-ok",
            "payload": { "simulate_transient_failures": 2 }
        }),
        None,
    )
    .await;
    assert_eq!(st_retry, StatusCode::ACCEPTED);

    let (st_dlq, res_dlq) = send_signed(
        &app,
        json!({
            "source": "billing",
            "event_type": "card.failed",
            "idempotency_key": "dlq-fail",
            "payload": { "simulate_permanent_failure": true }
        }),
        None,
    )
    .await;
    assert_eq!(st_dlq, StatusCode::ACCEPTED);

    tokio::time::sleep(Duration::from_millis(120)).await;

    let retried = store
        .get_event(res_retry["event_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(retried.status.as_str(), "processed");
    assert_eq!(retried.attempts, 3);

    let dlq = store
        .get_event(res_dlq["event_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(dlq.status.as_str(), "dead_letter");
    assert_eq!(dlq.attempts, 3);
}

#[tokio::test]
async fn enforces_backpressure_with_429_when_queue_is_full() {
    let store = EventStore::open_in_memory().unwrap();
    // Create channel without workers draining it so capacity=1 saturates deterministically.
    let (tx, _rx) = mpsc::channel::<WorkItem>(1);
    let app = build_router(AppState {
        store: store.clone(),
        tx,
        queue_capacity: 1,
        hmac_secret: TEST_SECRET.to_vec(),
    });

    let (st1, _) = send_signed(
        &app,
        json!({ "source": "s", "event_type": "e1", "payload": {} }),
        None,
    )
    .await;
    assert_eq!(st1, StatusCode::ACCEPTED);

    let (st2, _) = send_signed(
        &app,
        json!({ "source": "s", "event_type": "e2", "payload": {} }),
        None,
    )
    .await;
    assert_eq!(st2, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(store.metrics(1, 0).unwrap().total_events, 1);
}
