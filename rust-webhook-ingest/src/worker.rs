use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Mutex};
use tracing::{error, info, warn};

use crate::db::EventStore;
use crate::models::{EventStatus, WorkItem};

/// Configuration for the bounded worker pool and retry policy.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_count: usize,
    pub max_attempts: u32,
    pub base_backoff_ms: u64,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_count: 4,
            max_attempts: 3,
            base_backoff_ms: 40,
        }
    }
}

/// Spawns `config.worker_count` async workers consuming from a single shared bounded receiver.
pub fn spawn_workers(
    rx: mpsc::Receiver<WorkItem>,
    store: EventStore,
    config: WorkerConfig,
) {
    let shared_rx = Arc::new(Mutex::new(rx));

    for worker_idx in 0..config.worker_count {
        let rx_clone = Arc::clone(&shared_rx);
        let store_clone = store.clone();
        let cfg = config.clone();

        tokio::spawn(async move {
            loop {
                let maybe_item = {
                    let mut guard = rx_clone.lock().await;
                    guard.recv().await
                };

                let Some(item) = maybe_item else {
                    info!(worker_idx, "worker channel closed; shutting down");
                    break;
                };

                process_with_retries(&store_clone, item, &cfg).await;
            }
        });
    }
}

async fn process_with_retries(store: &EventStore, item: WorkItem, cfg: &WorkerConfig) {
    let started = Instant::now();

    for attempt in 1..=cfg.max_attempts {
        if let Err(err) = update_async(store, &item.event_id, EventStatus::Processing, attempt, None, None).await {
            error!(event_id = %item.event_id, %err, "failed to mark processing");
            return;
        }

        match execute_business_handler(&item, attempt).await {
            Ok(()) => {
                let latency_ms = started.elapsed().as_millis() as i64;
                if let Err(err) = update_async(
                    store,
                    &item.event_id,
                    EventStatus::Processed,
                    attempt,
                    None,
                    Some(latency_ms),
                )
                .await
                {
                    error!(event_id = %item.event_id, %err, "failed to mark processed");
                }
                return;
            }
            Err(err_msg) if attempt < cfg.max_attempts => {
                warn!(
                    event_id = %item.event_id,
                    attempt,
                    error = %err_msg,
                    "transient delivery failure; scheduling retry"
                );
                let _ = update_async(
                    store,
                    &item.event_id,
                    EventStatus::Retrying,
                    attempt,
                    Some(err_msg),
                    None,
                )
                .await;

                let backoff = cfg.base_backoff_ms.saturating_mul(1_u64 << (attempt - 1));
                tokio::time::sleep(Duration::from_millis(backoff)).await;
            }
            Err(err_msg) => {
                let latency_ms = started.elapsed().as_millis() as i64;
                error!(
                    event_id = %item.event_id,
                    attempts = attempt,
                    error = %err_msg,
                    "exhausted retries; moving event to dead_letter"
                );
                let _ = update_async(
                    store,
                    &item.event_id,
                    EventStatus::DeadLetter,
                    attempt,
                    Some(err_msg),
                    Some(latency_ms),
                )
                .await;
            }
        }
    }
}

/// Simulates downstream dispatch with deterministic failure hooks for testing retries & DLQ:
/// - `payload.simulate_transient_failures`: fails until attempt > count
/// - `payload.simulate_permanent_failure == true`: always fails (lands in `dead_letter`)
async fn execute_business_handler(item: &WorkItem, attempt: u32) -> Result<(), String> {
    if item
        .payload
        .get("simulate_permanent_failure")
        .and_then(|v| v.as_bool())
        == Some(true)
    {
        return Err("downstream returned permanent 422 Unprocessable Entity".to_string());
    }

    if let Some(fail_times) = item
        .payload
        .get("simulate_transient_failures")
        .and_then(|v| v.as_u64())
    {
        if (attempt as u64) <= fail_times {
            return Err(format!("downstream transient 503 on attempt {attempt}"));
        }
    }

    if let Some(delay_ms) = item.payload.get("simulate_delay_ms").and_then(|v| v.as_u64()) {
        tokio::time::sleep(Duration::from_millis(delay_ms.min(2000))).await;
    }

    Ok(())
}

async fn update_async(
    store: &EventStore,
    event_id: &str,
    status: EventStatus,
    attempts: u32,
    last_error: Option<String>,
    latency_ms: Option<i64>,
) -> Result<(), String> {
    let store = store.clone();
    let id = event_id.to_string();
    tokio::task::spawn_blocking(move || {
        store.update_status(&id, status, attempts, last_error.as_deref(), latency_ms)
    })
    .await
    .map_err(|e| format!("spawn_blocking join error: {e}"))?
}
