pub mod db;
pub mod models;
pub mod routes;
pub mod security;
pub mod worker;

use tokio::sync::mpsc;

use crate::db::EventStore;
use crate::models::WorkItem;
use crate::routes::AppState;
use crate::worker::{spawn_workers, WorkerConfig};

/// Creates the configured `AppState` and spawns the bounded async worker pool.
pub fn create_app_state(
    store: EventStore,
    queue_capacity: usize,
    hmac_secret: Vec<u8>,
    worker_config: WorkerConfig,
) -> AppState {
    let (tx, rx) = mpsc::channel::<WorkItem>(queue_capacity);
    spawn_workers(rx, store.clone(), worker_config);

    AppState {
        store,
        tx,
        queue_capacity,
        hmac_secret,
    }
}
