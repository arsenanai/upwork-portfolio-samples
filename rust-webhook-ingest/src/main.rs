use std::net::SocketAddr;

use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

use rust_webhook_ingest::create_app_state;
use rust_webhook_ingest::db::EventStore;
use rust_webhook_ingest::routes::build_router;
use rust_webhook_ingest::worker::WorkerConfig;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let db_path = std::env::var("WEBHOOK_DB_PATH").unwrap_or_else(|_| "events.db".to_string());
    let hmac_secret = std::env::var("WEBHOOK_HMAC_SECRET")
        .unwrap_or_else(|_| "dev-webhook-secret".to_string())
        .into_bytes();
    let queue_capacity: usize = std::env::var("QUEUE_CAPACITY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1024);
    let bind_addr: SocketAddr = std::env::var("BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
        .parse()
        .expect("invalid BIND_ADDR");

    let store = EventStore::open(&db_path).expect("failed to initialize SQLite store");
    let state = create_app_state(store, queue_capacity, hmac_secret, WorkerConfig::default());
    let app = build_router(state);

    let listener = TcpListener::bind(bind_addr)
        .await
        .expect("failed to bind TCP listener");
    info!(%bind_addr, db_path = %db_path, queue_capacity, "rust-webhook-ingest listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server exited with error");
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("received shutdown signal, draining server");
}
