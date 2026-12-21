use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Processing lifecycle state of an ingested webhook event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStatus {
    Queued,
    Processing,
    Processed,
    Retrying,
    DeadLetter,
}

impl EventStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Processing => "processing",
            Self::Processed => "processed",
            Self::Retrying => "retrying",
            Self::DeadLetter => "dead_letter",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "processing" => Self::Processing,
            "processed" => Self::Processed,
            "retrying" => Self::Retrying,
            "dead_letter" => Self::DeadLetter,
            _ => Self::Queued,
        }
    }
}

/// Incoming JSON payload for `POST /v1/events`.
#[derive(Debug, Clone, Deserialize)]
pub struct IngestEventRequest {
    pub source: String,
    pub event_type: String,
    pub payload: Value,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

/// Persisted webhook event record returned by API queries.
#[derive(Debug, Clone, Serialize)]
pub struct StoredEvent {
    pub id: String,
    pub idempotency_key: Option<String>,
    pub source: String,
    pub event_type: String,
    pub payload: Value,
    pub status: EventStatus,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub latency_ms: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

/// Response returned after event ingestion.
#[derive(Debug, Serialize)]
pub struct IngestResponse {
    pub accepted: bool,
    pub duplicate: bool,
    pub event_id: String,
    pub status: EventStatus,
}

/// Aggregated service metrics returned by `GET /metrics`.
#[derive(Debug, Default, Serialize)]
pub struct MetricsSnapshot {
    pub total_events: u64,
    pub queued: u64,
    pub processing: u64,
    pub processed: u64,
    pub retrying: u64,
    pub dead_letter: u64,
    pub avg_latency_ms: f64,
    pub queue_capacity: usize,
    pub queue_available: usize,
}

/// Internal message dispatched to async background workers.
#[derive(Debug, Clone)]
pub struct WorkItem {
    pub event_id: String,
    pub source: String,
    pub event_type: String,
    pub payload: Value,
}
