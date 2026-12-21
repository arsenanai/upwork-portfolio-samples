use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::models::{EventStatus, MetricsSnapshot, StoredEvent};

/// Thread-safe SQLite repository configured with WAL mode for concurrent reads/writes.
#[derive(Clone)]
pub struct EventStore {
    conn: Arc<Mutex<Connection>>,
}

impl EventStore {
    /// Opens (or creates) the SQLite database at `path` and ensures schema migrations exist.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("sqlite open failed: {e}"))?;
        Self::init_conn(conn)
    }

    /// Opens an in-memory SQLite database (used in isolated tests).
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|e| format!("sqlite open failed: {e}"))?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> Result<Self, String> {
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE,
                source TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                latency_ms INTEGER,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_events_status ON events(status);
            CREATE INDEX IF NOT EXISTS idx_events_created_at ON events(created_at DESC);
            ",
        )
        .map_err(|e| format!("sqlite schema init failed: {e}"))?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Checks whether an event with `idempotency_key` has already been persisted.
    pub fn find_by_idempotency_key(&self, key: &str) -> Result<Option<(String, EventStatus)>, String> {
        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        conn.query_row(
            "SELECT id, status FROM events WHERE idempotency_key = ?1",
            params![key],
            |row| {
                let id: String = row.get(0)?;
                let status_str: String = row.get(1)?;
                Ok((id, EventStatus::parse(&status_str)))
            },
        )
        .optional()
        .map_err(|e| format!("idempotency lookup failed: {e}"))
    }

    /// Persists a newly accepted event in `queued` state.
    pub fn insert_queued(
        &self,
        id: &str,
        idempotency_key: Option<&str>,
        source: &str,
        event_type: &str,
        payload: &Value,
    ) -> Result<(), String> {
        let now = Utc::now().to_rfc3339();
        let payload_json =
            serde_json::to_string(payload).map_err(|e| format!("payload serialize failed: {e}"))?;

        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        conn.execute(
            "INSERT INTO events (id, idempotency_key, source, event_type, payload, status, attempts, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?7)",
            params![
                id,
                idempotency_key,
                source,
                event_type,
                payload_json,
                EventStatus::Queued.as_str(),
                now
            ],
        )
        .map_err(|e| format!("insert event failed: {e}"))?;
        Ok(())
    }

    /// Updates event lifecycle state, attempt count, and optional error/latency.
    pub fn update_status(
        &self,
        id: &str,
        status: EventStatus,
        attempts: u32,
        last_error: Option<&str>,
        latency_ms: Option<i64>,
    ) -> Result<(), String> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        conn.execute(
            "UPDATE events
             SET status = ?1, attempts = ?2, last_error = ?3, latency_ms = COALESCE(?4, latency_ms), updated_at = ?5
             WHERE id = ?6",
            params![status.as_str(), attempts, last_error, latency_ms, now, id],
        )
        .map_err(|e| format!("update status failed: {e}"))?;
        Ok(())
    }

    /// Fetches one event by ID.
    pub fn get_event(&self, id: &str) -> Result<Option<StoredEvent>, String> {
        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        conn.query_row(
            "SELECT id, idempotency_key, source, event_type, payload, status, attempts, last_error, latency_ms, created_at, updated_at
             FROM events WHERE id = ?1",
            params![id],
            Self::row_to_event,
        )
        .optional()
        .map_err(|e| format!("get event failed: {e}"))
    }

    /// Lists the most recent events, optionally filtered by status.
    pub fn list_events(&self, status_filter: Option<EventStatus>, limit: usize) -> Result<Vec<StoredEvent>, String> {
        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        let capped = limit.clamp(1, 200) as i64;

        let mut events = Vec::new();
        if let Some(status) = status_filter {
            let mut stmt = conn
                .prepare(
                    "SELECT id, idempotency_key, source, event_type, payload, status, attempts, last_error, latency_ms, created_at, updated_at
                     FROM events WHERE status = ?1 ORDER BY rowid DESC LIMIT ?2",
                )
                .map_err(|e| format!("prepare failed: {e}"))?;
            let rows = stmt
                .query_map(params![status.as_str(), capped], Self::row_to_event)
                .map_err(|e| format!("query failed: {e}"))?;
            for row in rows {
                events.push(row.map_err(|e| format!("row parse failed: {e}"))?);
            }
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT id, idempotency_key, source, event_type, payload, status, attempts, last_error, latency_ms, created_at, updated_at
                     FROM events ORDER BY rowid DESC LIMIT ?1",
                )
                .map_err(|e| format!("prepare failed: {e}"))?;
            let rows = stmt
                .query_map(params![capped], Self::row_to_event)
                .map_err(|e| format!("query failed: {e}"))?;
            for row in rows {
                events.push(row.map_err(|e| format!("row parse failed: {e}"))?);
            }
        }
        Ok(events)
    }

    /// Computes live metrics aggregated across all persisted events.
    pub fn metrics(&self, queue_capacity: usize, queue_available: usize) -> Result<MetricsSnapshot, String> {
        let conn = self.conn.lock().map_err(|_| "db lock poisoned")?;
        let mut snapshot = MetricsSnapshot {
            queue_capacity,
            queue_available,
            ..Default::default()
        };

        let mut stmt = conn
            .prepare("SELECT status, COUNT(*) FROM events GROUP BY status")
            .map_err(|e| format!("metrics query failed: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                let status: String = row.get(0)?;
                let count: u64 = row.get(1)?;
                Ok((status, count))
            })
            .map_err(|e| format!("metrics map failed: {e}"))?;

        for row in rows {
            let (status, count) = row.map_err(|e| format!("metrics row failed: {e}"))?;
            snapshot.total_events += count;
            match EventStatus::parse(&status) {
                EventStatus::Queued => snapshot.queued = count,
                EventStatus::Processing => snapshot.processing = count,
                EventStatus::Processed => snapshot.processed = count,
                EventStatus::Retrying => snapshot.retrying = count,
                EventStatus::DeadLetter => snapshot.dead_letter = count,
            }
        }

        let avg: Option<f64> = conn
            .query_row(
                "SELECT AVG(latency_ms) FROM events WHERE status = 'processed' AND latency_ms IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("avg latency query failed: {e}"))?;
        snapshot.avg_latency_ms = avg.unwrap_or(0.0);

        Ok(snapshot)
    }

    fn row_to_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredEvent> {
        let payload_str: String = row.get(4)?;
        let payload = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
        let status_str: String = row.get(5)?;
        Ok(StoredEvent {
            id: row.get(0)?,
            idempotency_key: row.get(1)?,
            source: row.get(2)?,
            event_type: row.get(3)?,
            payload,
            status: EventStatus::parse(&status_str),
            attempts: row.get(6)?,
            last_error: row.get(7)?,
            latency_ms: row.get(8)?,
            created_at: row.get(9)?,
            updated_at: row.get(10)?,
        })
    }
}
