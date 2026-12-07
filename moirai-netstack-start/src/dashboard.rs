//! Optional outbound reporting to a monitoring dashboard.
//!
//! A replica with `DASHBOARD_URL` configured dials *out* to the dashboard and
//! posts what it has delivered and what its bookkeeping looks like. The
//! dashboard never dials in.
//!
//! The sink is generic over the record it posts: the caller's record is
//! serialised on the sender thread, in offer order, into the payload's
//! `events`. This crate's own [`EventRecord`] is the narrow one the generated
//! path can fill; a caller with a delivery trace may offer a wider record.
//!
//! The channel is bounded and never blocks: `try_send`; a full queue drops the
//! record and bumps a counter that rides along in the next report.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{RecvTimeoutError, SyncSender, TrySendError, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

use serde::Serialize;
use serde_json::{Value, json};

/// How long one POST may take. Short on purpose: the sender thread is serial,
/// so a dashboard that hangs must not cost more than this per flush.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Records that may queue before new ones are dropped.
const QUEUE_DEPTH: usize = 1024;

/// Records that force a flush before the interval expires.
const BATCH_MAX: usize = 256;

/// Longest a record waits on the sender thread before being posted.
const FLUSH_INTERVAL: Duration = Duration::from_millis(100);

/// Default gap between metrics snapshots — identity, counters, peers.
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);

/// Default gap between *model* snapshots — the rendered CRDT state.
const STATE_INTERVAL: Duration = Duration::from_secs(5);

/// First retry delay after a failed POST, doubled up to [`MAX_BACKOFF`].
const MIN_BACKOFF: Duration = Duration::from_millis(250);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct DashboardConfig {
    /// Where to post, e.g. `http://dashboard:8090`. The ingest path is appended.
    pub url: String,
    pub replica_id: String,
    /// Gap between metrics snapshots — identity, counters, peers.
    pub interval: Duration,
    /// Gap between renders of the model itself.
    pub state_interval: Duration,
}

impl DashboardConfig {
    /// Reads `DASHBOARD_URL` and `DASHBOARD_INTERVAL_MS`, returning `None` when
    /// the first is unset — which is the whole opt-in.
    pub fn from_env(replica_id: &str) -> Option<Self> {
        let url = std::env::var("DASHBOARD_URL").ok()?;
        if url.trim().is_empty() {
            return None;
        }
        let millis = |name: &str, fallback: Duration| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .map(Duration::from_millis)
                .unwrap_or(fallback)
        };
        Some(Self {
            url: url.trim().to_string(),
            replica_id: replica_id.to_string(),
            interval: millis("DASHBOARD_INTERVAL_MS", SNAPSHOT_INTERVAL),
            state_interval: millis("DASHBOARD_STATE_INTERVAL_MS", STATE_INTERVAL),
        })
    }
}

/// One delivery, as the replica hands it over. Deliberately owned and plain:
/// building it is the entire cost paid on the replica's thread.
#[derive(Debug, Serialize)]
pub struct EventRecord<O> {
    pub id: String,
    pub origin: String,
    pub seq: usize,
    pub lamport: usize,
    /// The replica's own clock at delivery.
    pub ts_ms: u64,
    pub local: bool,
    pub op: Option<O>,
}

/// The replica's own view of itself, refreshed on the configured interval.
#[derive(Debug, Clone)]
pub struct SnapshotRecord {
    pub uptime_ms: u64,
    pub metrics: Value,
    /// `None` on the snapshots that skipped the render.
    pub state: Option<Value>,
    pub peers: Vec<(String, String)>,
}

enum Msg<E> {
    Event(Box<E>),
    Snapshot(Box<SnapshotRecord>),
}

/// Handle on the sender thread. Dropping it lets the thread finish.
pub struct DashboardSink<E> {
    tx: SyncSender<Msg<E>>,
    /// Records discarded because the queue was full. Reported in the next
    /// payload that gets through.
    dropped: Arc<AtomicU64>,
    interval: Duration,
    state_interval: Duration,
}

impl<E: Serialize + Send + 'static> DashboardSink<E> {
    pub fn spawn(config: DashboardConfig) -> Self {
        let (tx, rx) = sync_channel::<Msg<E>>(QUEUE_DEPTH);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&dropped);
        let interval = config.interval;
        let state_interval = config.state_interval;

        thread::spawn(move || {
            let client = match reqwest::blocking::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
            {
                Ok(client) => client,
                Err(e) => {
                    eprintln!("[{}] dashboard reporting disabled: {e}", config.replica_id);
                    return;
                }
            };
            let endpoint = format!("{}/api/ingest", config.url.trim_end_matches('/'));
            eprintln!(
                "[{}] dashboard reporting to {}",
                config.replica_id, endpoint
            );

            let mut pending: Vec<E> = Vec::with_capacity(BATCH_MAX);
            // Kept and re-sent with every payload, so each one is
            // self-describing: a dashboard that has just started is caught up
            // by the next flush with no separate hello.
            let mut latest: Option<SnapshotRecord> = None;
            let mut last_flush = Instant::now();
            let mut backoff = MIN_BACKOFF;
            let mut connected = false;
            // One line per outage, including the first: a dashboard that never
            // answered must not be silent.
            let mut reported = false;

            loop {
                let mut due = false;
                match rx.recv_timeout(FLUSH_INTERVAL) {
                    Ok(Msg::Event(record)) => {
                        pending.push(*record);
                        due = pending.len() >= BATCH_MAX;
                    }
                    Ok(Msg::Snapshot(snapshot)) => {
                        latest = Some(*snapshot);
                        due = true;
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    // The replica is gone.
                    Err(RecvTimeoutError::Disconnected) => return,
                }
                if !due && last_flush.elapsed() < FLUSH_INTERVAL {
                    continue;
                }
                if pending.is_empty() && latest.is_none() {
                    continue;
                }
                last_flush = Instant::now();

                // Counted before the move, because a failed POST drops exactly
                // these records and there is nothing left to measure afterwards.
                let batch = pending.len() as u64;
                let payload = encode(
                    &config.replica_id,
                    latest.as_ref(),
                    std::mem::take(&mut pending),
                    counter.load(Ordering::Relaxed),
                );
                match client
                    .post(&endpoint)
                    .json(&payload)
                    .send()
                    .and_then(|r| r.error_for_status())
                {
                    Ok(_) => {
                        if !connected {
                            eprintln!("[{}] dashboard reachable", config.replica_id);
                            connected = true;
                        }
                        reported = false;
                        backoff = MIN_BACKOFF;
                    }
                    Err(e) => {
                        if !reported {
                            eprintln!(
                                "[{}] DASHBOARD_URL {} unreachable: {}",
                                config.replica_id,
                                config.url,
                                cause(&e)
                            );
                            reported = true;
                        }
                        connected = false;
                        // Back off before taking more records rather than
                        // retrying this payload: the next one is fresher.
                        counter.fetch_add(batch, Ordering::Relaxed);
                        thread::sleep(backoff);
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                }
            }
        });

        Self {
            tx,
            dropped,
            interval,
            state_interval,
        }
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }

    pub fn state_interval(&self) -> Duration {
        self.state_interval
    }

    /// How many records have been dropped so far.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Queue one delivery, or drop it. Never blocks.
    pub fn offer_event(&self, record: E) {
        self.enqueue(Msg::Event(Box::new(record)));
    }

    /// Queue a fresh view of this replica, or drop it.
    pub fn offer_snapshot(&self, snapshot: SnapshotRecord) {
        self.enqueue(Msg::Snapshot(Box::new(snapshot)));
    }

    fn enqueue(&self, msg: Msg<E>) {
        match self.tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// The error and its source chain, so a refusal or a scheme names itself
/// rather than arriving as reqwest's top-level sentence alone.
fn cause(error: &reqwest::Error) -> String {
    let mut out = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(next) = source {
        out.push_str(": ");
        out.push_str(&next.to_string());
        source = next.source();
    }
    out
}

/// Turn a batch into the wire payload. Runs on the sender thread, never on the
/// replica's.
fn encode<E: Serialize>(
    replica_id: &str,
    snapshot: Option<&SnapshotRecord>,
    events: Vec<E>,
    dropped: u64,
) -> Value {
    let events: Vec<Value> = events
        .into_iter()
        .map(|event| serde_json::to_value(event).unwrap_or(Value::Null))
        .collect();

    let mut payload = json!({
        "replica_id": replica_id,
        "ts_ms": now_ms(),
        "dropped_reports": dropped,
        "events": events,
    });
    if let Some(snapshot) = snapshot {
        payload["uptime_ms"] = json!(snapshot.uptime_ms);
        payload["metrics"] = snapshot.metrics.clone();
        if let Some(state) = &snapshot.state {
            // The digest is computed here, on the sender thread, for the same
            // reason the JSON is: it is a full pass over the rendered state.
            payload["state_digest"] = json!(state_digest(state));
            payload["state"] = state.clone();
        }
        payload["peers"] = snapshot
            .peers
            .iter()
            .map(|(id, status)| json!({ "id": id, "status": status }))
            .collect();
    }
    payload
}

/// Milliseconds since the Unix epoch, as the calling replica sees them.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A digest of a rendered state, computed identically on every replica so that
/// "do these two agree?" is one string comparison.
///
/// FNV-1a over the canonical JSON encoding: a key-sorted copy, so two replicas
/// that agree structurally produce the same bytes whether or not `serde_json`'s
/// `preserve_order` is on. Not a cryptographic hash and not used as one.
pub fn state_digest(state: &Value) -> String {
    let mut sorted = state.clone();
    sorted.sort_all_objects();
    let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
    for byte in sorted.to_string().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x1000_0000_01B3);
    }
    format!("{hash:016x}")
}
