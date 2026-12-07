//! Optional peer discovery through a bootnode session directory.
//!
//! Without this, peers come from a static `PEERS` list dialled exactly once at
//! startup, so nothing already running can ever reach a replica that appears
//! later. With it, a replica re-registers with the bootnode on an interval and
//! dials whatever the returned roster contains that it is not already talking
//! to.
//!
//! # Additive by construction
//!
//! A node with no discovery configured behaves exactly as before: no thread is
//! spawned, no request is made, and `PEERS` still populates the transport.
//!
//! # Why a thread and a channel
//!
//! The reconcile is an HTTP round trip and the node's event loop is what
//! applies operations and moves replication traffic. Doing the request inline
//! would stall that loop for the request timeout every interval whenever the
//! bootnode is slow or gone. So the poll runs on its own thread and hands
//! rosters over an `mpsc` channel.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, TryRecvError},
    },
    thread,
    time::Duration,
};

use serde::Deserialize;

use crate::transport::PeerId;

/// How long a single bootnode request may take. Short: a slow directory must
/// not delay the next reconcile by more than one interval.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Granularity at which the poll thread notices a `leave()`.
const WAKE_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    /// Base URL of the bootnode, e.g. `http://bootnode:7000`.
    pub bootnode_url: String,
    /// Session to join. Replicas in different sessions never learn about each
    /// other, which is what lets one bootnode serve several runs.
    pub session: String,
    /// This replica's id — the same string as `REPLICA_ID`.
    pub replica_id: String,
    /// `host:port` at which *other replicas* can reach this one's replication
    /// listener.
    pub advertise_addr: String,
    /// Gap between re-registrations. Also the TTL refresh rate, so it must be
    /// comfortably below the bootnode's TTL.
    pub interval: Duration,
}

/// A peer as the directory reports it.
#[derive(Debug, Clone, Deserialize)]
pub struct DiscoveredPeer {
    pub id: PeerId,
    pub addr: String,
}

/// One answer from the directory.
#[derive(Debug, Clone, Deserialize)]
pub struct Roster {
    pub peers: Vec<DiscoveredPeer>,
    #[allow(dead_code)]
    #[serde(default)]
    pub epoch: u64,
    /// Where the relay is, or `None` when the bootnode advertises none.
    #[serde(default)]
    pub relay: Option<String>,
}

/// Handle on the running poll thread.
pub struct Discovery {
    rx: Receiver<Roster>,
    leaving: Arc<AtomicBool>,
    /// Session this replica joined.
    session: String,
}

impl Discovery {
    /// Start polling. The first registration happens immediately, so a replica
    /// does not wait a whole interval to become visible.
    pub fn spawn(config: DiscoveryConfig) -> Self {
        let session = config.session.clone();
        let (tx, rx) = mpsc::channel();
        let leaving = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&leaving);

        thread::spawn(move || {
            let client = match reqwest::blocking::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
            {
                Ok(client) => client,
                Err(e) => {
                    eprintln!("[{}] discovery disabled: {e}", config.replica_id);
                    return;
                }
            };

            let base = config.bootnode_url.trim_end_matches('/');
            let register_url = format!("{base}/session/{}/register", config.session);
            let leave_url = format!("{base}/session/{}/leave", config.session);

            loop {
                if stop.load(Ordering::Relaxed) {
                    let sent = client
                        .post(&leave_url)
                        .json(&serde_json::json!({ "id": config.replica_id }))
                        .send();
                    eprintln!(
                        "[{}] left session `{}`: {}",
                        config.replica_id,
                        config.session,
                        match sent {
                            Ok(r) => format!("{}", r.status()),
                            Err(e) => format!("{e}"),
                        }
                    );
                    return;
                }

                match client
                    .post(&register_url)
                    // Keys in sorted order: serde_json's preserve_order may be on,
                    // and the body must stay byte-equal across builds.
                    .json(&serde_json::json!({
                        "addr": config.advertise_addr,
                        "id": config.replica_id,
                    }))
                    .send()
                    .and_then(|r| r.error_for_status())
                    .and_then(|r| r.json::<Roster>())
                {
                    Ok(roster) => {
                        // A closed channel means the node is gone.
                        if tx.send(roster).is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        // Not fatal, and deliberately not retried faster. The
                        // bootnode is allowed to be down; the session carries
                        // on with the peers it already has.
                        eprintln!("[{}] bootnode register failed: {e}", config.replica_id);
                    }
                }

                let mut slept = Duration::ZERO;
                while slept < config.interval && !stop.load(Ordering::Relaxed) {
                    thread::sleep(WAKE_INTERVAL);
                    slept += WAKE_INTERVAL;
                }
            }
        });

        Self {
            rx,
            leaving,
            session,
        }
    }

    /// The session this replica registered in.
    pub fn session(&self) -> &str {
        &self.session
    }

    /// The most recent roster, or `None` if none arrived since the last call.
    ///
    /// Intermediate rosters are dropped rather than queued: only the newest
    /// one describes the session now.
    pub fn latest_roster(&self) -> Option<Roster> {
        let mut newest = None;
        loop {
            match self.rx.try_recv() {
                Ok(roster) => newest = Some(roster),
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => return newest,
            }
        }
    }

    /// Deregister from the session and stop polling.
    pub fn leave(&self) {
        self.leaving.store(true, Ordering::Relaxed);
    }
}
