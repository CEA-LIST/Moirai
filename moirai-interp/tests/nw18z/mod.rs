//! NW.18, the Zenoh half of its instruments (vault `spec/items/NW.18.md`,
//! sections 5 and 6): the frame bridge, the raw Zenoh donor and the
//! witnesses. Needs the `zenoh` dev-dependency the merge brings and
//! NW.16a's and NW.16b's test modules, declared beside it at the crate root
//! (`mod nw16a; mod nw16b; mod nw18; mod nw18z;`); it needs nothing of the
//! governance crate, so the bridge's own controls run unchanged on the Zenoh
//! branch (9d1485f) and on the merge.
//!
//! The bridge (note 42 finding 1). Two `moirai-router` processes on port 0,
//! never linked: `Ra` and `Rb`. Node `A` is a client of `Ra` alone and node
//! `B` a client of `Rb` alone (`ZENOH_MODE=client`), so each reaches the
//! other only through the bridge: one client session on each router (`Sa`,
//! `Sb`), multicast scouting and gossip off. On each side the bridge
//! subscribes to the data keys `moirai/<s>/all/*` and `moirai/<s>/to/*/*`,
//! remote publications only, and puts each sample on the other side under
//! the same key with the same payload bytes, unless the scenario's rule
//! holds, drops or replaces it (`nw18::Interceptor`). It mirrors the
//! liveliness tokens `moirai/<s>/node/**` both ways, both forms (a node's
//! principal token and its session token `<principal>/<zid>`), declaring a
//! token on the far side when the source declares it and undeclaring it
//! when the source's goes, never mirroring back a token it declared itself.
//! Each direction is one thread reading one channel, so data and presence
//! keep the order the source router delivered them in.
//!
//! What the bridge's controls (`nw18_bridge_controls_l3.rs`) read, never
//! from the code under test: tokens through two observer sessions (`Oa`,
//! `Ob`, clients of `Ra` and `Rb`), samples and their bytes through the same
//! observers, links and listeners in the kernel's tables (`nw16b`).
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use zenoh::liveliness::LivelinessToken;
use zenoh::pubsub::Subscriber;
use zenoh::qos::CongestionControl;
use zenoh::sample::{Locality, Sample, SampleKind};
use zenoh::{Config, Session, Wait};

use crate::nw16a;
use crate::nw16b::{self, Router};
use crate::nw18::{Interceptor, NodeRef, Side, Sink, Wire, fnv};

pub const WITNESS_TIMEOUT: Duration = Duration::from_secs(30);

/// A client session of the router on `port`: listens on nothing, multicast
/// scouting and gossip off, so it reaches that router and nothing else.
pub fn client_session(port: u16) -> Result<Session, String> {
    let mut config = Config::default();
    let endpoint = format!("[\"tcp/127.0.0.1:{port}\"]");
    for (key, value) in [
        ("mode", "\"client\""),
        ("listen/endpoints", "[]"),
        ("connect/endpoints", endpoint.as_str()),
        ("scouting/multicast/enabled", "false"),
        ("scouting/gossip/enabled", "false"),
    ] {
        config
            .insert_json5(key, value)
            .map_err(|e| format!("client session {key}: {e}"))?;
    }
    zenoh::open(config)
        .wait()
        .map_err(|e| format!("opening a client session to the router on {port}: {e}"))
}

/// A peer session that listens on a loopback port the kernel chooses and
/// dials nothing, multicast scouting and gossip off: a node's peer reaches it
/// by dialling it, and it reaches no one by itself.
pub fn listening_peer_session() -> Result<Session, String> {
    let mut config = Config::default();
    for (key, value) in [
        ("mode", "\"peer\""),
        ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
        ("connect/endpoints", "[]"),
        ("scouting/multicast/enabled", "false"),
        ("scouting/gossip/enabled", "false"),
    ] {
        config
            .insert_json5(key, value)
            .map_err(|e| format!("peer session {key}: {e}"))?;
    }
    zenoh::open(config)
        .wait()
        .map_err(|e| format!("opening a listening peer session: {e}"))
}

pub fn session_port(session: &Session) -> Option<u16> {
    session.info().locators().wait().iter().find_map(|l| {
        l.address()
            .as_str()
            .parse::<std::net::SocketAddr>()
            .ok()
            .map(|a| a.port())
    })
}

/// The liveliness keys `session` sees under `prefix` (a get, with a timeout).
pub fn tokens_under(session: &Session, prefix: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    if let Ok(replies) = session
        .liveliness()
        .get(format!("{prefix}/**"))
        .timeout(Duration::from_secs(3))
        .wait()
    {
        while let Ok(reply) = replies.recv() {
            if let Ok(sample) = reply.result() {
                keys.insert(sample.key_expr().as_str().to_owned());
            }
        }
    }
    if let Ok(replies) = session
        .liveliness()
        .get(prefix.to_owned())
        .timeout(Duration::from_secs(3))
        .wait()
    {
        while let Ok(reply) = replies.recv() {
            if let Ok(sample) = reply.result() {
                keys.insert(sample.key_expr().as_str().to_owned());
            }
        }
    }
    keys
}

/// Both token forms of `principal` in session `s`, as `session` sees them:
/// the node token and at least one session token. Answers the zids.
pub fn both_tokens(session: &Session, s: &str, principal: &str) -> Option<Vec<String>> {
    let prefix = format!("moirai/{s}/node/{principal}");
    let keys = tokens_under(session, &prefix);
    let node = keys.contains(&prefix);
    let zids: Vec<String> = keys
        .iter()
        .filter_map(|k| k.strip_prefix(&format!("{prefix}/")).map(str::to_owned))
        .filter(|z| !z.is_empty() && !z.contains('/'))
        .collect();
    (node && !zids.is_empty()).then_some(zids)
}

/// A client witnessed on its own router: the principal's two token forms
/// seen there, the process holding an ESTABLISHED socket to the router's
/// port, and no LISTEN socket but its HTTP port (a client has no replication
/// listener, `transport_config.rs:228-230@9d1485f`).
pub fn witness_client(
    s: &str,
    router_port: u16,
    principal: &str,
    pid: u32,
    http: u16,
) -> Result<String, String> {
    let probe = client_session(router_port)?;
    let deadline = Instant::now() + WITNESS_TIMEOUT;
    let zids = loop {
        if let Some(z) = both_tokens(&probe, s, principal) {
            break z;
        }
        if Instant::now() > deadline {
            let seen = tokens_under(&probe, &format!("moirai/{s}/node"));
            let _ = probe.close().wait();
            return Err(format!(
                "NW18 CLIENT WITNESS: no token pair moirai/{s}/node/{principal}[/<zid>] on the router at {router_port} within {} s; the router shows {seen:?}",
                WITNESS_TIMEOUT.as_secs()
            ));
        }
        thread::sleep(Duration::from_millis(100));
    };
    let _ = probe.close().wait();
    let to_router: Vec<u16> = nw16b::established_of(pid)
        .iter()
        .filter(|c| c.remote_port() == router_port)
        .map(|c| c.local_port())
        .collect();
    if to_router.is_empty() {
        return Err(format!(
            "NW18 CLIENT WITNESS: {principal} (pid {pid}) holds no ESTABLISHED socket to the router's port {router_port}"
        ));
    }
    let listens = nw16b::listen_ports_of(pid);
    if listens != BTreeSet::from([http]) {
        return Err(format!(
            "NW18 CLIENT WITNESS: {principal} (pid {pid}) listens on {listens:?}, where a client listens on its HTTP port {http} alone"
        ));
    }
    Ok(format!(
        "{principal} pid {pid}: tokens node and node/{} on the router at {router_port}; linked from local port(s) {to_router:?}; listens on {listens:?}",
        zids.join(",")
    ))
}

/// A peer witnessed at the port it reported: NW.16a's raw session there sees
/// the principal's token (`nw16a::token_at`).
pub fn witness_peer(port: u16, principal: &str) -> Result<String, String> {
    nw16a::token_at(port, principal, WITNESS_TIMEOUT)
        .map(|key| format!("{principal}: token {key} at port {port}"))
        .map_err(|why| format!("NW18 PEER WITNESS: {why}"))
}

// -----------------------------------------------------------------------------
// Routers
// -----------------------------------------------------------------------------

/// A `moirai-router` on port 0 (never 7447), checked for a scouting socket
/// from its spawn on (NW.16b's R6 guard).
pub fn router(scratch: &Path) -> Result<Router, String> {
    Router::start(scratch, Some(0))
}

/// Whether two routers stay unlinked: no TCP link between their processes,
/// and neither holds an ESTABLISHED socket to the other's port.
pub fn routers_unlinked(ra: &Router, rb: &Router) -> Result<String, String> {
    let links = nw16b::links_between(ra.pid, rb.pid);
    let a_to_b = nw16b::established_of(ra.pid)
        .iter()
        .any(|c| c.remote_port() == rb.port);
    let b_to_a = nw16b::established_of(rb.pid)
        .iter()
        .any(|c| c.remote_port() == ra.port);
    if links.is_empty() && !a_to_b && !b_to_a {
        Ok(format!(
            "routers pid {} (port {}) and pid {} (port {}) share no link",
            ra.pid, ra.port, rb.pid, rb.port
        ))
    } else {
        Err(format!(
            "NW18 BRIDGE: the routers are linked: {links:?}, Ra to Rb {a_to_b}, Rb to Ra {b_to_a}"
        ))
    }
}

/// Whether node `pid`'s only links are to `router_port` (and to its own
/// HTTP port, where a client of the test connects).
pub fn only_linked_to(pid: u32, router_port: u16, http: u16) -> Result<(), String> {
    let other: Vec<(u16, u16)> = nw16b::established_of(pid)
        .iter()
        .filter(|c| c.remote_port() != router_port && c.local_port() != http)
        .map(|c| (c.local_port(), c.remote_port()))
        .collect();
    if other.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "pid {pid} holds links that bypass its router (local, remote): {other:?}"
        ))
    }
}

// -----------------------------------------------------------------------------
// The bridge
// -----------------------------------------------------------------------------

struct ZSink {
    session: Session,
    key: String,
    puts: Arc<AtomicUsize>,
}

impl Sink for ZSink {
    fn put(&self, bytes: &[u8]) -> bool {
        let ok = self
            .session
            .put(self.key.clone(), bytes.to_vec())
            .congestion_control(CongestionControl::Block)
            .wait()
            .is_ok();
        if ok {
            self.puts.fetch_add(1, Ordering::SeqCst);
        }
        ok
    }
}

enum Ev {
    Data(String, Vec<u8>),
    Up(String),
    Down(String),
    EnableTokens,
}

/// What one observer saw on its router: samples per key with their payload
/// hashes, and the tokens live now.
#[derive(Default)]
pub struct Seen {
    pub samples: Vec<(String, u64, usize)>,
    pub tokens: BTreeSet<String>,
    pub token_events: Vec<(String, bool)>,
}

pub struct Observer {
    session: Session,
    pub seen: Arc<Mutex<Seen>>,
    _subs: Vec<Subscriber<()>>,
}

impl Observer {
    fn start(port: u16, s: &str) -> Result<Observer, String> {
        let session = client_session(port)?;
        let seen: Arc<Mutex<Seen>> = Arc::default();
        let mut subs = Vec::new();
        let into = Arc::clone(&seen);
        subs.push(
            session
                .declare_subscriber(format!("moirai/{s}/**"))
                .callback(move |sample: Sample| {
                    let bytes = sample.payload().to_bytes();
                    into.lock().expect("seen").samples.push((
                        sample.key_expr().as_str().to_owned(),
                        fnv(&bytes),
                        bytes.len(),
                    ));
                })
                .wait()
                .map_err(|e| format!("observer subscriber: {e}"))?,
        );
        let into = Arc::clone(&seen);
        subs.push(
            session
                .liveliness()
                .declare_subscriber(format!("moirai/{s}/node/**"))
                .history(true)
                .callback(move |sample: Sample| {
                    let key = sample.key_expr().as_str().to_owned();
                    let mut g = into.lock().expect("seen");
                    match sample.kind() {
                        SampleKind::Put => {
                            g.tokens.insert(key.clone());
                            g.token_events.push((key, true));
                        }
                        SampleKind::Delete => {
                            g.tokens.remove(&key);
                            g.token_events.push((key, false));
                        }
                    }
                })
                .wait()
                .map_err(|e| format!("observer liveliness subscriber: {e}"))?,
        );
        Ok(Observer {
            session,
            seen,
            _subs: subs,
        })
    }

    /// Samples whose key's last chunk (the sender) is `sender`, as
    /// `(key, hash)`, sorted.
    pub fn from_sender(&self, sender: &str) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = self
            .seen
            .lock()
            .expect("seen")
            .samples
            .iter()
            .filter(|(k, _, _)| k.rsplit('/').next() == Some(sender))
            .map(|(k, h, _)| (k.clone(), *h))
            .collect();
        v.sort();
        v
    }

    pub fn tokens(&self) -> BTreeSet<String> {
        self.seen.lock().expect("seen").tokens.clone()
    }

    pub fn session(&self) -> &Session {
        &self.session
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = self.session.close().wait();
    }
}

/// The bridge's per-direction counters.
#[derive(Default, Debug, Clone)]
pub struct DirStats {
    /// Data samples received from the source side, by key.
    pub received: BTreeMap<String, usize>,
    /// Their `(key, hash)` in arrival order.
    pub received_hashes: Vec<(String, u64)>,
    /// Data samples dropped because forwarding was off (the cut).
    pub cut: usize,
    pub tokens_declared: usize,
    pub tokens_undeclared: usize,
    pub tokens_ignored_own: usize,
}

pub struct Bridge {
    pub s: String,
    pub ra: Router,
    pub rb: Router,
    sa: Session,
    sb: Session,
    pub oa: Observer,
    pub ob: Observer,
    data_on: Arc<AtomicBool>,
    interceptor: Arc<Interceptor>,
    tx: [Sender<Ev>; 2],
    pub stats: [Arc<Mutex<DirStats>>; 2],
    puts: [Arc<AtomicUsize>; 2],
    /// Tokens the bridge declared on side A's router (from B) and on B's.
    declared: [Arc<Mutex<BTreeMap<String, LivelinessToken>>>; 2],
    placeholders: [u16; 2],
    _subs: Vec<Subscriber<()>>,
}

/// The index of the side a direction delivers to: data from `Ra` goes to `B`.
fn ix(side: Side) -> usize {
    match side {
        Side::A => 0,
        Side::B => 1,
    }
}

impl Bridge {
    /// Two routers, the two bridge sessions and the two observers; nothing is
    /// forwarded until [`Wire::attach`] (or [`Bridge::open_data`] and
    /// [`Bridge::open_tokens`]).
    pub fn start(scratch: &Path, s: &str) -> Result<Bridge, String> {
        let ra = router(scratch)?;
        let rb = router(scratch)?;
        let sa = client_session(ra.port)?;
        let sb = client_session(rb.port)?;
        let oa = Observer::start(ra.port, s)?;
        let ob = Observer::start(rb.port, s)?;
        let interceptor = Interceptor::new();
        let data_on = Arc::new(AtomicBool::new(false));
        let stats: [Arc<Mutex<DirStats>>; 2] = [Arc::default(), Arc::default()];
        let puts: [Arc<AtomicUsize>; 2] = [Arc::default(), Arc::default()];
        let declared: [Arc<Mutex<BTreeMap<String, LivelinessToken>>>; 2] =
            [Arc::default(), Arc::default()];
        let (tx_to_b, rx_to_b) = mpsc::channel::<Ev>();
        let (tx_to_a, rx_to_a) = mpsc::channel::<Ev>();
        let mut subs = Vec::new();
        // Data and presence from Ra go toward B, from Rb toward A.
        for (source, tx) in [(&sa, &tx_to_b), (&sb, &tx_to_a)] {
            for key in [format!("moirai/{s}/all/*"), format!("moirai/{s}/to/*/*")] {
                let tx = tx.clone();
                subs.push(
                    source
                        .declare_subscriber(key.clone())
                        .allowed_origin(Locality::Remote)
                        .callback(move |sample: Sample| {
                            let _ = tx.send(Ev::Data(
                                sample.key_expr().as_str().to_owned(),
                                sample.payload().to_bytes().to_vec(),
                            ));
                        })
                        .wait()
                        .map_err(|e| format!("bridge subscriber {key}: {e}"))?,
                );
            }
            let tx = tx.clone();
            subs.push(
                source
                    .liveliness()
                    .declare_subscriber(format!("moirai/{s}/node/**"))
                    .history(true)
                    .callback(move |sample: Sample| {
                        let key = sample.key_expr().as_str().to_owned();
                        let _ = tx.send(match sample.kind() {
                            SampleKind::Put => Ev::Up(key),
                            SampleKind::Delete => Ev::Down(key),
                        });
                    })
                    .wait()
                    .map_err(|e| format!("bridge liveliness subscriber: {e}"))?,
            );
        }
        // Toward B: decided by the interceptor, put on Sb; tokens declared on Sb.
        for (to, rx, target) in [
            (Side::B, rx_to_b, sb.clone()),
            (Side::A, rx_to_a, sa.clone()),
        ] {
            let ic = Arc::clone(&interceptor);
            let on = Arc::clone(&data_on);
            let st = Arc::clone(&stats[ix(to)]);
            let p = Arc::clone(&puts[ix(to)]);
            let mine = Arc::clone(&declared[ix(to)]);
            let theirs = Arc::clone(&declared[ix(to.other())]);
            thread::spawn(move || forward(to, rx, target, ic, on, st, p, mine, theirs));
        }
        Ok(Bridge {
            s: s.to_owned(),
            ra,
            rb,
            sa,
            sb,
            oa,
            ob,
            data_on,
            interceptor,
            tx: [tx_to_a, tx_to_b],
            stats,
            puts,
            declared,
            placeholders: [
                crate::nw18::placeholder_port(),
                crate::nw18::placeholder_port(),
            ],
            _subs: subs,
        })
    }

    pub fn open_data(&self, on: bool) {
        self.data_on.store(on, Ordering::SeqCst);
    }

    /// Mirror tokens from now on, the ones live now first.
    pub fn open_tokens(&self) {
        let _ = self.tx[0].send(Ev::EnableTokens);
        let _ = self.tx[1].send(Ev::EnableTokens);
    }

    pub fn router_port(&self, side: Side) -> u16 {
        match side {
            Side::A => self.ra.port,
            Side::B => self.rb.port,
        }
    }

    pub fn observer(&self, side: Side) -> &Observer {
        match side {
            Side::A => &self.oa,
            Side::B => &self.ob,
        }
    }

    /// Stats of the direction that delivers to `to`.
    pub fn dir(&self, to: Side) -> DirStats {
        self.stats[ix(to)].lock().expect("stats").clone()
    }

    pub fn puts_to(&self, to: Side) -> usize {
        self.puts[ix(to)].load(Ordering::SeqCst)
    }

    pub fn declared_on(&self, side: Side) -> BTreeSet<String> {
        self.declared[ix(side)]
            .lock()
            .expect("declared")
            .keys()
            .cloned()
            .collect()
    }

    pub fn unlinked(&self) -> Result<String, String> {
        routers_unlinked(&self.ra, &self.rb)
    }
}

#[allow(clippy::too_many_arguments)]
fn forward(
    to: Side,
    rx: Receiver<Ev>,
    target: Session,
    ic: Arc<Interceptor>,
    data_on: Arc<AtomicBool>,
    stats: Arc<Mutex<DirStats>>,
    puts: Arc<AtomicUsize>,
    mine: Arc<Mutex<BTreeMap<String, LivelinessToken>>>,
    theirs: Arc<Mutex<BTreeMap<String, LivelinessToken>>>,
) {
    let mut tokens_on = false;
    // The source side's live tokens, as this thread has seen them.
    let mut live: BTreeSet<String> = BTreeSet::new();
    let declare = |key: &str, mine: &Arc<Mutex<BTreeMap<String, LivelinessToken>>>| {
        let mut g = mine.lock().expect("declared");
        if g.contains_key(key) {
            return false;
        }
        // Recorded before the declaration, so the far side's own liveliness
        // subscriber, which may see it, can tell it is ours.
        match target.liveliness().declare_token(key.to_owned()).wait() {
            Ok(token) => {
                g.insert(key.to_owned(), token);
                true
            }
            Err(e) => {
                eprintln!("[nw18 bridge] declaring {key}: {e}");
                false
            }
        }
    };
    while let Ok(ev) = rx.recv() {
        match ev {
            Ev::Data(key, bytes) => {
                {
                    let mut st = stats.lock().expect("stats");
                    *st.received.entry(key.clone()).or_default() += 1;
                    st.received_hashes.push((key.clone(), fnv(&bytes)));
                }
                if !data_on.load(Ordering::SeqCst) {
                    stats.lock().expect("stats").cut += 1;
                    continue;
                }
                let sink: Arc<dyn Sink> = Arc::new(ZSink {
                    session: target.clone(),
                    key: key.clone(),
                    puts: Arc::clone(&puts),
                });
                ic.offer(to, bytes, Some(key), sink);
            }
            Ev::Up(key) => {
                // A token this bridge declared on the source side is not the
                // source's own: never mirrored back.
                if theirs.lock().expect("declared").contains_key(&key) {
                    stats.lock().expect("stats").tokens_ignored_own += 1;
                    continue;
                }
                live.insert(key.clone());
                if tokens_on && declare(&key, &mine) {
                    stats.lock().expect("stats").tokens_declared += 1;
                }
            }
            Ev::Down(key) => {
                if !live.remove(&key) {
                    continue;
                }
                let dropped = mine.lock().expect("declared").remove(&key);
                if let Some(token) = dropped {
                    let _ = token.undeclare().wait();
                    stats.lock().expect("stats").tokens_undeclared += 1;
                }
            }
            Ev::EnableTokens => {
                tokens_on = true;
                for key in live.clone() {
                    if declare(&key, &mine) {
                        stats.lock().expect("stats").tokens_declared += 1;
                    }
                }
            }
        }
    }
}

impl Wire for Bridge {
    fn transport(&self) -> &'static str {
        "zenoh"
    }

    fn interceptor(&self) -> Arc<Interceptor> {
        Arc::clone(&self.interceptor)
    }

    /// A client of its own router, with NW.16b's nonzero placeholder
    /// `LISTEN_PORT` so that it may write `PORTS_FILE` (a client binds none).
    fn node_env(&self, side: Side) -> Vec<(String, String)> {
        vec![
            ("MOIRAI_TRANSPORT".into(), "zenoh".into()),
            ("ZENOH_MODE".into(), "client".into()),
            (
                "ZENOH_ROUTER".into(),
                format!("tcp/127.0.0.1:{}", self.router_port(side)),
            ),
            ("SESSION_ID".into(), self.s.clone()),
            (
                "LISTEN_PORT".into(),
                self.placeholders[ix(side)].to_string(),
            ),
        ]
    }

    fn peer_port(&self, _side: Side) -> Option<u16> {
        None
    }

    /// Witness each client under its principal on its own router, show the
    /// routers unlinked, then mirror tokens and open data.
    fn attach(&self, a: &NodeRef, b: &NodeRef) -> Result<String, String> {
        let wa = witness_client(&self.s, self.ra.port, &a.principal, a.pid, a.http)?;
        let wb = witness_client(&self.s, self.rb.port, &b.principal, b.pid, b.http)?;
        let unlinked = self.unlinked()?;
        only_linked_to(a.pid, self.ra.port, a.http).map_err(|e| format!("NW18 BRIDGE: {e}"))?;
        only_linked_to(b.pid, self.rb.port, b.http).map_err(|e| format!("NW18 BRIDGE: {e}"))?;
        self.open_data(true);
        self.open_tokens();
        Ok(format!("witnessed: {wa}; {wb}; {unlinked}; mirroring on"))
    }

    fn report(&self) -> String {
        let (to_a, to_b) = (self.dir(Side::A), self.dir(Side::B));
        format!(
            "bridge Ra {} Rb {}: toward B received {} put {} cut {} tokens +{} -{} own {}; toward A received {} put {} cut {} tokens +{} -{} own {}; {}",
            self.ra.port,
            self.rb.port,
            to_b.received.values().sum::<usize>(),
            self.puts_to(Side::B),
            to_b.cut,
            to_b.tokens_declared,
            to_b.tokens_undeclared,
            to_b.tokens_ignored_own,
            to_a.received.values().sum::<usize>(),
            self.puts_to(Side::A),
            to_a.cut,
            to_a.tokens_declared,
            to_a.tokens_undeclared,
            to_a.tokens_ignored_own,
            self.unlinked().unwrap_or_else(|e| e)
        )
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.declared[0].lock().map(|mut g| g.clear()).ok();
        self.declared[1].lock().map(|mut g| g.clear()).ok();
        let _ = self.sa.close().wait();
        let _ = self.sb.close().wait();
    }
}

// -----------------------------------------------------------------------------
// The raw Zenoh donor (DT.14's forger on Zenoh)
// -----------------------------------------------------------------------------

/// What the raw donor was asked and what it answered.
#[derive(Clone, Debug)]
pub struct Exchange {
    pub from: String,
    pub request: String,
    pub response_key: String,
    pub response: String,
    pub put: bool,
}

/// A raw Zenoh session standing for `as_id` where a node dials it: a peer
/// that listens on a loopback port the kernel chose and dials no one,
/// multicast scouting and gossip off, so only a node given its port as a
/// peer links to it (DT.14's forger stands for K_bob at dt-carol only,
/// `dt14_governed_nodes_l3.rs:956-977@08b6791`). It declares both of
/// `as_id`'s token forms, reads every frame put to `as_id`
/// (`moirai/<s>/to/<as_id>/*`), and answers each `StateRequest` for the
/// targeted document with `answer(document)` on `moirai/<s>/to/<sender>/<as_id>`.
/// It answers nothing else.
pub struct RawDonor {
    session: Session,
    pub port: u16,
    pub as_id: String,
    pub requests: Arc<AtomicUsize>,
    pub answered: Arc<AtomicUsize>,
    pub exchanges: Arc<Mutex<Vec<Exchange>>>,
    pub frames_seen: Arc<AtomicUsize>,
    target: Arc<Mutex<Option<String>>>,
    _tokens: Vec<LivelinessToken>,
    _subs: Vec<Subscriber<()>>,
}

impl RawDonor {
    pub fn start(
        s: &str,
        as_id: &str,
        answer: Arc<dyn Fn(&str) -> String + Send + Sync>,
    ) -> Result<RawDonor, String> {
        let session = listening_peer_session()?;
        let port = session_port(&session).ok_or("the raw donor's session lists no locator")?;
        let requests = Arc::new(AtomicUsize::new(0));
        let answered = Arc::new(AtomicUsize::new(0));
        let frames_seen = Arc::new(AtomicUsize::new(0));
        let exchanges: Arc<Mutex<Vec<Exchange>>> = Arc::default();
        let target: Arc<Mutex<Option<String>>> = Arc::default();
        let mut subs = Vec::new();
        let (r, a, x, t, fs) = (
            Arc::clone(&requests),
            Arc::clone(&answered),
            Arc::clone(&exchanges),
            Arc::clone(&target),
            Arc::clone(&frames_seen),
        );
        let (s_owned, me) = (s.to_owned(), as_id.to_owned());
        let (tx, rx) = mpsc::channel::<(String, Vec<u8>)>();
        subs.push(
            session
                .declare_subscriber(format!("moirai/{s}/to/{as_id}/*"))
                .allowed_origin(Locality::Remote)
                .callback(move |sample: Sample| {
                    let _ = tx.send((
                        sample.key_expr().as_str().to_owned(),
                        sample.payload().to_bytes().to_vec(),
                    ));
                })
                .wait()
                .map_err(|e| format!("raw donor subscriber: {e}"))?,
        );
        let answering = session.clone();
        thread::spawn(move || {
            while let Ok((key, bytes)) = rx.recv() {
                fs.fetch_add(1, Ordering::SeqCst);
                let Ok(frame) = serde_json::from_slice::<Value>(&bytes) else {
                    continue;
                };
                if frame["type"] != Value::String("StateRequest".into()) {
                    continue;
                }
                let Some(doc) = t.lock().expect("target").clone() else {
                    continue;
                };
                if frame["log_id"] != Value::String(doc.clone()) {
                    continue;
                }
                r.fetch_add(1, Ordering::SeqCst);
                let from = key.rsplit('/').next().unwrap_or_default().to_owned();
                let response_key = format!("moirai/{s_owned}/to/{from}/{me}");
                let response = answer(&doc);
                let put = answering
                    .put(response_key.clone(), response.clone().into_bytes())
                    .congestion_control(CongestionControl::Block)
                    .wait()
                    .is_ok();
                if put {
                    a.fetch_add(1, Ordering::SeqCst);
                }
                x.lock().expect("exchanges").push(Exchange {
                    from,
                    request: String::from_utf8_lossy(&bytes).chars().take(400).collect(),
                    response_key,
                    response: response.chars().take(400).collect(),
                    put,
                });
            }
        });
        let mut tokens = Vec::new();
        for key in [
            format!("moirai/{s}/node/{as_id}/{}", session.zid()),
            format!("moirai/{s}/node/{as_id}"),
        ] {
            tokens.push(
                session
                    .liveliness()
                    .declare_token(key.clone())
                    .wait()
                    .map_err(|e| format!("raw donor token {key}: {e}"))?,
            );
        }
        Ok(RawDonor {
            session,
            port,
            as_id: as_id.to_owned(),
            requests,
            answered,
            exchanges,
            frames_seen,
            target,
            _tokens: tokens,
            _subs: subs,
        })
    }

    pub fn target(&self, doc: &str) {
        *self.target.lock().expect("target") = Some(doc.to_owned());
    }

    /// How many Zenoh sessions are linked to the donor now (the forger's
    /// `connections`: a node that dialled it).
    pub fn linked(&self) -> usize {
        self.session.info().peers_zid().wait().count()
    }

    pub fn exchanges(&self) -> Vec<Exchange> {
        self.exchanges.lock().expect("exchanges").clone()
    }
}

impl Drop for RawDonor {
    fn drop(&mut self) {
        let _ = self.session.close().wait();
    }
}
