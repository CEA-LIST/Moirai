//! NW.18, the part its scenarios share that needs neither Zenoh nor the
//! governance crate (vault `spec/items/NW.18.md`): the checks' printing, the
//! interceptor every controlled wire decides through, and the TCP wire, two
//! loopback relays as DT.03's and DT.16's oracles run them
//! (`dt03_frontier_l3.rs:226-411@08b6791`, `dt16_capture_l3.rs:294-456`).
//!
//! A *wire* joins two nodes, `A` and `B`, so that every frame between them
//! passes one place the test controls. On TCP that place is two relays: `A`
//! dials `B` through one and `B` dials `A` through the other, each node given
//! the other's id at its relay's port. On Zenoh it is the frame bridge of
//! `nw18z` (two unlinked routers, each node a client of its own). Either way a
//! frame reaches the [`Interceptor`] whole, as the JSON text of one
//! `TransportMessage` (a TCP line without its newline, a Zenoh sample's
//! payload), with the side it is bound for, and the rule the scenario set
//! decides: pass it, hold it, drop it, or send other bytes in its place.
//! Held frames go out in the order they arrived, under the same lock that
//! passes later frames, so a release is never overtaken.
//!
//! Nothing here reads the code under test: frames are read as JSON, nodes
//! through their HTTP API by the scenarios.
#![allow(dead_code)]

use std::collections::BTreeSet;
use std::fmt::Display;
use std::io::{BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

// -----------------------------------------------------------------------------
// Checks: a fixed set of ids per case, each printed once, the missing failed
// by name (as DT.03's and DT.14's oracles count them)
// -----------------------------------------------------------------------------

pub fn instrument_error(prefix: &str, context: &str, detail: impl Display) -> ! {
    panic!("{prefix} HARNESS ERROR {context}: {detail}")
}

/// The checks of one case, printed as `<prefix> CHECK <case> <id> PASS|FAIL
/// <detail>`. The prefix names the row (`NW.18 ZENOH DT.03`, `NW.18 TCP
/// P3B`), so a runner counts each row's lines apart from the original's.
pub struct Checks {
    prefix: String,
    case: String,
    registered: Vec<String>,
    done: BTreeSet<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(prefix: &str, case: &str, registered: &[&str]) -> Self {
        println!("{prefix} CASE {case}: begin ({} checks)", registered.len());
        Self {
            prefix: prefix.to_owned(),
            case: case.to_owned(),
            registered: registered.iter().map(|s| s.to_string()).collect(),
            done: BTreeSet::new(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if !self.registered.iter().any(|r| r == id) {
            instrument_error(
                &self.prefix,
                "checks",
                format!("{id} is not registered in {}", self.case),
            );
        }
        if !self.done.insert(id.to_owned()) {
            instrument_error(
                &self.prefix,
                "checks",
                format!("{id} checked twice in {}", self.case),
            );
        }
        let detail: String = detail
            .to_string()
            .replace('\n', " | ")
            .chars()
            .take(900)
            .collect();
        if ok {
            self.passed += 1;
            println!("{} CHECK {} {id} PASS {detail}", self.prefix, self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("{} CHECK {} {id} FAIL {detail}", self.prefix, self.case);
        }
        ok
    }

    pub fn report(&self, id: &str, detail: impl Display) {
        println!(
            "{} REPORT {} {id} {}",
            self.prefix,
            self.case,
            detail.to_string().replace('\n', " | ")
        );
    }

    pub fn is_done(&self, id: &str) -> bool {
        self.done.contains(id)
    }

    pub fn finish(mut self, blocked: Option<String>) {
        let why = blocked.unwrap_or_else(|| "the scenario ended before this step".to_owned());
        let missing: Vec<String> = self
            .registered
            .iter()
            .filter(|id| !self.done.contains(*id))
            .cloned()
            .collect();
        for id in missing {
            self.check(&id, false, format!("not reached: {why}"));
        }
        if self.failed.is_empty() {
            println!(
                "{} CASE {}: PASS ({} checks)",
                self.prefix, self.case, self.passed
            );
        } else {
            println!(
                "{} CASE {}: FAIL ({} of {} checks failed: {})",
                self.prefix,
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("{} case {} failed", self.prefix, self.case);
        }
    }
}

/// An instrument condition that voids the row: printed as `<prefix>
/// INSTRUMENT <what> FAIL <detail>` and never counted as a check, so a runner
/// reads the row as inconclusive rather than as a product result.
pub fn instrument(prefix: &str, what: &str, ok: bool, detail: impl Display) -> bool {
    println!(
        "{prefix} INSTRUMENT {what} {} {}",
        if ok { "PASS" } else { "FAIL" },
        detail.to_string().replace('\n', " | ")
    );
    ok
}

// -----------------------------------------------------------------------------
// Frames
// -----------------------------------------------------------------------------

/// The node a frame is bound for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Side {
    A,
    B,
}

impl Side {
    pub fn other(self) -> Side {
        match self {
            Side::A => Side::B,
            Side::B => Side::A,
        }
    }
    fn index(self) -> usize {
        match self {
            Side::A => 0,
            Side::B => 1,
        }
    }
}

/// One frame as the rule sees it: the side it is bound for, its bytes (the
/// JSON text of one `TransportMessage`), the JSON when it parses, and the
/// Zenoh key it was put on (`None` on TCP).
pub struct Frame<'a> {
    pub to: Side,
    pub bytes: &'a [u8],
    pub json: Option<&'a Value>,
    pub key: Option<&'a str>,
}

impl Frame<'_> {
    /// The frame's `type` (`Event`, `Batch`, `StateRequest`, ...).
    pub fn kind(&self) -> &str {
        self.json
            .and_then(|v| v["type"].as_str())
            .unwrap_or("unparsed")
    }

    pub fn contains(&self, needle: &str) -> bool {
        // The bytes are UTF-8 JSON; a marker written in an operation appears
        // in them literally.
        std::str::from_utf8(self.bytes).is_ok_and(|t| t.contains(needle))
    }
}

/// What the rule decides for one frame.
pub enum Action {
    Pass,
    /// Kept back until [`Interceptor::release`], then sent in arrival order.
    Hold,
    Drop,
    /// These bytes are sent in the frame's place (a registered corruption).
    Replace(Vec<u8>),
    /// The frame is sent, then these bytes after it on the same route (a
    /// registered forgery beside the genuine frame).
    PassThenInject(Vec<u8>),
}

/// Where a frame goes once decided: a TCP stream (a line) or a Zenoh key.
pub trait Sink: Send + Sync {
    fn put(&self, bytes: &[u8]) -> bool;
}

pub type Rule = Box<dyn FnMut(&Frame) -> Action + Send>;

/// One decided frame, for the record and the scenarios' checks.
#[derive(Clone, Debug)]
pub struct Record {
    pub to: Side,
    pub kind: String,
    pub key: Option<String>,
    pub len: usize,
    pub action: &'static str,
    pub hash: u64,
    pub at: Instant,
    pub log_id: Option<String>,
}

/// FNV-1a over the bytes: payload identity for the record, with no crate the
/// Zenoh branch's test build lacks.
pub fn fnv(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

struct Held {
    to: Side,
    bytes: Vec<u8>,
    sink: Arc<dyn Sink>,
}

struct Inner {
    rule: Option<Rule>,
    held: Vec<Held>,
    held_total: usize,
    records: Vec<Record>,
    offered: [usize; 2],
    sent: [usize; 2],
}

/// The one place every frame between the two nodes is decided.
pub struct Interceptor {
    inner: Mutex<Inner>,
}

impl Interceptor {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                rule: None,
                held: Vec::new(),
                held_total: 0,
                records: Vec::new(),
                offered: [0; 2],
                sent: [0; 2],
            }),
        })
    }

    pub fn set_rule(&self, rule: Rule) {
        self.inner.lock().expect("interceptor").rule = Some(rule);
    }

    pub fn clear_rule(&self) {
        self.inner.lock().expect("interceptor").rule = None;
    }

    /// Decide one frame and act on it, under the lock that also releases, so
    /// a frame passed now is sent after every frame released before it.
    pub fn offer(
        &self,
        to: Side,
        bytes: Vec<u8>,
        key: Option<String>,
        sink: Arc<dyn Sink>,
    ) -> bool {
        let mut g = self.inner.lock().expect("interceptor");
        g.offered[to.index()] += 1;
        let json = serde_json::from_slice::<Value>(&bytes).ok();
        let action = {
            let frame = Frame {
                to,
                bytes: &bytes,
                json: json.as_ref(),
                key: key.as_deref(),
            };
            match g.rule.as_mut() {
                Some(rule) => rule(&frame),
                None => Action::Pass,
            }
        };
        let kind = json
            .as_ref()
            .and_then(|v| v["type"].as_str())
            .unwrap_or("unparsed")
            .to_owned();
        let log_id = json.as_ref().and_then(log_id_of);
        let (name, ok) = match action {
            Action::Pass => {
                let ok = sink.put(&bytes);
                ("pass", ok)
            }
            Action::Hold => {
                g.held_total += 1;
                g.held.push(Held {
                    to,
                    bytes: bytes.clone(),
                    sink,
                });
                ("hold", true)
            }
            Action::Drop => ("drop", true),
            Action::Replace(other) => {
                let ok = sink.put(&other);
                ("replace", ok)
            }
            Action::PassThenInject(extra) => {
                let ok = sink.put(&bytes) && sink.put(&extra);
                ("pass+inject", ok)
            }
        };
        if ok && (name == "pass" || name == "replace" || name == "pass+inject") {
            g.sent[to.index()] += 1;
        }
        g.records.push(Record {
            to,
            kind,
            key,
            len: bytes.len(),
            action: name,
            hash: fnv(&bytes),
            at: Instant::now(),
            log_id,
        });
        ok
    }

    /// Run `before` under the lock, then send every held frame in arrival
    /// order; answers how many were sent.
    pub fn release_after(&self, before: impl FnOnce()) -> usize {
        let mut g = self.inner.lock().expect("interceptor");
        before();
        let held = std::mem::take(&mut g.held);
        let n = held.len();
        for h in held {
            if h.sink.put(&h.bytes) {
                g.sent[h.to.index()] += 1;
            }
        }
        n
    }

    pub fn release(&self) -> usize {
        self.release_after(|| {})
    }

    /// The frames held now, in arrival order.
    pub fn held(&self) -> Vec<(Side, Vec<u8>)> {
        self.inner
            .lock()
            .expect("interceptor")
            .held
            .iter()
            .map(|h| (h.to, h.bytes.clone()))
            .collect()
    }

    pub fn held_total(&self) -> usize {
        self.inner.lock().expect("interceptor").held_total
    }

    /// Send `bytes` where the held frame `index` would go, the held frame
    /// itself staying held (an altered copy ahead of the original).
    pub fn inject_like(&self, index: usize, bytes: &[u8]) -> bool {
        let g = self.inner.lock().expect("interceptor");
        let Some(h) = g.held.get(index) else {
            return false;
        };
        h.sink.put(bytes)
    }

    /// Drop every held frame without sending it.
    pub fn discard_held(&self) -> usize {
        let mut g = self.inner.lock().expect("interceptor");
        let n = g.held.len();
        g.held.clear();
        n
    }

    pub fn records(&self) -> Vec<Record> {
        self.inner.lock().expect("interceptor").records.clone()
    }

    pub fn offered(&self, to: Side) -> usize {
        self.inner.lock().expect("interceptor").offered[to.index()]
    }

    pub fn sent(&self, to: Side) -> usize {
        self.inner.lock().expect("interceptor").sent[to.index()]
    }
}

/// The document a frame is for, where it names one: an `Event`'s or a
/// `Batch`'s log id, a transfer's or a sync request's.
pub fn log_id_of(v: &Value) -> Option<String> {
    for path in [
        &["log_id"][..],
        &["event", "log_id"],
        &["batch", "log_id"],
        &["since", "log_id"],
    ] {
        let mut at = v;
        for p in path {
            at = &at[*p];
        }
        if let Some(s) = at.as_str() {
            return Some(s.to_owned());
        }
    }
    None
}

// -----------------------------------------------------------------------------
// The marker hold of DT.03 and DT.16
// -----------------------------------------------------------------------------

/// DT.03's and DT.16's controlled delayed event, as a rule: while on, every
/// frame bound for `B` that carries `marker` (an `Event` or a `Batch`
/// answering a sync request alike) is held, every other frame passes, and a
/// frame bound for `B` carrying `dependent` is counted as it passes; every
/// frame bound for `B` is counted. Released in arrival order, the hold off
/// first, under the interceptor's lock.
pub struct MarkerHold {
    pub marker: String,
    pub dependent: String,
    on: Arc<AtomicBool>,
    kept: Arc<AtomicUsize>,
    pub dependent_forwarded: Arc<AtomicUsize>,
    pub to_b: Arc<AtomicUsize>,
    interceptor: Arc<Interceptor>,
}

impl MarkerHold {
    pub fn install(interceptor: &Arc<Interceptor>, marker: &str, dependent: &str) -> Self {
        let on = Arc::new(AtomicBool::new(false));
        let kept = Arc::new(AtomicUsize::new(0));
        let dependent_forwarded = Arc::new(AtomicUsize::new(0));
        let to_b = Arc::new(AtomicUsize::new(0));
        let (o, k, d, t) = (
            Arc::clone(&on),
            Arc::clone(&kept),
            Arc::clone(&dependent_forwarded),
            Arc::clone(&to_b),
        );
        let (m, dep) = (marker.to_owned(), dependent.to_owned());
        interceptor.set_rule(Box::new(move |f: &Frame| {
            if f.to != Side::B {
                return Action::Pass;
            }
            t.fetch_add(1, Ordering::SeqCst);
            let on = o.load(Ordering::SeqCst);
            if on && f.contains(&m) {
                k.fetch_add(1, Ordering::SeqCst);
                return Action::Hold;
            }
            if on && f.contains(&dep) {
                d.fetch_add(1, Ordering::SeqCst);
            }
            Action::Pass
        }));
        Self {
            marker: marker.into(),
            dependent: dependent.into(),
            on,
            kept,
            dependent_forwarded,
            to_b,
            interceptor: Arc::clone(interceptor),
        }
    }

    pub fn start(&self) {
        self.on.store(true, Ordering::SeqCst);
    }

    /// Stop holding and send every kept frame to `B`, in arrival order,
    /// before any later frame can pass. Answers how many were sent.
    pub fn release(&self) -> usize {
        let on = Arc::clone(&self.on);
        self.interceptor
            .release_after(move || on.store(false, Ordering::SeqCst))
    }

    pub fn kept_total(&self) -> usize {
        self.kept.load(Ordering::SeqCst)
    }

    pub fn dependent_through(&self) -> usize {
        self.dependent_forwarded.load(Ordering::SeqCst)
    }

    pub fn frames_to_b(&self) -> usize {
        self.to_b.load(Ordering::SeqCst)
    }
}

// -----------------------------------------------------------------------------
// The wire
// -----------------------------------------------------------------------------

/// A started node, as the wire needs it.
#[derive(Clone, Debug)]
pub struct NodeRef {
    pub name: String,
    /// The id the node runs under: its principal when governed.
    pub principal: String,
    pub pid: u32,
    pub listen: u16,
    pub http: u16,
}

/// Two nodes joined through one controlled place.
pub trait Wire: Send + Sync {
    /// `tcp` or `zenoh`.
    fn transport(&self) -> &'static str;
    fn interceptor(&self) -> Arc<Interceptor>;
    /// What the node on `side` is started with besides the scenario's own
    /// variables (Zenoh: the client settings; TCP: nothing).
    fn node_env(&self, side: Side) -> Vec<(String, String)>;
    /// The port at which the node on `side` lists the other node as its
    /// peer (TCP: its relay), or `None` (Zenoh: the router carries it).
    fn peer_port(&self, side: Side) -> Option<u16>;
    /// Once both nodes reported: TCP points each relay at its node's port;
    /// Zenoh witnesses each client under its principal on its own router and
    /// then starts mirroring. `Err` is the instrument's, never a claim's.
    fn attach(&self, a: &NodeRef, b: &NodeRef) -> Result<String, String>;
    /// What the wire did, for the record.
    fn report(&self) -> String;
}

// -----------------------------------------------------------------------------
// The TCP wire: two relays
// -----------------------------------------------------------------------------

struct TcpSink(Mutex<TcpStream>);

impl Sink for TcpSink {
    fn put(&self, bytes: &[u8]) -> bool {
        let mut s = self.0.lock().expect("stream");
        s.write_all(bytes)
            .and_then(|_| s.write_all(b"\n"))
            .and_then(|_| s.flush())
            .is_ok()
    }
}

/// One relay: accepts on its own loopback port and dials `upstream` (set by
/// `attach`). `client` is the side that dials through it.
struct Relay {
    port: u16,
    upstream: Arc<Mutex<Option<u16>>>,
    connections: Arc<AtomicUsize>,
}

impl Relay {
    fn start(client: Side, interceptor: Arc<Interceptor>) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0")
            .unwrap_or_else(|e| instrument_error("NW.18", "relay bind", e));
        let port = listener.local_addr().expect("bound").port();
        let upstream: Arc<Mutex<Option<u16>>> = Arc::new(Mutex::new(None));
        let connections = Arc::new(AtomicUsize::new(0));
        let (up, conns) = (Arc::clone(&upstream), Arc::clone(&connections));
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(client_stream) = incoming else {
                    continue;
                };
                let (up, ic, conns) = (
                    Arc::clone(&up),
                    Arc::clone(&interceptor),
                    Arc::clone(&conns),
                );
                thread::spawn(move || {
                    let deadline = Instant::now() + Duration::from_secs(30);
                    let port = loop {
                        if let Some(p) = *up.lock().expect("up") {
                            break Some(p);
                        }
                        if Instant::now() > deadline {
                            break None;
                        }
                        thread::sleep(Duration::from_millis(20));
                    };
                    let Some(port) = port else {
                        let _ = client_stream.shutdown(Shutdown::Both);
                        return;
                    };
                    let Ok(server) = TcpStream::connect(("127.0.0.1", port)) else {
                        let _ = client_stream.shutdown(Shutdown::Both);
                        return;
                    };
                    conns.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream.set_nodelay(true);
                    let _ = server.set_nodelay(true);
                    // client -> upstream is bound for the other side;
                    // upstream -> client for the client's own.
                    pump(
                        client_stream.try_clone().expect("clone"),
                        server.try_clone().expect("clone"),
                        client.other(),
                        Arc::clone(&ic),
                    );
                    pump(server, client_stream, client, ic);
                });
            }
        });
        Relay {
            port,
            upstream,
            connections,
        }
    }
}

/// Frames from `src` to `dst`, one line each, through the interceptor.
fn pump(src: TcpStream, dst: TcpStream, to: Side, ic: Arc<Interceptor>) {
    thread::spawn(move || {
        let sink: Arc<dyn Sink> = Arc::new(TcpSink(Mutex::new(dst.try_clone().expect("clone"))));
        let mut reader = BufReader::new(src.try_clone().expect("clone"));
        loop {
            let mut line = Vec::new();
            match reader.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if line.last() == Some(&b'\n') {
                        line.pop();
                    }
                    if !ic.offer(to, line, None, Arc::clone(&sink)) {
                        break;
                    }
                }
            }
        }
        let _ = src.shutdown(Shutdown::Both);
        let _ = dst.shutdown(Shutdown::Both);
    });
}

/// DT.03's two relays: `A` dials `B` through one, `B` dials `A` through the
/// other.
pub struct TcpWire {
    interceptor: Arc<Interceptor>,
    a_dials_b: Relay,
    b_dials_a: Relay,
}

impl TcpWire {
    pub fn start() -> TcpWire {
        let interceptor = Interceptor::new();
        TcpWire {
            a_dials_b: Relay::start(Side::A, Arc::clone(&interceptor)),
            b_dials_a: Relay::start(Side::B, Arc::clone(&interceptor)),
            interceptor,
        }
    }
}

impl Wire for TcpWire {
    fn transport(&self) -> &'static str {
        "tcp"
    }

    fn interceptor(&self) -> Arc<Interceptor> {
        Arc::clone(&self.interceptor)
    }

    fn node_env(&self, _side: Side) -> Vec<(String, String)> {
        // NW.20 pin P-12 (vault spec/items/NW.20.md, section 4): this wire is
        // DT.03's two relays of the TCP line protocol.
        vec![("MOIRAI_TRANSPORT".into(), "tcp".into())]
    }

    fn peer_port(&self, side: Side) -> Option<u16> {
        Some(match side {
            Side::A => self.a_dials_b.port,
            Side::B => self.b_dials_a.port,
        })
    }

    fn attach(&self, a: &NodeRef, b: &NodeRef) -> Result<String, String> {
        *self.a_dials_b.upstream.lock().expect("up") = Some(b.listen);
        *self.b_dials_a.upstream.lock().expect("up") = Some(a.listen);
        Ok(format!(
            "relays on {} (A dials B at {}) and {} (B dials A at {})",
            self.a_dials_b.port, b.listen, self.b_dials_a.port, a.listen
        ))
    }

    fn report(&self) -> String {
        format!(
            "tcp relays {} and {}: {} and {} connections; frames offered to A {}, to B {}",
            self.a_dials_b.port,
            self.b_dials_a.port,
            self.a_dials_b.connections.load(Ordering::SeqCst),
            self.b_dials_a.connections.load(Ordering::SeqCst),
            self.interceptor.offered(Side::A),
            self.interceptor.offered(Side::B)
        )
    }
}

/// A port the kernel chose and released: a nonzero `LISTEN_PORT` a Zenoh
/// client is given so that it may write `PORTS_FILE` (NW.16b's fixture,
/// `nw16b/mod.rs:397-409@9d1485f`), never a bound socket.
pub fn placeholder_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("a port for a placeholder");
    l.local_addr().expect("bound").port()
}

/// Poll `f` every 100 ms until it answers `Some`, or `timeout` passes.
pub fn wait_until<T>(timeout: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(v) = f() {
            return Some(v);
        }
        if Instant::now() > deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(100));
    }
}
