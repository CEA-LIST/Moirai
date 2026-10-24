//! DT.03 oracle: the delivered per-model frontier on `GET /api/model/{id}/version`
//! (vault `spec/items/DT.03.md`; note 25 v2 row DT.03, note 27 revision 3
//! section 4, note 26 finding 12).
//!
//! Oracle code, written by the validator before any implementation. dt-alice
//! and dt-bob are governed `model_node` processes (the genesis and roster of
//! `dt14_common::mint_fixture`, each node's id its principal), and every
//! assertion goes through HTTP. Every byte between the two nodes passes one of
//! two relays this test runs on loopback: dt-alice dials dt-bob through one,
//! dt-bob dials dt-alice through the other, and no node is given the other's
//! real port. The frames are newline-delimited JSON, so a relay sees each frame
//! whole. While the hold is on, a relay keeps back every frame bound for dt-bob
//! that carries the predecessor's key (`DT03-PRED`, an `Event` or a `Batch`
//! answering dt-bob's sync request alike) and forwards every other frame, the
//! dependent event's included. This is the controlled delayed-event mechanism
//! note 26 finding 12 asks for; a whole-peer pause would also withhold the
//! dependent event. On release the kept frames go to dt-bob in order.
//!
//! The expected bodies are built here by hand: the JCS bytes of a map from
//! each writer's principal (64 lowercase hex, derived from its phrase) to the
//! number of its events, counted from the schedule, with `n0`, dt-bob's
//! events before dt-alice joins (his opening operations and `B0`), read from
//! the `ETag` of dt-bob's state route (the node's delivered count).
//!
//! Every check prints `DT.03 CHECK FRONTIER <id> PASS|FAIL <detail>`; the set
//! of ids is fixed, and an id a failed step keeps from running fails by name.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo build -j 2 --bin gov-mint --bin gov-submit
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!     --test dt03_frontier_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    io::{BufRead, BufReader, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use dt14_common::{
    ALICE, BOB, CAROL, Http, JO, Json, Proc, Program, Spec, await_health, await_mesh, holds, k,
    json_digest, launch, mint_fixture, rules_dir, scratch, wait_for,
};
use serde_json::Value;

const PRED: &str = "DT03-PRED";
const DEP: &str = "DT03-DEP";

/// The registered checks, in the order they run (spec section 3).
const IDS: &[&str] = &[
    "UP",
    "F1",
    "Q0-alice",
    "Q0-bob",
    "Q1-DELIVERED",
    "Q1-alice",
    "Q1-bob",
    "H-HELD",
    "H-alice",
    "H-bob",
    "H-DIFF",
    "R-DELIVERED",
    "R-alice",
    "R-bob",
];

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.03 HARNESS ERROR {context}: {detail}")
}

struct Checks {
    done: BTreeSet<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new() -> Self {
        println!("DT.03 CASE FRONTIER: begin ({} checks)", IDS.len());
        Self {
            done: BTreeSet::new(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if !IDS.contains(&id) {
            harness_error("checks", format!("{id} is not registered"));
        }
        if !self.done.insert(id.to_owned()) {
            harness_error("checks", format!("{id} checked twice"));
        }
        let detail: String = detail
            .to_string()
            .replace('\n', " | ")
            .chars()
            .take(900)
            .collect();
        if ok {
            self.passed += 1;
            println!("DT.03 CHECK FRONTIER {id} PASS {detail}");
        } else {
            self.failed.push(id.to_owned());
            println!("DT.03 CHECK FRONTIER {id} FAIL {detail}");
        }
        ok
    }

    fn report(&self, id: &str, detail: impl Display) {
        println!("DT.03 REPORT FRONTIER {id} {}", detail.to_string().replace('\n', " | "));
    }

    fn finish(mut self, blocked: Option<String>) {
        let why = blocked.unwrap_or_else(|| "the scenario ended before this step".to_owned());
        let missing: Vec<&str> = IDS
            .iter()
            .copied()
            .filter(|id| !self.done.contains(*id))
            .collect();
        for id in missing {
            self.check(id, false, format!("not reached: {why}"));
        }
        if self.failed.is_empty() {
            println!("DT.03 CASE FRONTIER: PASS ({} checks)", self.passed);
        } else {
            println!(
                "DT.03 CASE FRONTIER: FAIL ({} of {} checks failed: {})",
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.03 case FRONTIER failed");
        }
    }
}

// -----------------------------------------------------------------------------
// The expected bytes: JCS of a frontier, by hand
// -----------------------------------------------------------------------------

/// RFC 8785 for the only shape a frontier has: an object from ASCII keys to
/// non-negative integers. For ASCII keys, byte order is UTF-16 code-unit
/// order, which a `BTreeMap<String, _>` iterates in; integers are decimal
/// with no sign, fraction or exponent; no whitespace; `{}` when empty.
fn jcs(frontier: &BTreeMap<String, u64>) -> Vec<u8> {
    let body: Vec<String> = frontier
        .iter()
        .map(|(key, count)| format!("\"{key}\":{count}"))
        .collect();
    format!("{{{}}}", body.join(",")).into_bytes()
}

fn frontier(entries: &[(&str, u64)]) -> BTreeMap<String, u64> {
    entries
        .iter()
        .filter(|(_, count)| *count > 0)
        .map(|(key, count)| (key.to_string(), *count))
        .collect()
}

fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).chars().take(400).collect()
}

// -----------------------------------------------------------------------------
// HTTP reads that keep the bytes and the ETag
// -----------------------------------------------------------------------------

struct Raw {
    client: reqwest::blocking::Client,
}

impl Raw {
    fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
        }
    }

    /// `GET /api/model/{f1}/version`: the status and the body, byte for byte.
    fn version(&self, p: &Proc, f1: &str) -> (u16, Vec<u8>) {
        match self
            .client
            .get(format!("{}/api/model/{f1}/version", p.base))
            .send()
        {
            Ok(response) => {
                let status = response.status().as_u16();
                let bytes = response.bytes().map(|b| b.to_vec()).unwrap_or_default();
                (status, bytes)
            }
            Err(e) => (0, format!("request failed: {e}").into_bytes()),
        }
    }

    /// The delivered count in the `ETag` of `GET /api/model/{f1}/state`
    /// (`"<incarnation>.<delivered>"`, `GenericNode::version_of`).
    fn delivered(&self, p: &Proc, f1: &str) -> Option<u64> {
        let response = self
            .client
            .get(format!("{}/api/model/{f1}/state", p.base))
            .send()
            .ok()?;
        let etag = response.headers().get("ETag")?.to_str().ok()?.to_owned();
        etag.trim_matches('"').rsplit('.').next()?.parse().ok()
    }
}

/// One version read, checked against the expected frontier: status 200 and
/// the body equal to the hand-built JCS bytes.
fn expect_body(
    c: &mut Checks,
    raw: &Raw,
    id: &str,
    p: &Proc,
    f1: &str,
    want: &BTreeMap<String, u64>,
) -> Vec<u8> {
    let (status, body) = raw.version(p, f1);
    let expected = jcs(want);
    c.check(
        id,
        status == 200 && body == expected,
        format!(
            "{} answered {status} with `{}`; expected 200 with `{}`",
            p.name,
            show(&body),
            show(&expected)
        ),
    );
    body
}

fn pending(http: &Http, p: &Proc, f1: &str) -> Option<u64> {
    http.metrics(p, f1).and_then(|m| m["pending_ops"].as_u64())
}

fn doc(http: &Http, p: &Proc, f1: &str) -> Value {
    http.state(p, f1).unwrap_or(Value::Null)
}

// -----------------------------------------------------------------------------
// The relay: the controlled delayed-event mechanism
// -----------------------------------------------------------------------------

/// What both relays share: whether the hold is on, the frames kept back (each
/// with the stream toward dt-bob it was bound for), and counters.
struct Hold {
    marker: String,
    state: Mutex<HoldState>,
    dependent: String,
    dependent_forwarded: AtomicUsize,
    to_bob: AtomicUsize,
}

struct HoldState {
    on: bool,
    kept: Vec<(Arc<Mutex<TcpStream>>, Vec<u8>)>,
    kept_total: usize,
}

impl Hold {
    fn new(marker: &str, dependent: &str) -> Arc<Self> {
        Arc::new(Self {
            marker: marker.into(),
            state: Mutex::new(HoldState {
                on: false,
                kept: Vec::new(),
                kept_total: 0,
            }),
            dependent: dependent.into(),
            dependent_forwarded: AtomicUsize::new(0),
            to_bob: AtomicUsize::new(0),
        })
    }

    fn start(&self) {
        self.state.lock().expect("hold").on = true;
    }

    /// Stop holding and send every kept frame to dt-bob, in arrival order,
    /// before any later frame can pass. Answers how many were sent.
    fn release(&self) -> usize {
        let mut state = self.state.lock().expect("hold");
        state.on = false;
        let kept = std::mem::take(&mut state.kept);
        let n = kept.len();
        for (out, frame) in kept {
            let mut out = out.lock().expect("stream");
            let _ = out.write_all(&frame);
            let _ = out.flush();
        }
        n
    }

    fn kept_total(&self) -> usize {
        self.state.lock().expect("hold").kept_total
    }

    /// One frame bound for dt-bob: kept when the hold is on and it carries
    /// the marker, written through otherwise.
    fn pass_to_bob(&self, out: &Arc<Mutex<TcpStream>>, frame: Vec<u8>) -> std::io::Result<()> {
        self.to_bob.fetch_add(1, Ordering::SeqCst);
        let text = String::from_utf8_lossy(&frame);
        let mut state = self.state.lock().expect("hold");
        if state.on && text.contains(&self.marker) {
            state.kept.push((Arc::clone(out), frame));
            state.kept_total += 1;
            return Ok(());
        }
        if state.on && text.contains(&self.dependent) {
            self.dependent_forwarded.fetch_add(1, Ordering::SeqCst);
        }
        let mut out = out.lock().expect("stream");
        out.write_all(&frame)?;
        out.flush()
        // `state` is dropped here, after the write: a frame never overtakes
        // a release in progress.
    }
}

/// A loopback relay: accepts on its own port and dials `upstream` (set once
/// the node behind it has reported its port). `client_is_alice` says which
/// direction is bound for dt-bob: client to upstream when dt-alice dials
/// dt-bob through it, upstream to client when dt-bob dials dt-alice.
struct Relay {
    port: u16,
    upstream: Arc<Mutex<Option<u16>>>,
}

impl Relay {
    fn start(client_is_alice: bool, hold: Arc<Hold>) -> Self {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("relay bind", e));
        let port = listener
            .local_addr()
            .unwrap_or_else(|e| harness_error("relay port", e))
            .port();
        let upstream: Arc<Mutex<Option<u16>>> = Arc::new(Mutex::new(None));
        let up = Arc::clone(&upstream);
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(client) = incoming else { continue };
                let up = Arc::clone(&up);
                let hold = Arc::clone(&hold);
                thread::spawn(move || {
                    let Some(port) = wait_for(Duration::from_secs(30), || *up.lock().expect("up"))
                    else {
                        let _ = client.shutdown(Shutdown::Both);
                        return;
                    };
                    let Ok(server) = TcpStream::connect(("127.0.0.1", port)) else {
                        let _ = client.shutdown(Shutdown::Both);
                        return;
                    };
                    let _ = client.set_nodelay(true);
                    let _ = server.set_nodelay(true);
                    let (to_bob_src, to_bob_dst, back_src, back_dst) = if client_is_alice {
                        (client.try_clone(), server.try_clone(), server, client)
                    } else {
                        (server.try_clone(), client.try_clone(), client, server)
                    };
                    let (Ok(to_bob_src), Ok(to_bob_dst)) = (to_bob_src, to_bob_dst) else {
                        return;
                    };
                    let to_bob_dst = Arc::new(Mutex::new(to_bob_dst));
                    // Toward dt-bob, frame by frame, through the hold.
                    {
                        let hold = Arc::clone(&hold);
                        let dst = Arc::clone(&to_bob_dst);
                        let src = to_bob_src;
                        thread::spawn(move || {
                            let mut reader = BufReader::new(src.try_clone().expect("clone"));
                            loop {
                                let mut frame = Vec::new();
                                match reader.read_until(b'\n', &mut frame) {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {
                                        if hold.pass_to_bob(&dst, frame).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            let _ = src.shutdown(Shutdown::Both);
                            let _ = dst.lock().expect("stream").shutdown(Shutdown::Both);
                        });
                    }
                    // Toward dt-alice, untouched.
                    let mut reader = BufReader::new(back_src.try_clone().expect("clone"));
                    let mut dst = back_dst;
                    loop {
                        let mut frame = Vec::new();
                        match reader.read_until(b'\n', &mut frame) {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                if dst.write_all(&frame).and_then(|_| dst.flush()).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = back_src.shutdown(Shutdown::Both);
                    let _ = dst.shutdown(Shutdown::Both);
                });
            }
        });
        Relay { port, upstream }
    }

    fn connect_to(&self, port: u16) {
        *self.upstream.lock().expect("up") = Some(port);
    }
}

// -----------------------------------------------------------------------------
// The scenario
// -----------------------------------------------------------------------------

#[test]
fn dt03_delivered_frontier() {
    let mut c = Checks::new();
    let stopped = scenario(&mut c).err();
    c.finish(stopped);
}

fn scenario(c: &mut Checks) -> Result<(), String> {
    let dir = scratch("dt03");
    let http = Http::new();
    let raw = Raw::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(&dir, false).to_string_lossy().to_string();
    let (ka, kb) = (k(ALICE), k(BOB));
    let (kc, kj) = (k(CAROL), k(JO));

    // ---- UP: two governed model_node processes, every byte through a relay ----
    let minted = mint_fixture(&dir).map_err(|e| {
        c.check("UP", false, format!("gov-mint: {e}"));
        "UP failed".to_string()
    })?;
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        // NW.20 pin P-01 (vault spec/items/NW.20.md, section 4): the hold sits in two relays of the TCP line wire
        env.push(("MOIRAI_TRANSPORT".into(), "tcp".into()));
        env
    };
    let hold = Hold::new(PRED, DEP);
    let alice_to_bob = Relay::start(true, Arc::clone(&hold));
    let bob_to_alice = Relay::start(false, Arc::clone(&hold));
    let specs = vec![
        Spec::new("alice", &ka, Program::ModelNode, node_env(ALICE)).extra(&kb, alice_to_bob.port),
        Spec::new("bob", &kb, Program::ModelNode, node_env(BOB)).extra(&ka, bob_to_alice.port),
    ];
    let procs = launch(&dir, specs).map_err(|e| {
        c.check("UP", false, &e);
        "UP failed".to_string()
    })?;
    let (alice, bob) = (&procs[0], &procs[1]);
    alice_to_bob.connect_to(bob.listen);
    bob_to_alice.connect_to(alice.listen);
    let up = await_health(&http, &[alice, bob])
        .and_then(|_| await_mesh(&http, &[(alice, vec![kb.clone()]), (bob, vec![ka.clone()])]));
    if !c.check(
        "UP",
        up.is_ok() && hold.to_bob.load(Ordering::SeqCst) > 0,
        format!(
            "{up:?}; alice {ka} and bob {kb}, governed, session {}; relays on {} and {}, {} frames to bob so far",
            minted.session(),
            alice_to_bob.port,
            bob_to_alice.port,
            hold.to_bob.load(Ordering::SeqCst)
        ),
    ) {
        return Err("UP failed".into());
    }

    // ---- F1: dt-bob creates F1 and writes B0; dt-alice joins and adopts it ----
    let created = http
        .register(bob, None, &digest)
        .and_then(|f1| http.write(bob, &f1, &js.put("B0", 'b')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => {
            c.check("F1", false, &e);
            return Err("F1 failed".into());
        }
    };
    // n0: every event dt-bob's log has delivered, all of them his own (the
    // opening operations and B0), read from his state route's ETag before
    // anyone else writes.
    let n0 = wait_for(Duration::from_secs(15), || {
        let d = http.state(bob, &f1)?;
        if !holds(&d, "B0") || pending(&http, bob, &f1)? != 0 {
            return None;
        }
        raw.delivered(bob, &f1)
    });
    let joined = http.register(alice, Some(&f1), &digest);
    let quiet = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&a, "B0")
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    let n0_after = raw.delivered(bob, &f1);
    if !c.check(
        "F1",
        joined.is_ok() && quiet.is_some() && n0.is_some_and(|n| n >= 1) && n0_after == n0,
        format!(
            "F1 {f1} created at bob under {digest}, B0 written; alice's join {:?}; alice serves {}, \
             bob {}; bob's ETag delivered count n0 = {n0:?}, after the join {n0_after:?}",
            joined.as_ref().map(|_| "registered"),
            doc(&http, alice, &f1),
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("F1 failed".into());
    }
    let n0 = n0.expect("checked");
    c.report("n0", format!("dt-bob's events before dt-alice joined: {n0}"));
    c.report(
        "principals",
        format!("K_alice {ka}, K_bob {kb}; in the roster, never started: K_carol {kc}, K_jo {kj}"),
    );

    // ---- Q0: one writer so far; no zero entry, the joiner's frontier as the donor's ----
    let q0 = frontier(&[(&kb, n0), (&ka, 0), (&kc, 0), (&kj, 0)]);
    expect_body(c, &raw, "Q0-alice", alice, &f1, &q0);
    expect_body(c, &raw, "Q0-bob", bob, &f1, &q0);

    // ---- Q1: B1 at dt-bob, A0 at dt-alice, both delivered at both ----
    let wrote = http
        .write(bob, &f1, &js.put("B1", 'b'))
        .and_then(|_| http.write(alice, &f1, &js.put("A0", 'a')));
    let settled = wrote.is_ok()
        && wait_for(Duration::from_secs(30), || {
            let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
            (a == b
                && holds(&a, "A0")
                && holds(&a, "B1")
                && pending(&http, alice, &f1)? == 0
                && pending(&http, bob, &f1)? == 0)
                .then_some(())
        })
        .is_some();
    if !c.check(
        "Q1-DELIVERED",
        settled,
        format!(
            "writes {wrote:?}; alice serves {}, bob {}",
            doc(&http, alice, &f1),
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("Q1-DELIVERED failed".into());
    }
    let q1 = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    expect_body(c, &raw, "Q1-alice", alice, &f1, &q1);
    expect_body(c, &raw, "Q1-bob", bob, &f1, &q1);

    // ---- H: PRED kept back on its way to dt-bob, DEP delivered to him ----
    hold.start();
    let wrote = http
        .write(alice, &f1, &js.put(PRED, 'p'))
        .and_then(|_| http.write(alice, &f1, &js.put(DEP, 'd')));
    let bob_holds_dep = || {
        let d = http.state(bob, &f1)?;
        (pending(&http, bob, &f1)? == 1 && !holds(&d, PRED) && !holds(&d, DEP)).then_some(())
    };
    let reached = wrote.is_ok()
        && wait_for(Duration::from_secs(15), || {
            let a = http.state(alice, &f1)?;
            (holds(&a, PRED) && holds(&a, DEP)).then_some(())
        })
        .is_some()
        && wait_for(Duration::from_secs(15), bob_holds_dep).is_some();
    // The window stays as it is for 3 s (a sync request answered meanwhile
    // carries PRED and is kept too), then the two reads, then once more.
    let mut steady = reached;
    let window = Instant::now();
    while steady && window.elapsed() < Duration::from_secs(3) {
        steady &= bob_holds_dep().is_some();
        thread::sleep(Duration::from_millis(250));
    }
    let bob_delivered = raw.delivered(bob, &f1);
    let h_alice_body = raw.version(alice, &f1);
    let h_bob_body = raw.version(bob, &f1);
    steady &= bob_holds_dep().is_some();
    let kept = hold.kept_total();
    let dep_through = hold.dependent_forwarded.load(Ordering::SeqCst);
    let held_ok = steady && kept >= 1 && dep_through >= 1 && bob_delivered == Some(n0 + 2);
    c.check(
        "H-HELD",
        held_ok,
        format!(
            "writes {wrote:?}; {kept} frames carrying {PRED} kept back, {dep_through} carrying {DEP} \
             passed; bob pending_ops {:?}, ETag delivered {bob_delivered:?} (n0 + 2 = {}), serves {}; \
             alice serves {}",
            pending(&http, bob, &f1),
            n0 + 2,
            doc(&http, bob, &f1),
            doc(&http, alice, &f1)
        ),
    );
    let h_alice = frontier(&[(&ka, 3), (&kb, n0 + 1)]);
    let h_bob = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    for (id, p, (status, body), want) in [
        ("H-alice", alice, &h_alice_body, &h_alice),
        ("H-bob", bob, &h_bob_body, &h_bob),
    ] {
        let expected = jcs(want);
        c.check(
            id,
            *status == 200 && *body == expected,
            format!(
                "{} answered {status} with `{}`; expected 200 with `{}`",
                p.name,
                show(body),
                show(&expected)
            ),
        );
    }
    // The two bodies differ at K_alice's entry and only there.
    let parse = |bytes: &[u8]| serde_json::from_slice::<BTreeMap<String, u64>>(bytes).ok();
    let diff = match (parse(&h_alice_body.1), parse(&h_bob_body.1)) {
        (Some(a), Some(b)) => {
            let keys: BTreeSet<String> = a.keys().chain(b.keys()).cloned().collect();
            let differing: Vec<String> =
                keys.into_iter().filter(|key| a.get(key) != b.get(key)).collect();
            Ok(differing)
        }
        _ => Err("a body does not parse as a map from strings to integers".to_string()),
    };
    c.check(
        "H-DIFF",
        h_alice_body.0 == 200
            && h_bob_body.0 == 200
            && h_alice_body.1 != h_bob_body.1
            && matches!(&diff, Ok(keys) if keys.len() == 1 && keys[0] == ka),
        format!("entries that differ: {diff:?}; K_alice is {ka}"),
    );
    if !held_ok {
        hold.release();
        return Err("H-HELD failed".into());
    }

    // ---- R: PRED released; both delivered, both bodies equal again ----
    let released = hold.release();
    let delivered = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&b, PRED)
            && holds(&b, DEP)
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    let bob_delivered = raw.delivered(bob, &f1);
    if !c.check(
        "R-DELIVERED",
        delivered.is_some() && bob_delivered == Some(n0 + 4),
        format!(
            "{released} kept frames sent; bob pending_ops {:?}, ETag delivered {bob_delivered:?} \
             (n0 + 4 = {}), serves {}; alice serves {}",
            pending(&http, bob, &f1),
            n0 + 4,
            doc(&http, bob, &f1),
            doc(&http, alice, &f1)
        ),
    ) {
        return Err("R-DELIVERED failed".into());
    }
    let r = frontier(&[(&ka, 3), (&kb, n0 + 1)]);
    expect_body(c, &raw, "R-alice", alice, &f1, &r);
    expect_body(c, &raw, "R-bob", bob, &f1, &r);
    Ok(())
}
